import time
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException, Response
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from starlette.requests import Request

from app.auth import SESSION_COOKIE_NAME, sign_session_payload
from app.db import Base
from app.entitlements import seed_plan_prices, seed_feature_gates, effective_user_tier
from app.models import UserAccount
from app.routers import accounts as a
from app.services import founding as f


@pytest.fixture
def env(monkeypatch):
    for k, v in dict(FOUNDING_INSTALLED="1", FOUNDING_ENROLL="1", FOUNDING_PORTAL="bpc_test",
                     FOUNDING_START_UTC=str(int(time.time()) - 60), APP_ENV="test",
                     STRIPE_SECRET_KEY="sk_test_dummy", STRIPE_WEBHOOK_SECRET="dummy",
                     STRIPE_PRICE_ID_PREMIUM_MONTHLY="price_premium", STRIPE_PRICE_ID_PRO_MONTHLY="price_pro",
                     STRIPE_PRICE_ID_PREMIUM_ANNUAL="price_year").items():
        monkeypatch.setenv(k, v)
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        seed_plan_prices(db)
        seed_feature_gates(db)
        user = UserAccount(email="tester@example.com", email_verified_at=datetime.now(timezone.utc))
        db.add(user)
        db.commit()
        cookie = sign_session_payload({"uid": user.id})
        req = Request({"type":"http", "headers":[(b"cookie", f"{SESSION_COOKIE_NAME}={cookie}".encode())]})
        posts = []
        def get(path, params=None):
            if path.startswith("prices/"):
                tier = path.split("_")[-1]
                return dict(id=path.split("/")[-1], currency="usd", unit_amount=f.LIST[tier], product="prod",
                            active=True, livemode=False, recurring=dict(interval="month", interval_count=1))
            if path.startswith("coupons/"):
                return dict(id=f.COUPON, valid=True, livemode=False, duration="forever", percent_off=50,
                            applies_to={"products":["prod"]})
            if path.startswith("billing_portal/"):
                return dict(active=True, livemode=False, features=dict(subscription_cancel=dict(enabled=True,
                    mode="at_period_end"), subscription_update=dict(enabled=False)))
            if path == "checkout/sessions/cs_test":
                return dict(status="open", id="cs_test", customer="cus_test", url="test")
            assert path == "customers"
            return {"data":[]}
        def post(path, data, **kwargs):
            posts.append((path, data, kwargs))
            if path == "customers":
                return {"id":"cus_test"}
            return dict(id="cs_test", amount_total=0, customer="cus_test", url="test")
        monkeypatch.setattr(a, "_stripe_get", get)
        monkeypatch.setattr(a, "_stripe_post", post)
        yield db, user, req, posts


def checkout(env, plan="premium", interval="monthly", promo=True):
    db, user, req, _ = env
    return a.create_checkout_session(req, a.CheckoutSessionPayload(plan=plan, interval=interval,
                                                                  founding_member=promo), db)


@pytest.mark.parametrize("field,value", [
    ("entitlement_tier","premium"), ("role","admin"), ("email_verified_at",None),
    ("manual_tier_override","pro"), ("is_suspended",True), ("monthly_price_override",0),
    ("annual_price_override",1), ("stripe_subscription_id","sub"), ("subscription_status","trialing"),
    ("subscription_status","past_due"), ("subscription_plan","pro"), ("stripe_price_id","price_previous"),
    ("deleted_at",datetime.now(timezone.utc)), ("access_expires_at",datetime.now(timezone.utc))])
def test_excluded(env, field, value):
    db,user,req,posts=env
    setattr(user,field,value)
    db.commit()
    assert not f.available(db,user)
    with pytest.raises(HTTPException):
        checkout(env)
    assert posts==[]


def test_disabled_and_boundary(env, monkeypatch):
    db,_,req,posts=env
    monkeypatch.setenv("FOUNDING_START_UTC","100")
    assert f.window(99) is None and f.window(100)==2592100 and f.window(2592100) is None
    assert not a.founding_offer(req,Response(),db)["visible"]
    with pytest.raises(HTTPException):
        checkout(env)
    monkeypatch.delenv("FOUNDING_INSTALLED")
    with pytest.raises(HTTPException):
        checkout(env)
    assert not posts


def test_annual_unchanged(env):
    with pytest.raises(HTTPException):
        checkout(env,interval="annual")
    checkout(env,interval="annual",promo=False)
    data=env[-1][-1][1]
    assert data["line_items[0][price]"]=="price_year"
    assert not any("trial" in k or "coupon" in k for k in data)


@pytest.mark.parametrize("tier",["premium","pro"])
def test_checkout_and_replay(env,tier):
    db,u,req,posts=env
    assert a.founding_offer(req,Response(),db)["monthly"]=={"premium":1247,"pro":1997}
    session=checkout(env,tier)
    assert session==checkout(env,tier)
    with pytest.raises(HTTPException):
        checkout(env,"premium" if tier=="pro" else "pro")
    with pytest.raises(HTTPException):
        checkout(env,interval="annual",promo=False)
    assert len(posts)==2
    path,data,kw=posts[-1]
    assert data["discounts[0][coupon]"]==f.COUPON and "allow_promotion_codes" not in data
    assert data["payment_method_collection"]=="always" and data["subscription_data[trial_period_days]"]==14
    assert data["line_items[0][price]"]=="price_"+tier and kw["idempotency_key"]
    assert data["adaptive_pricing[enabled]"]=="false"
    assert data["subscription_data[metadata][campaign]"]==f.CAMPAIGN


@pytest.mark.parametrize("tier",["premium","pro"])
def test_webhooks_and_close(env,monkeypatch,tier):
    db,user,req,posts=env
    checkout(env,tier)
    now=int(time.time())
    sub=dict(object="subscription",id="sub1",status="trialing",customer=user.stripe_customer_id,
        trial_start=now,trial_end=now+14*86400,metadata=dict(user_id=str(user.id),tier=tier,campaign=f.CAMPAIGN),
        items={"data":[{"price":{"id":"price_"+tier,"currency":"usd","unit_amount":f.LIST[tier],
                       "recurring":{"interval":"month"}},"quantity":1,"current_period_end":now+44*86400}]})
    monkeypatch.setattr(a,"_stripe_get",lambda *args,**kwargs:sub)
    event=dict(id="evt1",type="customer.subscription.created",data={"object":sub})
    a.process_stripe_event(db,event)
    a.process_stripe_event(db,event)
    assert effective_user_tier(user)==tier and user.current_plan_amount_cents==f.MONTH[tier]
    assert int(user.access_expires_at.replace(tzinfo=timezone.utc).timestamp())==sub["trial_end"]
    # Portal schedules cancellation with a timestamp, although the legacy flag is false.
    sub.update(cancel_at_period_end=False, cancel_at=sub["trial_end"], canceled_at=now)
    a.process_stripe_event(db,dict(id="evt_cancel",type="customer.subscription.updated",data={"object":sub}))
    assert user.subscription_cancel_at_period_end and effective_user_tier(user)==tier
    assert db.get(f.Claim,user.id).cancel_requested==now
    monkeypatch.setenv("FOUNDING_ENROLL","0")
    sub.update(status="active",cancel_at=None,canceled_at=None)
    a.process_stripe_event(db,dict(id="evt2",type="customer.subscription.updated",data={"object":sub}))
    assert user.subscription_status=="active" and effective_user_tier(user)==tier
    assert not user.subscription_cancel_at_period_end and not db.get(f.Claim,user.id).cancel_requested
    sub.update(status="canceled",ended_at=now+86400)
    a.process_stripe_event(db,dict(id="evt3",type="customer.subscription.deleted",data={"object":sub}))
    assert effective_user_tier(user)=="free"
    user.stripe_subscription_id=user.stripe_customer_id=user.stripe_price_id=user.subscription_status=None
    db.commit()
    assert not f.available(db,user)


def test_canonical_email():
    assert f.identity("One.User+again@googlemail.com")==f.identity("oneuser@gmail.com")


@pytest.mark.parametrize("key,bad",[("duration","once"),("percent_off",51),("valid",False),("livemode",True),
                                     ("applies_to",{"products":["other"]})])
def test_bad_coupon(env,monkeypatch,key,bad):
    original=a._stripe_get
    def get(path,params=None):
        value=original(path,params)
        if path.startswith("coupons/"):
            value[key]=bad
        return value
    monkeypatch.setattr(a,"_stripe_get",get)
    with pytest.raises(HTTPException):
        checkout(env)
    assert env[-1]==[]

def test_tax_required_before_claim(env,monkeypatch):
    db,u,_,posts=env
    monkeypatch.setattr(a,"_stripe_tax_settings",lambda db:dict(automatic_tax_enabled=True,require_billing_address=True))
    with pytest.raises(HTTPException) as err:
        checkout(env)
    assert err.value.status_code==422 and err.value.detail["code"]=="billing_location_required"
    assert not posts and not db.get(f.Claim,u.id)
    u.country,u.state_province,u.postal_code,u.city,u.address_line1="US","CA","94103","San Francisco","123 Test Street"
    db.commit()
    checkout(env)
    assert posts[0][1]["tax[validate_location]"]=="immediately"
    assert posts[-1][1]["automatic_tax[enabled]"]=="true" and posts[-1][1]["billing_address_collection"]=="required"


def test_no_blind_retry_after_timeout(env,monkeypatch):
    db,u,_,posts=env
    original=a._stripe_post
    def ambiguous(path,data,**kwargs):
        if path=="checkout/sessions":
            raise TimeoutError()
        return original(path,data,**kwargs)
    monkeypatch.setattr(a,"_stripe_post",ambiguous)
    with pytest.raises(TimeoutError):
        checkout(env)
    assert db.get(f.Claim,u.id).customer==u.stripe_customer_id=="cus_test"
    with pytest.raises(HTTPException):
        checkout(env)
    assert len(posts)==1


def test_mail_preview_and_provider_receipts(monkeypatch):
    from app.services import founding_mail as mail
    text,html=mail.render("<Sam>", "123 Test Address", 1900000000)
    for output in (text,html):
        assert "$12.47" in output and "$19.97" in output and mail.UNSUB in output and mail.SENDER in output
    assert "&lt;Sam&gt;" in html and "<Sam>" not in html
    monkeypatch.setattr(mail,"provider_get",lambda p:dict(MessageEvents=[
        dict(Type="Delivered",ReceivedAt="2026-01-01T00:00:00Z"),
        dict(Type="LinkClicked",ReceivedAt="2026-01-03T00:00:00Z",Details=dict(Link=mail.LINK))]))
    assert mail.delivered("test",datetime(2026,1,2,tzinfo=timezone.utc).timestamp())==(True,False)
    assert mail.delivered("test")== (True,True)


def test_director_delivery_approval_consent_and_repeat(env,monkeypatch):
    monkeypatch.setenv("MARKETING_CONSENT_INSTALLED","1")
    from app.services import founding_mail as mail
    db,u,_,_=env
    now=int(time.time())
    u.email="synthetic@walnutmarkets.com"
    u.email_notifications_enabled=True
    db.commit()
    evidence={str(u.id):dict(email_sha256=f.identity(u.email),receipt="test-only",basis="express",
        verified_at=now-1,valid_until=now+300,deliverable=True,withdrawn=False)}
    assert not mail.audience(db,{},set(),now)
    assert not mail.audience(db,evidence,{f.identity(u.email)},now)
    assert not mail.audience(db,evidence,set(),now+300)
    assert mail.audience(db,evidence,set(),now)==[u]
    sent=[]
    monkeypatch.setattr(mail.delivery,"email_delivery_enabled",lambda:True)
    monkeypatch.setattr(mail.delivery,"_provider_api_key",lambda _: "dummy")
    monkeypatch.setattr(mail.delivery,"_send_with_postmark",lambda **kw: sent.append(kw) or "mock-id")
    monkeypatch.setattr(mail,"suppressions",lambda:set())
    monkeypatch.setenv("FOUNDING_LIVE_VERIFIED","1")
    monkeypatch.setenv("FOUNDING_DIRECTOR","director@example.org")
    monkeypatch.setenv("FOUNDING_INCLUDED_SENDS","2")
    monkeypatch.delenv("FOUNDING_POSTAL_ADDRESS",raising=False)
    with pytest.raises(ValueError):
        mail.send(db,evidence)
    monkeypatch.setenv("FOUNDING_POSTAL_ADDRESS","123 Test Address")
    with pytest.raises(ValueError):
        mail.send(db,evidence,test=False)
    proof=mail.send(db,evidence)
    assert len(sent)==1 and sent[0]["to_email"]=="director@example.org"
    monkeypatch.setenv("FOUNDING_SEND_APPROVAL",proof)
    monkeypatch.setattr(mail,"delivered",lambda mid:(False,False))
    with pytest.raises(ValueError):
        mail.send(db,evidence,test=False)
    monkeypatch.setattr(mail,"delivered",lambda mid:(True,False))
    blocks=iter([set(),{f.identity(u.email)}])
    monkeypatch.setattr(mail,"suppressions",lambda:next(blocks))
    mail.send(db,evidence,test=False)
    assert len(sent)==1
    monkeypatch.setattr(mail,"suppressions",lambda:set())
    mail.send(db,evidence,test=False)
    mail.send(db,evidence,test=False)
    assert len(sent)==2 and sent[-1]["to_email"]==u.email and sent[-1]["founding_broadcast"]


def test_maturity_and_revenue(env):
    from app.jobs.founding_campaign import metrics, DAY
    from app.models import BillingTransaction
    db,u,_,_=env
    start=1700000000
    def at(day):
        return datetime.fromtimestamp(start+day*DAY,timezone.utc)
    db.add(f.Claim(user_id=u.id,identity_hash=f.identity(u.email),attempt="test",tier="pro",price="price_pro",
        expires=start+1800,subscription="sub1",trial_start=start,trial_end=start+14*DAY))
    for day,end,cents in [(0,14,0),(14,45,1997),(45,75,1997)]:
        db.add(BillingTransaction(stripe_subscription_id="sub1",stripe_invoice_id=str(day),payment_status="paid",
            total_amount=cents,currency="USD",charged_at=at(day),service_period_start=at(day),service_period_end=at(end)))
    db.commit()
    early=metrics(db,start,start+7*DAY)
    assert early["trial_registrations"]=={"pro":1} and not early["first_payments"] and not early["net_active_mrr_usd_cents"]
    paid=metrics(db,start,start+60*DAY)
    assert paid["trial_to_paid"]==1 and paid["first_payments"]=={"pro":1} and paid["net_active_mrr_usd_cents"]==1997
    assert paid["paid_retention"][30]["rate"]==1 and paid["paid_retention"][60]["rate"] is None
    late=metrics(db,start,start+105*DAY)
    assert late["paid_retention"][60]["rate"]==1 and not late["net_active_mrr_usd_cents"]


def test_open_standard_session_blocks_trial_and_second_annual(env,monkeypatch):
    db,u,_,posts=env
    u.stripe_customer_id="cus_prior"
    db.commit()
    original=a._stripe_get
    def read(path,params=None):
        if path=="customers/cus_prior":
            return dict(id="cus_prior",email=u.email)
        if path=="subscriptions":
            return {"data":[]}
        if path=="checkout/sessions":
            return {"data":[dict(id="cs_open")]}
        return original(path,params)
    monkeypatch.setattr(a,"_stripe_get",read)
    for interval,trial in [("monthly",True),("annual",False)]:
        with pytest.raises(HTTPException) as err:
            checkout(env,interval=interval,promo=trial)
        assert err.value.status_code==409
    assert not posts


def test_portal_is_scoped_after_close(env,monkeypatch):
    db,u,req,posts=env
    checkout(env)
    monkeypatch.setenv("FOUNDING_ENROLL","0")
    a.create_customer_portal_session(req,db)
    assert posts[-1][1]["configuration"]=="bpc_test"
    row=db.get(f.Claim,u.id)
    row.ended=int(time.time())
    db.commit()
    a.create_customer_portal_session(req,db)
    assert "configuration" not in posts[-1][1]


def test_broadcast_isolation(monkeypatch):
    from app.services import email_delivery as delivery
    requests=[]
    class Receipt:
        status_code=200
        def json(self):
            return {"MessageID":"synthetic"}
    monkeypatch.setattr(delivery.requests,"post",lambda *args,**kw:requests.append(kw["json"]) or Receipt())
    for promo in (False,True):
        delivery._send_with_postmark(api_key="synthetic",from_value="from@example.org",to_email="to@example.org",
            reply_to=None,subject="Synthetic",body_text="body",body_html=None,founding_broadcast=promo)
    assert requests[0]["MessageStream"]=="outbound" and "TrackLinks" not in requests[0]
    assert requests[1]["MessageStream"]=="broadcast" and requests[1]["TrackLinks"]=="HtmlAndText"
