"""Synthetic live-mode objects. These tests never contact Stripe."""
import copy
import hashlib
import hmac
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from test_research_credit_sandbox import store, Stripe, EVENT, create_checkout, process_event
from test_research_credit_subscriptions import Stripe as SubscriptionStripe, START, deliver
from app.services.research_credits import CreditError, orders
from app.services.research_credit_checkout import verify_signature
from app.services.research_credit_live import LiveConfiguration, LiveStripe, live_configuration


def config(**overrides):
    result = LiveConfiguration("rk_live_synthetic", "whsec_synthetic", "unused", "acct_expected",
        "https://app.walnutmarkets.com", "price_credit", "prod_credits",
        {"price_plan": ("premium", "month")}, {"price_plan": "prod_premium"}, False)
    return replace(result, **overrides)


class LiveFixture(Stripe):
    livemode = True
    credit_product = "prod_credits"

    def __init__(self, enabled=True):
        super().__init__()
        self.configuration = config(checkout_enabled=enabled)
        self.price.update(livemode=True, product=self.credit_product, metadata={})
        self.session.update(livemode=True, id="cs_live_1", url="https://checkout.stripe.com/c/pay/cs_live_1")
        self.session["line_items"]["data"][0]["price"] = self.price


def event(kind="checkout.session.completed"):
    return {**copy.deepcopy(EVENT), "livemode": True, "type": kind,
            "data": {"object": {"id": "cs_live_1"}}}


@pytest.fixture
def live_env(monkeypatch):
    values = dict(APP_ENV="production", WALNUT_CREDITS_LIVE_ENABLED="1",
        WALNUT_CREDITS_LIVE_ORIGIN="https://app.walnutmarkets.com",
        WALNUT_CREDITS_LIVE_DATABASE_URL="postgresql+psycopg://local:synthetic@approved.internal/credits",
        WALNUT_CREDITS_LIVE_DATABASE_HOST="approved.internal", WALNUT_CREDITS_LIVE_DATABASE_NAME="credits",
        WALNUT_STRIPE_LIVE_SECRET_KEY="rk_live_synthetic", WALNUT_STRIPE_LIVE_WEBHOOK_SECRET="whsec_synthetic",
        WALNUT_STRIPE_LIVE_ACCOUNT_ID="acct_expected", WALNUT_STRIPE_LIVE_CREDIT_PRICE_ID="price_credit",
        WALNUT_STRIPE_LIVE_CREDIT_PRODUCT_ID="prod_credits")
    for tier in ("PREMIUM", "PRO"):
        values[f"WALNUT_STRIPE_LIVE_{tier}_PRODUCT_ID"] = f"prod_{tier}"
        for interval in ("MONTHLY", "ANNUAL"):
            values[f"WALNUT_STRIPE_LIVE_{tier}_{interval}_PRICE_ID"] = f"price_{tier}_{interval}"
    for name in ("WALNUT_CREDITS_SANDBOX_ENABLED", "WALNUT_CREDITS_LIVE_CHECKOUT_ENABLED"):
        monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    return values


def test_live_configuration_defaults_checkout_off_and_redacts_secrets(live_env):
    settings = live_configuration()
    assert settings.checkout_enabled is False
    assert len(settings.contracts) == 4
    assert "rk_live_synthetic" not in repr(settings)
    assert "whsec_synthetic" not in repr(settings)
    assert "postgresql" not in repr(settings)


@pytest.mark.parametrize("name,value", [
    ("WALNUT_CREDITS_SANDBOX_ENABLED", "1"), ("APP_ENV", "local"),
    ("WALNUT_CREDITS_LIVE_ENABLED", "0"), ("WALNUT_STRIPE_LIVE_ACCOUNT_ID", ""),
    ("WALNUT_STRIPE_LIVE_SECRET_KEY", "sk_test_synthetic"),
    ("WALNUT_STRIPE_LIVE_SECRET_KEY", "sk_live_synthetic"),
    ("WALNUT_CREDITS_LIVE_ORIGIN", "https://evil.example"),
    ("WALNUT_CREDITS_LIVE_DATABASE_HOST", "wrong.internal"),
    ("WALNUT_CREDITS_LIVE_DATABASE_URL", "sqlite://"),
    ("WALNUT_STRIPE_LIVE_PRO_ANNUAL_PRICE_ID", "price_PRO_MONTHLY"),
])
def test_live_configuration_rejects_ambiguous_or_missing_boundaries(live_env, monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(CreditError):
        live_configuration()


def test_adapter_verifies_account_before_resources_and_never_writes_catalogue(monkeypatch):
    calls = []
    def request(method, url, **kwargs):
        calls.append((method, url))
        return SimpleNamespace(status_code=200, json=lambda: {"id": "acct_expected"}
            if url.endswith("/account") else {"id": "price_credit", "livemode": True})
    monkeypatch.setattr("app.services.research_credit_live.requests.request", request)
    stripe = LiveStripe(config())
    assert stripe.request("GET", "prices/price_credit")["livemode"]
    assert [url.rsplit("/", 1)[1] for _, url in calls] == ["account", "price_credit"]
    for method, path in [("POST", "prices"), ("POST", "products"), ("POST", "checkout/sessions"),
                         ("DELETE", "subscriptions/sub_1"), ("GET", "prices/../account")]:
        with pytest.raises(CreditError):
            stripe.request(method, path)
    assert len(calls) == 2


def test_wrong_account_cannot_retrieve_or_create_checkout(monkeypatch):
    calls = []
    def request(method, url, **kwargs):
        calls.append(url)
        return SimpleNamespace(status_code=200, json=lambda: {"id": "acct_wrong"})
    monkeypatch.setattr("app.services.research_credit_live.requests.request", request)
    with pytest.raises(CreditError, match="account"):
        LiveStripe(config(checkout_enabled=True)).request("POST", "checkout/sessions")
    assert len(calls) == 1 and calls[0].endswith("/account")


def test_live_signature_rejects_test_event_even_with_valid_hmac():
    def sign(value):
        body = json.dumps(value).encode()
        digest = hmac.new(b"whsec_synthetic", b"1000." + body, hashlib.sha256).hexdigest()
        return body, "t=1000,v1=" + digest
    assert verify_signature(*sign(event()), "whsec_synthetic", now=1001, livemode=True)["livemode"]
    with pytest.raises(CreditError):
        verify_signature(*sign(EVENT), "whsec_synthetic", now=1001, livemode=True)


@pytest.mark.parametrize("field,value", [("unit_amount", 20), ("active", False), ("livemode", False),
    ("currency", "cad"), ("type", "recurring"), ("billing_scheme", "tiered"),
    ("product", "prod_wrong"), ("id", "price_wrong"), ("transform_quantity", {"divide_by": 10})])
def test_live_checkout_rejects_wrong_price_without_order_or_charge(store, field, value):
    stripe = LiveFixture()
    stripe.price[field] = value
    with pytest.raises(CreditError):
        create_checkout(store, stripe, "u", "o", 500, config().origin, "price_credit")
    assert not any(call[0] == "POST" for call in stripe.calls)
    with store.engine.connect() as conn:
        assert conn.execute(select(orders)).first() is None


def test_live_async_failure_late_success_and_duplicates(store):
    stripe = LiveFixture()
    assert create_checkout(store, stripe, "u", "o", 500, config().origin, "price_credit")["sandbox"] is False
    stripe.session["payment_status"] = "unpaid"
    assert process_event(store, stripe, event(), "price_credit")["status"] == "unpaid"
    assert process_event(store, stripe, event("checkout.session.async_payment_failed"), "price_credit")["status"] == "failed"
    assert store.balance("u")["available"] == 0
    stripe.session["payment_status"] = "paid"
    assert process_event(store, stripe, event("checkout.session.async_payment_succeeded"), "price_credit")["status"] == "credited"
    assert process_event(store, stripe, event(), "price_credit")["status"] == "already_processed_or_review"
    stripe.session["payment_status"] = "unpaid"
    assert process_event(store, stripe, event("checkout.session.expired"), "price_credit")["status"] == "paid"
    assert store.balance("u")["available"] == 250


@pytest.mark.parametrize("kind", ["charge.refunded", "charge.dispute.created", "radar.early_fraud_warning.created"])
def test_live_risk_events_hold_new_spend_and_late_fulfillment(store, kind):
    stripe = LiveFixture()
    create_checkout(store, stripe, "u", "o", 500, config().origin, "price_credit")
    risk = {"id": "evt_risk", "livemode": True, "type": kind,
            "data": {"object": {"payment_intent": "pi_1"}}}
    assert process_event(store, stripe, risk, "price_credit")["status"] == "review"
    process_event(store, stripe, event(), "price_credit")
    assert store.balance("u")["billing_hold"]
    assert store.balance("u")["available"] == 0


def test_live_subscription_reuses_price_without_mutating_metadata(store):
    stripe = SubscriptionStripe()
    stripe.livemode = True
    stripe.products = {"price_plan": "prod_premium"}
    for obj in (stripe.price, stripe.sub, stripe.invoice, stripe.event, stripe.invoice["lines"]["data"][0]):
        obj["livemode"] = True
    stripe.price.update(product="prod_premium", metadata={})
    assert deliver(store, stripe)["status"] == "credited"
    assert store.balance("u", now=START+1)["available"] == 2000


def test_live_cancellation_stops_annual_grants_without_changing_stripe_subscription(store):
    from app.services.research_credit_subscriptions import grant_due, month_boundary
    stripe = SubscriptionStripe(interval="year")
    stripe.livemode = True
    stripe.products = {"price_plan":"prod_premium"}
    for obj in (stripe.price, stripe.sub, stripe.invoice, stripe.event, stripe.invoice["lines"]["data"][0]):
        obj["livemode"] = True
    stripe.price.update(product="prod_premium", metadata={})
    assert deliver(store, stripe)["status"] == "credited"
    stripe.sub["status"] = "canceled"
    stripe.event.update(type="customer.subscription.deleted", created=START+10, data={"object":{"id":"sub_1"}})
    deliver(store, stripe)
    stripe.sub["status"] = "active"
    stripe.event.update(type="customer.subscription.updated", created=START)
    deliver(store, stripe)
    assert not grant_due(store, "u", now=month_boundary(START,1))
    assert store.balance("u", now=month_boundary(START,1))["available"] == 0


def test_live_http_checkout_is_off_but_owned_confirmation_and_refresh_work(monkeypatch, store):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.routers import research_credits as api
    stripe = LiveFixture(enabled=False)
    monkeypatch.setattr(api, "configured", lambda: (store, stripe, config().origin, "price_credit"))
    monkeypatch.setattr(api, "current_user", lambda *a, **k: SimpleNamespace(id=1, email_verified_at=1))
    app = FastAPI()
    app.include_router(api.router)
    app.dependency_overrides[api.get_db] = lambda: None
    api.rate_limiter.reset()

    with TestClient(app) as client:
        headers = {"origin": config().origin}
        response = client.post("/research-credits/checkout", headers=headers,
            json={"amount_cents":500, "request_id":"c0297685-920e-4799-a31b-653556f5a885"})
        assert response.status_code == 503 and stripe.calls == []
        store.create_order("1", "o", 500)
        store.bind_session("1", "o", "cs_live_1")
        response = client.post("/research-credits/confirm", headers=headers, json={"session_id":"cs_live_1"})
        assert response.status_code == 200 and response.json()["sandbox"] is False
        assert response.json()["balance"]["available"] == 250
        balance = client.get("/research-credits/balance").json()
        assert balance["available"] == 250 and balance["checkout_enabled"] is False
    api.rate_limiter.reset()


def test_live_webhook_requires_signature_account_mode_and_version_and_fulfills_once(monkeypatch, store):
    import time
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.routers import research_credits as api
    from app.services.research_credit_checkout import API_VERSION
    stripe = LiveStripe(config())
    fixture = LiveFixture()
    verified = {**event(), "api_version": API_VERSION}
    def request(method, path, data=None, **kwargs):
        if path == "account": return {"id": "acct_expected"}
        if path.startswith("events/"): return copy.deepcopy(verified)
        return fixture.request(method, path, data, **kwargs)
    monkeypatch.setattr(stripe, "_request", request)
    monkeypatch.setattr(api, "configured", lambda: (store, stripe, config().origin, "price_credit"))
    app = FastAPI(); app.include_router(api.router)
    app.dependency_overrides[api.get_db] = lambda: None
    store.create_order("u", "o", 500)
    store.bind_session("u", "o", "cs_live_1")
    payload = json.dumps(verified).encode(); stamp = int(time.time())
    signature = hmac.new(b"whsec_synthetic", str(stamp).encode()+b"."+payload, hashlib.sha256).hexdigest()
    with TestClient(app) as client:
        path = "/research-credits/stripe-webhook"
        assert client.post(path, content=payload).status_code == 400
        headers = {"stripe-signature": f"t={stamp},v1={signature}"}
        verified["type"] = "unrelated.event"
        assert client.post(path, content=payload, headers=headers).status_code == 409
        assert store.balance("u")["available"] == 0
        verified["type"] = "checkout.session.completed"
        verified["api_version"] = "older-account-default"
        assert client.post(path, content=payload, headers=headers).json()["status"] == "credited"
        assert client.post(path, content=payload, headers=headers).json()["status"] == "already_processed_or_review"
        assert store.balance("u")["available"] == 250


def test_live_webhook_snapshot_must_use_pinned_api_version():
    with pytest.raises(CreditError, match="API version"):
        LiveStripe(config()).verify_event({**event(), "api_version": "old"})


def test_reconciliation_reuses_verified_payment_and_never_releases_holds(store):
    from app.services.research_credit_reconciliation import reconcile_checkout, pending_orders
    stripe = LiveFixture()
    create_checkout(store, stripe, "u", "o", 500, config().origin, "price_credit")
    assert len(pending_orders(store)) == 1
    assert reconcile_checkout(store, stripe, "cs_live_1", "price_credit")["status"] == "credited"
    assert pending_orders(store) == []
    assert reconcile_checkout(store, stripe, "cs_live_1", "price_credit")["status"] == "already_processed_or_review"
    store.hold_payment("evt_refund", "pi_1", "charge.refunded")
    with pytest.raises(CreditError, match="hold"):
        reconcile_checkout(store, stripe, "cs_live_1", "price_credit")
    with pytest.raises(CreditError, match="existing"):
        reconcile_checkout(store, stripe, "cs_live_unknown", "price_credit")


def test_catalogue_preflight_is_read_only_and_rejects_twenty_cent_price(monkeypatch):
    from app.services.research_credit_live import verify_live_catalogue
    calls = []
    stripe = LiveStripe(config())
    def request(method, path, data=None, **kwargs):
        calls.append(method)
        if path == "account": return {"id": "acct_expected"}
        name = path.split("/")[-1]
        if path.startswith("products/"): return {"id": name, "livemode": True, "active": True}
        if name == "price_credit": return LiveFixture().price
        return dict(id=name, livemode=True, active=True, product="prod_premium", currency="usd",
            unit_amount=2495, type="recurring", billing_scheme="per_unit", recurring={"interval":"month", "interval_count":1})
    monkeypatch.setattr(stripe, "_request", request)
    assert verify_live_catalogue(stripe)["credit_unit_amount"] == 2
    assert set(calls) == {"GET"}
    bad = {**LiveFixture().price, "unit_amount": 20}
    monkeypatch.setattr(stripe, "_request", lambda *a, **k: bad)
    with pytest.raises(CreditError):
        verify_live_catalogue(stripe)


def test_explicit_application_database_reuse_requires_exclusive_source_and_pins(live_env, monkeypatch):
    monkeypatch.setenv("WALNUT_CREDITS_LIVE_USE_APP_DATABASE", "1")
    monkeypatch.setenv("DATABASE_URL", "postgres://local:synthetic@approved.internal/credits")
    with pytest.raises(CreditError, match="exactly one"):
        live_configuration()
    monkeypatch.delenv("WALNUT_CREDITS_LIVE_DATABASE_URL")
    assert live_configuration().database_url.startswith("postgresql+psycopg://")
    monkeypatch.setenv("WALNUT_CREDITS_LIVE_DATABASE_HOST", "wrong.internal")
    with pytest.raises(CreditError, match="destination"):
        live_configuration()


def test_live_checkout_return_does_not_depend_on_unfinished_chat(store):
    stripe = LiveFixture()
    create_checkout(store, stripe, "u", "independent", 500, config().origin, "price_credit")
    payload = next(call[2] for call in stripe.calls if call[0] == "POST")
    assert payload["success_url"].startswith(config().origin + "/account/billing?")
    assert payload["cancel_url"].startswith(config().origin + "/account/billing?")


def test_credit_webhook_ignores_existing_subscription_checkout(store):
    stripe = LiveFixture()
    stripe.session["mode"] = "subscription"
    assert process_event(store, stripe, event(), "price_credit") == {"status": "ignored"}
    assert store.balance("u")["available"] == 0


def test_legacy_webhook_credit_purchase_preserves_every_account_field(monkeypatch):
    from test_accounts_admin_stripe import _session, _user
    from app.routers.accounts import process_stripe_event
    from app.models import UserAccount
    monkeypatch.setenv("CT_DEFAULT_TIER", "free")
    db = _session()
    try:
        user = _user(db, "credit-protection@example.com")
        user.stripe_customer_id = "cus_existing"
        user.stripe_subscription_id = "sub_existing"
        user.stripe_price_id = "price_existing"
        user.subscription_status = "active"
        user.subscription_plan = "pro"
        db.commit(); db.refresh(user)
        before = {c.name: getattr(user, c.name) for c in UserAccount.__table__.columns}
        incoming = {"id":"evt_credit_topup_isolation", "type":"checkout.session.completed", "data":{"object":{
            "object":"checkout.session", "id":"cs_live_credit", "mode":"payment",
            "customer":"cus_new_payment", "customer_email":user.email, "client_reference_id":str(user.id),
            "metadata":{"walnut_catalog":"walnut_research_v3", "walnut_order":"owned_credit_order"}}}}
        assert process_stripe_event(db, incoming)["status"] == "ignored"
        process_stripe_event(db, incoming)
        db.refresh(user)
        assert {c.name: getattr(user, c.name) for c in UserAccount.__table__.columns} == before
    finally:
        db.close()


def test_initialization_dry_run_uses_memory_only_and_repeats_without_new_grants():
    from sqlalchemy import create_engine
    from app.services.research_credits import CreditStore
    from scripts.dry_run_research_credit_subscribers import simulate
    stripe = SubscriptionStripe()
    stripe.livemode = True; stripe.products = {"price_plan":"prod_premium"}
    stripe.sub["latest_invoice"] = "in_1"
    for obj in (stripe.price,stripe.sub,stripe.invoice,stripe.invoice["lines"]["data"][0]):
        obj["livemode"] = True
    stripe.price.update(product="prod_premium",metadata={})
    engine = create_engine("sqlite://")
    shadow = CreditStore(engine); shadow.install_schema()
    try:
        result = simulate(shadow,stripe,[{"id":"u","stripe_customer_id":"cus_1","stripe_subscription_id":"sub_1"}],now=START+1)
        assert result["proposed_credits"] == 2000
        assert result["repeat_additional_grants"] == result["production_writes"] == 0
        assert result["stripe_resource_reads"] == 3
    finally:
        engine.dispose()
