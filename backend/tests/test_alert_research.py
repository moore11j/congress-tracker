import json
import re
from datetime import timedelta
from dataclasses import replace

import pytest
from starlette.requests import Request
from fastapi import HTTPException
from app.models import EmailDelivery, MonitoringAlert, WatchlistResearchLink as Link
from app.services import email_intraday as mail, watchlist_research as research
from app.routers import accounts
from test_email_digests import _user, _watchlist
from test_watchlist_attribution import account, NOW


@pytest.fixture(autouse=True)
def enable(monkeypatch):
    monkeypatch.setenv("WALNUT_WATCHLIST_RESEARCH","1")
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED","1")
    monkeypatch.setenv("FRONTEND_BASE_URL","https://app.example.test")
    monkeypatch.setattr("socket.socket.connect",lambda *a,**k: pytest.fail("network call"))


def stock(user,watch,ticker="NVDA",builtin=True,when=NOW):
    payload=dict(rule_name="5% Price Increase",price_alert=True,daily_price_rule=True,
        builtin_move=builtin,delivery="immediate",conditions=[dict(condition="increase",target=5,value=10,matched=True)],
        price_observation=dict(status="ok",session_date="2026-12-09",reference_date="2026-12-08",
                               reference_price=100,current_price=110,change_pct=10))
    alert=MonitoringAlert(id=2,user_id=user.id,source_type="watchlist",source_id=str(watch.id),
        alert_type="custom_alert",symbol=ticker,event_created_at=when,payload_json=json.dumps(payload))
    c=mail._signal_alert_candidate(user,alert,{ticker})
    assert c.skip_reason is None
    return c


def run(db,candidates,monkeypatch,preview=False,market=False):
    monkeypatch.setattr(mail,"_signal_intraday_candidates",lambda *a,**kw:candidates)
    return mail.run_intraday_alert_sweep(db,now=NOW,dry_run=preview,custom_price_only=True,market_hours_only=market)


def test_database_sweep_with_real_subscription_and_explicit_rule(account,monkeypatch):
    from test_email_digests import _monitoring_alert
    db,u,w,calls=account
    for index,sym in enumerate(["NVDA","MSFT","AMD"]):
        payload=dict(rule_name="5% Price Increase",price_alert=True,builtin_move=index<2,delivery="immediate",
            daily_price_rule=True,conditions=[dict(condition="increase",target=5,value=10,matched=True)],
            price_observation=dict(status="ok",session_date="2026-12-09",reference_date="2026-12-08",
                                   reference_price=100,current_price=110,change_pct=10))
        _monitoring_alert(db,u,w,alert_type="custom_alert",symbol=sym,ts=NOW-timedelta(seconds=10+index),
                          event_id=-100-index,payload=payload)
    db.commit()
    results=mail.run_intraday_alert_sweep(db,custom_price_only=True,now=NOW,dry_run=False,market_hours_only=False)
    assert sorted(r["item_count"] for r in results if r["status"]=="sent")==[1,2]
    assert len(calls)==2
    mail.run_intraday_alert_sweep(db,custom_price_only=True,now=NOW,dry_run=False,market_hours_only=False)
    assert len(calls)==2
    import os
    if os.getenv("WALNUT_TEST_EVIDENCE"):
        from pathlib import Path
        # Keep this fixture offline. No real unsubscribe or tracking links.
        body=next(c["body_html"] for c in calls if "2 alerts" in c["subject"])
        body=re.sub(r'https?://[^"\s<>]+',lambda m:("#"+m[0].split("/ticker/")[1].split("#")[0]) if "/ticker/" in m[0] else "#",body)
        (Path(os.environ["WALNUT_TEST_EVIDENCE"])/"mock-email.html").write_text(body,encoding="utf8")


def test_grouped_across_sweeps_and_reordering(account,monkeypatch):
    db,u,w,calls=account
    a,b,c=[stock(u,w,x) for x in ("NVDA","MSFT","AAPL")]
    p=run(db,[a,b],monkeypatch,True)
    assert len(p)==1 and p[0]["item_count"]==2 and not calls and db.query(Link).count()==0
    r=run(db,[a,b,a],monkeypatch)
    assert mail.summarize_intraday_alert_results(r)["sent_count"]==1
    assert mail.summarize_intraday_alert_results(r)["candidate_count"]==3
    assert "2 alerts" in calls[0]["subject"]
    for field in ("body_text","body_html"):
        for sym in ("NVDA","MSFT"):
            assert f"/ticker/{sym}#events~" in calls[0][field]
            assert f"Why is {sym} moving?" in calls[0][field]
    assert db.query(Link).count()==2
    assert db.query(EmailDelivery).one().status=="sent"
    assert "NVDA" not in db.query(EmailDelivery).one().payload_json
    run(db,[b,a,c],monkeypatch)
    assert len(calls)==2 and "/ticker/AAPL" in calls[-1]["body_text"] and "/ticker/MSFT" not in calls[-1]["body_text"]
    assert db.query(Link).count()==3


def test_disable_after_group_keeps_secondary_claim(account,monkeypatch):
    db,u,w,calls=account
    a,b,c=[stock(u,w,x) for x in ("NVDA","MSFT","AAPL")]
    run(db,[a,b],monkeypatch)
    monkeypatch.setenv("WALNUT_WATCHLIST_RESEARCH","0")
    assert run(db,[b],monkeypatch,True)[0]["status"]=="skipped"
    run(db,[b,a,c],monkeypatch)
    assert len(calls)==2 and db.query(Link).count()==2
    assert "#events~" not in calls[1]["body_text"]
    monkeypatch.setenv("WALNUT_WATCHLIST_RESEARCH","1")
    run(db,[c,b,a],monkeypatch)
    assert len(calls)==2


@pytest.mark.parametrize("index",[0,1])
def test_competing_sweep_preserves_unclaimed_member(account,monkeypatch,index):
    db,u,w,calls=account
    items=[stock(u,w,x) for x in ("MSFT","NVDA")]
    original=mail.send_email
    def race(*args,**kwargs):
        monkeypatch.setattr(mail,"send_email",original)
        run(db,[items[index]],monkeypatch)
        return original(*args,**kwargs)
    monkeypatch.setattr(mail,"send_email",race)
    results=run(db,items,monkeypatch)
    assert sorted(row["status"] for row in results)==["sent","skipped"]
    assert len(calls)==2 and db.query(Link).count()==db.query(EmailDelivery).count()==2
    for symbol in ("MSFT","NVDA"):
        assert sum("/ticker/"+symbol+"#" in entry["body_text"] for entry in calls)==1


def test_individual_rules_and_recipients(account,monkeypatch):
    db,u,w,calls=account
    other=_user(db,"other@example.test")
    second=_watchlist(db,other)
    run(db,[stock(u,w),stock(u,w,"AMD",False),stock(other,second,"IBM")],monkeypatch)
    assert len(calls)==3 and len({m["to_email"] for m in calls})==2
    assert all(m["body_text"].count("/ticker/")==1 for m in calls)


def test_batch_size_and_escape(account,monkeypatch):
    db,u,w,calls=account
    items=[stock(u,w,"AZ"+str(i)) for i in range(10)]
    items[1].context["why_notable"]="<script>evil()</script>"
    run(db,items,monkeypatch)
    assert len(calls)==2 and db.query(Link).count()==10
    assert "<script>" not in calls[0]["body_html"] and "&lt;script&gt;" in calls[0]["body_html"]


def test_disabled_and_blocked(account,monkeypatch):
    db,u,w,calls=account
    a=stock(u,w)
    run(db,[replace(a,skip_reason="unverified_daily_price_reference")],monkeypatch)
    monkeypatch.setattr(mail,"is_market_hours",lambda *a:False)
    run(db,[a],monkeypatch,market=True)
    u.signals_notifications=False
    run(db,[a],monkeypatch)
    assert not calls and db.query(Link).count()==0
    u.signals_notifications=True
    monkeypatch.setenv("WALNUT_WATCHLIST_RESEARCH","0")
    run(db,[a],monkeypatch)
    assert "/watchlists/" in calls[0]["body_text"] and not db.query(Link).count()


def test_failed_provider_never_requeues_secondary(account,monkeypatch):
    db,u,w,calls=account
    def fail(**kwargs):
        calls.append(1)
        raise TimeoutError("ambiguous")
    monkeypatch.setattr("app.services.email_delivery._send_with_provider", fail)
    a,b=stock(u,w),stock(u,w,"AMD")
    assert run(db,[a,b],monkeypatch)[0]["status"]=="failed"
    run(db,[b],monkeypatch)
    assert len(calls)==1 and db.query(Link).count()==2
    assert not research.report(db,NOW)["all"]["messages"]


def test_engagement_window_and_consent(account,monkeypatch):
    db,u,w,calls=account
    run(db,[stock(u,w),stock(u,w,"MSFT")],monkeypatch)
    msg=db.query(EmailDelivery).one()
    t=msg.sent_at
    token=re.search(r"/ticker/NVDA#events~([\w-]{32})",calls[0]["body_text"])[1]
    assert token not in msg.payload_json and not db.query(Link).filter_by(token_hash=token).first()
    stage=accounts.AlertInteraction(token=token,symbol="NVDA",stage="landing")
    def req(cookie="a1",origin="https://app.walnutmarkets.com",gpc="0"):
        return Request({"type":"http","path":"/api/analytics/watchlist-research","scheme":"http","server":("localhost",3000),
                        "headers":[(b"cookie",("walnut_privacy_consent=v1."+cookie).encode()),
            (b"origin",origin.encode()),(b"sec-gpc",gpc.encode())]})
    monkeypatch.setattr(accounts,"current_user",lambda *a,**kw:u)
    for request in [req("a0"),req(""),req(origin="https://example.test"),req(gpc="1")]:
        assert accounts.watchlist_interaction(stage,request,db).status_code==204
    other=_user(db,"forwarded@example.test")
    for key,sym,who,at in [(token,"NVDA",other,t),(token,"AMD",u,t),("a"*32,"NVDA",u,t),(token,"NVDA",u,t+timedelta(hours=24))]:
        research.record(db,key,sym,"landing","",who,at)
    assert research.report(db,t)["all"]["landed"]==0
    research.record(db,token,"NVDA","landing","",None,t)
    assert research.report(db,t)["all"]["landed"]==1 and not research.report(db,t)["all"]["returned"]
    assert accounts.watchlist_interaction(stage,req(),db).status_code==204
    for _ in range(2):
        research.record(db,token,"NVDA","research","financials",u,t+timedelta(minutes=3))
    research.record(db,token,"NVDA","research","events",u,t+timedelta(minutes=4))
    assert db.query(Link).filter_by(symbol="NVDA").one().panel=="financials"
    assert research.report(db,t)["pending_messages"]==1
    report=research.report(db,t+timedelta(hours=25))["mature"]
    assert report==dict(messages=1,links=2,recipients=1,landed=1,returned=1,researched=1,returned_recipients=1,researched_recipients=1,click_history_complete=0,provider_clicks=None)
    assert token not in str(report) and u.email not in str(report)
    with pytest.raises(HTTPException):
        accounts.watchlist_engagement(req(),db,28)


def test_postmark_export_counts_only_research_clicks(account,monkeypatch):
    db,u,w,calls=account
    run(db,[stock(u,w),stock(u,w,"AMD")],monkeypatch)
    delivery=db.query(EmailDelivery).one()
    from datetime import timezone
    t=delivery.sent_at.replace(tzinfo=timezone.utc)
    check=t+timedelta(hours=26)
    url=re.search(r"https://app.example.test/ticker/AMD#events~[\w-]{32}",calls[0]["body_text"])[0]
    def clicked(link):
        return dict(Type="LinkClicked",ReceivedAt=(t+timedelta(minutes=3)).isoformat(),Details={"Link":link})
    details=dict(MessageID="simulated",TrackLinks="HtmlAndText",
                 MessageEvents=[dict(Type="Delivered"),clicked("https://app.example.test/unsubscribe")])
    assert not research.ingest_click_history(db,dict(details,MessageID="wrong"),check)
    assert research.ingest_click_history(db,details,check)
    assert research.report(db,check)["mature"]["provider_clicks"]==0
    details["MessageEvents"].extend([clicked(url),clicked(url)])
    for _ in range(2):
        assert research.ingest_click_history(db,details,check)
    assert research.report(db,check)["mature"]["provider_clicks"]==1
    assert not research.report(db,check)["mature"]["returned"]
    assert db.query(Link).filter(Link.clicked_at.is_not(None)).one().symbol=="AMD"


def test_fallbacks_and_template(account):
    db,u,w,calls=account
    assert not research.is_stock(stock(u,w,"UNKNOWN"))
    assert not research.is_stock(stock(u,w,"X/../Y"))
    assert not research.is_stock(replace(stock(u,w),watchlist_id=None))
    item=stock(u,w)
    ctx=research.research_context([(item,"fixture")],"https://app.example.test")
    url=ctx["alert_url"]
    body=research.decorate({"body_html":f'<a href="{url}">Review signal</a><a href="/unsubscribe">Stop</a>',
                            "body_text":"Review signal: "+url},ctx["_research_links"])
    assert "Review signal" not in str(body) and body["body_html"].count(url)==1 and "/unsubscribe" in str(body)
