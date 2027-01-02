from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

from app.auth import SESSION_COOKIE_NAME, sign_session_payload
from app.db import Base, ensure_email_notification_schema
from app.models import (
    ConfirmationMonitoringEvent,
    EmailDelivery,
    EmailTemplate,
    Event,
    MonitoringAlert,
    NotificationSubscription,
    Security,
    UserAccount,
    Watchlist,
    WatchlistItem,
)
from app.routers.accounts import AdminDigestRunNowPayload, AdminDigestSendTestPayload, admin_run_email_digest_now, admin_send_monitoring_digest_test
from app.services.email_digests import build_monitoring_digest, build_signal_alert_digest, build_watchlist_activity_digest, daily_digest_window, monitoring_email_send_day, run_digest_job, send_monitoring_digest, send_signal_alert_digest, send_watchlist_activity_digest
from app.services.email_intraday import _signal_alert_candidate, _watchlist_candidate, is_market_hours, run_intraday_alert_sweep, summarize_intraday_alert_results
from app.services.email_renderer import render_template_string
from app.services.email_templates import seed_default_email_templates
from app.services.event_calendar import CalendarFetchResult


def test_late_digest_run_cannot_claim_next_report_day():
    from app.services.email_digests import _digest_key

    # Actual incident: Sep 9 at 6:43pm Pacific is Sep 10 UTC.
    late_start, late_end = daily_digest_window(now=datetime(2026, 9, 10, 1, 43, tzinfo=timezone.utc))
    today_start, today_end = daily_digest_window(now=datetime(2026, 9, 10, 20, 5, tzinfo=timezone.utc))
    retry_start, retry_end = daily_digest_window(now=datetime(2026, 9, 10, 20, 50, tzinfo=timezone.utc))
    assert late_end == datetime(2026, 9, 9, 20, 5, tzinfo=timezone.utc)
    assert (retry_start, retry_end) == (today_start, today_end)
    assert _digest_key("alerts.signal_alert", 1, None, late_start, late_end).endswith("report:2026-09-09")
    assert _digest_key("alerts.signal_alert", 1, None, today_start, today_end).endswith("report:2026-09-10")


def test_repeated_daily_price_rows_share_one_delivery_identity():
    from app.services.email_intraday import _intraday_key

    user = UserAccount(id=1, email="price-identity@example.test")
    keys = []
    for alert_id, hour, watchlist_id in [(7034, 16, 1), (7037, 18, 1), (7040, 19, 2)]:
        alert = MonitoringAlert(id=alert_id, user_id=1, source_type="watchlist", source_id=str(watchlist_id), alert_type="custom_alert", symbol="NBIS", event_created_at=datetime(2026, 9, 10, hour, 48, tzinfo=timezone.utc), payload_json=json.dumps({"rule_name": "5% Price Decrease", "price_alert": True, "conditions": [{"condition": "Price % change decreases by 5% over 1 day", "target": 5.0, "value": -5.245, "matched": True}]}))
        keys.append(_intraday_key(_signal_alert_candidate(user, alert, {"NBIS"})))
    assert len(set(keys)) == 1


def test_daily_price_email_blocks_unverified_reference_and_explains_verified_move():
    user = UserAccount(id=1, email="price-reference@example.test")
    payload = {"custom_alert": True, "rule_name": "5% Price Decrease", "price_alert": True,
               "daily_price_rule": True, "conditions": [{"condition": "Price % change decreases by 5% over 1 day",
               "target": 5, "value": -6.08, "matched": True}]}
    alert = MonitoringAlert(id=1, user_id=1, source_type="watchlist", source_id="1", alert_type="custom_alert",
        symbol="ONDS", event_created_at=datetime(2026, 9, 16, 14, tzinfo=timezone.utc), payload_json=json.dumps(payload))
    assert _signal_alert_candidate(user, alert, {"ONDS"}).skip_reason == "unverified_daily_price_reference"
    payload["price_observation"] = {"status": "ok", "session_date": "2026-09-16", "reference_date": "2026-09-15",
                                    "reference_price": 7.24, "current_price": 6.80, "change_pct": (6.80 / 7.24 - 1) * 100}
    alert.payload_json = json.dumps(payload)
    candidate = _signal_alert_candidate(user, alert, {"ONDS"})
    assert candidate.skip_reason is None
    assert "-6.08% from the 2026-09-15 close of $7.2400 to $6.8000" in candidate.context["why_notable"]


def test_digest_failure_for_one_user_does_not_skip_other_users(monkeypatch):
    import app.services.email_digests as service

    db = _session()
    try:
        users = [_user(db, "first-digest@example.test"), _user(db, "second-digest@example.test")]
        monkeypatch.setattr(service, "_eligible_monitoring_digest_users", lambda *a, **k: users)
        def preview(db, user, *args, **kwargs):
            if user.id == users[0].id:
                raise RuntimeError("transient database failure")
            return {"user_id": user.id, "status": "would_send"}
        monkeypatch.setattr(service, "_preview_signal_alert_digest", preview)
        results = run_digest_job(db, kind="monitoring", dry_run=True, now=datetime(2026, 9, 10, 20, 5, tzinfo=timezone.utc))
        assert [r["status"] for r in results] == ["failed", "would_send"]
    finally:
        db.close()


class FakePostmarkResponse:
    status_code = 200

    def json(self):
        return {"MessageID": "message-id"}


def _session():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    ensure_email_notification_schema(engine)
    Session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    db = Session()
    seed_default_email_templates(db)
    return db


def _request_for_user(user: UserAccount) -> Request:
    token = sign_session_payload({"uid": user.id, "email": user.email})
    return Request({"type": "http", "method": "GET", "path": "/", "headers": [(b"cookie", f"{SESSION_COOKIE_NAME}={token}".encode())]})


def _user(db, email: str, *, role: str = "user", watchlist_notifications: bool = True, tier: str = "premium") -> UserAccount:
    user = UserAccount(
        email=email,
        first_name="Ada",
        role=role,
        entitlement_tier=tier,
        watchlist_activity_notifications=watchlist_notifications,
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    return user


def _watchlist(
    db,
    user: UserAccount,
    *,
    active_subscription: bool = True,
    only_if_new: bool = True,
    alert_triggers: list[str] | None = None,
    source_payload: dict | None = None,
) -> Watchlist:
    watchlist = Watchlist(name=f"{user.id} AI", owner_user_id=user.id)
    security = db.execute(select(Security).where(Security.symbol == "NVDA")).scalar_one_or_none()
    if security is None:
        security = Security(symbol="NVDA", name="Nvidia", asset_class="stock", sector=None)
        db.add(security)
    db.add(watchlist)
    db.flush()
    db.add(WatchlistItem(watchlist_id=watchlist.id, security_id=security.id))
    db.add(
        NotificationSubscription(
            email=user.email,
            source_type="watchlist",
            source_id=str(watchlist.id),
            source_name=watchlist.name,
            frequency="daily",
            only_if_new=only_if_new,
            active=active_subscription,
            source_payload_json=json.dumps(source_payload or {}),
            alert_triggers_json=json.dumps(
                alert_triggers
                if alert_triggers is not None
                else [
                    "cross_source_confirmation",
                    "smart_score_threshold",
                    "monitor_state",
                    "large_trade_threshold",
                    "government_contract",
                    "institutional_activity",
                    "price_volume",
                    "fundamentals",
                    "congress_activity",
                    "insider_activity",
                ]
            ),
        )
    )
    db.commit()
    db.refresh(watchlist)
    return watchlist


def _event(db, symbol: str = "NVDA", *, ts: datetime | None = None) -> Event:
    now = ts or datetime.now(timezone.utc)
    event = Event(
        event_type="congress_trade",
        ts=now,
        event_date=now,
        symbol=symbol,
        source="test",
        impact_score=82,
        payload_json=json.dumps({"smart_score": 82}),
        member_name="Example Member",
        trade_type="purchase",
        amount_min=15_001,
        amount_max=50_000,
    )
    db.add(event)
    db.commit()
    db.refresh(event)
    return event


def _bare_event(
    db,
    symbol: str = "NVDA",
    *,
    event_type: str = "congress_trade",
    ts: datetime | None = None,
    payload: dict | None = None,
    member_name: str | None = None,
    member_bioguide_id: str | None = None,
    impact_score: float | None = None,
    amount_max: float | None = None,
) -> Event:
    now = ts or datetime.now(timezone.utc)
    event = Event(
        event_type=event_type,
        ts=now,
        event_date=now,
        symbol=symbol,
        source="test",
        impact_score=impact_score,
        payload_json=json.dumps(payload or {}),
        member_name=member_name,
        member_bioguide_id=member_bioguide_id,
        trade_type="purchase",
        amount_min=None,
        amount_max=amount_max,
    )
    db.add(event)
    db.commit()
    db.refresh(event)
    return event


def _monitoring_alert(
    db,
    user: UserAccount,
    watchlist: Watchlist,
    *,
    source_type: str = "watchlist",
    source_id: str | None = None,
    alert_type: str = "watchlist_activity",
    event_id: int = 777,
    symbol: str = "NVDA",
    ts: datetime | None = None,
    title: str | None = None,
    body: str | None = None,
    payload: dict | None = None,
) -> MonitoringAlert:
    # The query window excludes its endpoint. A coarse clock can return
    # the same timestamp for the fixture and the following digest call.
    now = ts or (datetime.now(timezone.utc) - timedelta(seconds=1))
    alert = MonitoringAlert(
        user_id=user.id,
        source_type=source_type,
        source_id=source_id or str(watchlist.id),
        source_name=watchlist.name,
        event_id=event_id,
        alert_type=alert_type,
        symbol=symbol,
        title=title or f"{symbol} has fresh monitored activity",
        body=body if body is not None else "New monitored activity.",
        payload_json=json.dumps(payload if payload is not None else {"score": 88, "direction": "bullish"}),
        event_created_at=now,
    )
    db.add(alert)
    db.commit()
    db.refresh(alert)
    return alert


def _confirmation_event(
    db,
    user: UserAccount,
    watchlist: Watchlist,
    *,
    ticker: str = "XOM",
    ts: datetime | None = None,
    event_type: str = "confirmation_upgraded",
    score_after: int = 84,
) -> ConfirmationMonitoringEvent:
    now = ts or (datetime.now(timezone.utc) - timedelta(seconds=1))
    event = ConfirmationMonitoringEvent(
        user_id=user.id,
        watchlist_id=watchlist.id,
        ticker=ticker,
        event_type=event_type,
        title=f"{ticker} confirmation score rose",
        body="Confirmation strengthened.",
        score_before=50,
        score_after=score_after,
        band_before="moderate",
        band_after="strong",
        direction_before="mixed",
        direction_after="bullish",
        source_count_before=1,
        source_count_after=3,
        payload_json="{}",
        created_at=now,
    )
    db.add(event)
    db.commit()
    db.refresh(event)
    return event


def test_institutional_watchlist_activity_digest_is_pro_gated():
    db = _session()
    try:
        since = datetime.now(timezone.utc) - timedelta(days=1)
        premium_user = _user(db, "premium-institutional-digest@example.com", tier="premium")
        premium_watchlist = _watchlist(db, premium_user)
        pro_user = _user(db, "pro-institutional-digest@example.com", tier="pro")
        pro_watchlist = _watchlist(db, pro_user)
        event = _bare_event(
            db,
            event_type="institutional_accumulation",
            payload={"holder_name": "Blue Ridge Capital", "filing_date": datetime.now(timezone.utc).date().isoformat()},
            member_name="Blue Ridge Capital",
            impact_score=90,
        )
        event.amount_min = 10_000_000
        event.amount_max = 10_000_000
        db.commit()

        premium_digest = build_watchlist_activity_digest(db, premium_user, premium_watchlist, since)
        pro_digest = build_watchlist_activity_digest(db, pro_user, pro_watchlist, since)

        assert premium_digest.items_count == 0
        assert "Blue Ridge Capital" not in premium_digest.context["items_text"]
        assert pro_digest.items_count == 1
        assert pro_digest.items[0]["event_type"] == "institutional accumulation"
    finally:
        db.close()


def test_institutional_monitoring_digest_alert_details_are_pro_gated():
    db = _session()
    try:
        since = datetime.now(timezone.utc) - timedelta(days=1)
        premium_user = _user(db, "premium-monitoring-digest@example.com", tier="premium")
        premium_watchlist = _watchlist(db, premium_user)
        pro_user = _user(db, "pro-monitoring-digest@example.com", tier="pro")
        pro_watchlist = _watchlist(db, pro_user)
        _monitoring_alert(
            db,
            premium_user,
            premium_watchlist,
            alert_type="institutional_accumulation",
            title="NVDA Institutional Activity",
            body="Blue Ridge Capital reported a larger NVDA position.",
            payload={"event": {"holder_name": "Blue Ridge Capital", "direction": "bullish", "smart_score": 90}},
        )
        _monitoring_alert(
            db,
            pro_user,
            pro_watchlist,
            alert_type="institutional_accumulation",
            title="NVDA Institutional Activity",
            body="Blue Ridge Capital reported a larger NVDA position.",
            payload={"event": {"holder_name": "Blue Ridge Capital", "direction": "bullish", "smart_score": 90}},
        )

        premium_digest = build_monitoring_digest(db, premium_user, premium_watchlist, since)
        pro_digest = build_monitoring_digest(db, pro_user, pro_watchlist, since)

        assert premium_digest.items_count == 0
        assert "Blue Ridge Capital" not in premium_digest.context["items_text"]
        assert pro_digest.items_count == 1
        assert "Blue Ridge Capital" in pro_digest.context["items_text"]
    finally:
        db.close()


def test_intraday_institutional_email_candidates_are_pro_gated(monkeypatch):
    db = _session()
    try:
        now = datetime.now(timezone.utc)
        premium_user = _user(db, "premium-intraday@example.com", tier="premium")
        _watchlist(db, premium_user)
        pro_user = _user(db, "pro-intraday@example.com", tier="pro")
        _watchlist(db, pro_user)
        event = _bare_event(
            db,
            event_type="institutional_accumulation",
            payload={"holder_name": "Blue Ridge Capital", "filing_date": now.date().isoformat(), "smart_score": 95},
            member_name="Blue Ridge Capital",
            impact_score=95,
        )
        event.amount_min = 5_000_000
        event.amount_max = 5_000_000
        db.commit()
        monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")

        results = run_intraday_alert_sweep(
            db,
            lookback_minutes=120,
            limit=10,
            dry_run=True,
            now=now + timedelta(minutes=1),
            market_hours_only=False,
        )

        assert [item["to_email"] for item in results] == ["pro-intraday@example.com"]
        assert results[0]["event_type"] == "institutional_accumulation"
    finally:
        db.close()


def test_watchlist_digest_skips_when_user_toggle_disabled():
    db = _session()
    try:
        user = _user(db, "toggle@example.com", watchlist_notifications=False)
        watchlist = _watchlist(db, user)
        _event(db)

        result = send_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "skipped"
        assert result["error"] == "user_alerts_disabled"
        row = db.execute(select(EmailDelivery)).scalar_one()
        assert row.template_key == "alerts.watchlist_activity"
    finally:
        db.close()


def test_watchlist_digest_skips_when_subscription_inactive_unless_forced():
    db = _session()
    try:
        user = _user(db, "inactive@example.com")
        watchlist = _watchlist(db, user, active_subscription=False)
        _event(db)

        result = send_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "skipped"
        assert result["error"] == "watchlist_digest_inactive"
    finally:
        db.close()


def test_watchlist_digest_only_new_logs_no_new_items():
    db = _session()
    try:
        user = _user(db, "nonew@example.com")
        watchlist = _watchlist(db, user, only_if_new=True)
        _event(db, ts=datetime.now(timezone.utc) - timedelta(days=5))

        result = send_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(hours=1))

        assert result["status"] == "skipped"
        assert result["error"] == "no_new_items"
    finally:
        db.close()


def test_watchlist_digest_resolves_insider_actor_from_payload():
    db = _session()
    try:
        user = _user(db, "insider-name@example.com")
        watchlist = _watchlist(db, user)
        _bare_event(
            db,
            event_type="insider_trade",
            payload={"raw": {"reportingName": "Mercer Park Brand Acquisition Corp"}},
        )

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items[0]["actor"] == "Mercer Park Brand Acquisition Corp"
        assert digest.items[0]["actor"] != "Unknown"
    finally:
        db.close()


def test_watchlist_activity_digest_respects_trigger_preferences():
    db = _session()
    try:
        user = _user(db, "daily-trigger-filter@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["insider_activity"])
        _bare_event(db, event_type="congress_trade", member_name="Member")
        _bare_event(
            db,
            event_type="insider_trade",
            payload={"raw": {"reportingName": "Nvidia Officer"}},
            member_name="Nvidia Officer",
        )

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items[0]["event_type"] == "insider trade"
        assert "congress trade" not in digest.context["items_text"]
    finally:
        db.close()


def test_watchlist_digest_hides_score_column_when_all_scores_missing():
    db = _session()
    try:
        user = _user(db, "score-hidden@example.com")
        watchlist = _watchlist(db, user)
        _bare_event(db)

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert ">Score<" not in digest.context["items_html"]
        assert "n/a" not in digest.context["items_html"].lower()
        assert "score" not in digest.context["items_text"].lower()
    finally:
        db.close()


def test_watchlist_digest_mixed_scores_use_dash_for_missing_values():
    db = _session()
    try:
        user = _user(db, "score-mixed@example.com")
        watchlist = _watchlist(db, user)
        _bare_event(db, ts=datetime.now(timezone.utc) - timedelta(minutes=2))
        _bare_event(db, ts=datetime.now(timezone.utc), payload={"smart_score": 91})

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert ">Score<" in digest.context["items_html"]
        assert ">91<" in digest.context["items_html"]
        assert "&mdash;" in digest.context["items_html"]
        assert "n/a" not in digest.context["items_html"].lower()
    finally:
        db.close()


def test_watchlist_digest_caps_display_rows_and_reports_more_count():
    db = _session()
    try:
        user = _user(db, "watchlist-cap@example.com")
        watchlist = _watchlist(db, user)
        base = datetime.now(timezone.utc)
        for idx in range(12):
            _bare_event(db, ts=base - timedelta(minutes=idx), member_name=f"Member {idx}")

        digest = build_watchlist_activity_digest(db, user, watchlist, base - timedelta(days=1))

        assert digest.items_count == 12
        assert digest.context["items_html"].count("<tr>") == 11
        assert "Showing 10 of 12 items" in digest.context["items_html"]
        assert "Showing 10 of 12 items" in digest.context["items_text"]
    finally:
        db.close()


def test_watchlist_digest_includes_enabled_news_and_press(monkeypatch):
    def fake_stock_news(*, symbol: str, page: int = 0, limit: int = 20):
        assert symbol == "NVDA"
        return {
            "items": [
                {
                    "symbol": "NVDA",
                    "title": "Nvidia announces new AI platform",
                    "site": "MarketWire",
                    "published_at": "2026-06-05T15:30:00+00:00",
                    "url": "https://example.com/nvda-news",
                    "image_url": "https://example.com/nvda.jpg",
                    "summary": "Fresh product news.",
                },
                {
                    "symbol": "NVDA",
                    "title": "Old Nvidia article",
                    "site": "MarketWire",
                    "published_at": "2026-06-01T15:30:00+00:00",
                    "url": "https://example.com/nvda-old",
                    "image_url": "https://example.com/old.jpg",
                },
            ]
        }

    def fake_press_releases(*, symbol: str, page: int = 0, limit: int = 20):
        assert symbol == "NVDA"
        return {
            "items": [
                {
                    "symbol": "NVDA",
                    "title": "Nvidia posts investor update",
                    "site": "Nvidia",
                    "published_at": "2026-06-05T16:00:00+00:00",
                    "url": "https://example.com/nvda-release",
                }
            ]
        }

    monkeypatch.setattr("app.services.email_digests.get_stock_news", fake_stock_news)
    monkeypatch.setattr("app.services.email_digests.get_press_releases", fake_press_releases)
    db = _session()
    try:
        user = _user(db, "watchlist-news@example.com")
        watchlist = _watchlist(db, user, source_payload={"watchlist_news_enabled": True})

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime(2026, 6, 5, tzinfo=timezone.utc))

        assert digest.items_count == 2
        assert "2 new filings, events, or market items" in digest.summary
        assert "Nvidia announces new AI platform" in digest.context["market_news_text"]
        assert "Nvidia posts investor update" in digest.context["market_news_text"]
        assert "Old Nvidia article" not in digest.context["market_news_text"]
        assert "https://example.com/nvda.jpg" in digest.context["market_news_html"]
        assert "https://example.com/nvda-release" in digest.context["market_news_html"]
    finally:
        db.close()


def test_watchlist_digest_omits_news_when_setting_disabled(monkeypatch):
    def fail_stock_news(**_kwargs):
        raise AssertionError("stock news should not be fetched")

    def fail_press_releases(**_kwargs):
        raise AssertionError("press releases should not be fetched")

    monkeypatch.setattr("app.services.email_digests.get_stock_news", fail_stock_news)
    monkeypatch.setattr("app.services.email_digests.get_press_releases", fail_press_releases)
    db = _session()
    try:
        user = _user(db, "watchlist-news-disabled@example.com")
        watchlist = _watchlist(db, user)

        digest = build_watchlist_activity_digest(db, user, watchlist, datetime(2026, 6, 5, tzinfo=timezone.utc))

        assert digest.items_count == 0
        assert digest.context["market_news_text"] == ""
        assert digest.context["market_news_html"] == ""
    finally:
        db.close()


def test_watchlist_digest_idempotency_prevents_duplicate_delivery_rows(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "idempotent@example.com")
        watchlist = _watchlist(db, user)
        _event(db)
        since = datetime.now(timezone.utc) - timedelta(days=1)

        first = send_watchlist_activity_digest(db, user, watchlist, since)
        second = send_watchlist_activity_digest(db, user, watchlist, since)

        assert first["id"] == second["id"]
        assert first["status"] == "log_only"
        assert second["status"] == "skipped"
        assert second["error"] == "duplicate_window_already_sent"
        assert db.query(EmailDelivery).count() == 1
    finally:
        db.close()


def test_monitoring_digest_send_wrapper_targets_ranked_digest(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "monitoring-alert@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="watchlist", alert_type="insider_trade")

        result = send_monitoring_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "log_only"
        assert result["item_count"] == 1
        assert result["template_key"] == "alerts.signal_alert"
        assert result["rendered_preview"]["sample_items"][0]["why_notable"] == "NVDA has fresh monitored activity"
    finally:
        db.close()


def test_monitoring_digest_send_wrapper_uses_ranked_template_sender(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("POSTMARK_SERVER_TOKEN", "server-token")
    monkeypatch.setenv("EMAIL_FROM_ALERTS", "Walnut Alerts <alerts@walnut-intel.com>")
    captured = {}

    def fake_post(url, headers, json, timeout):
        captured.update(json)
        return FakePostmarkResponse()

    monkeypatch.setattr("app.services.email_delivery.requests.post", fake_post)
    db = _session()
    try:
        user = _user(db, "monitoring-sender@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="watchlist", alert_type="smart_score_threshold")
        template = db.execute(select(EmailTemplate).where(EmailTemplate.template_key == "alerts.signal_alert")).scalar_one()
        template.from_email = "alerts@walnutmarkets.com"
        db.commit()

        result = send_monitoring_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        row = db.execute(select(EmailDelivery)).scalar_one()
        assert result["status"] == "sent"
        assert captured["From"] == "Walnut Alerts <alerts@walnutmarkets.com>"
        assert row.from_email == "alerts@walnutmarkets.com"
        assert row.template_key == "alerts.signal_alert"
    finally:
        db.close()


def test_monitoring_digest_uses_window_label_and_friendly_pt_timestamp():
    db = _session()
    try:
        user = _user(db, "monitoring-window@example.com")
        watchlist = _watchlist(db, user)
        alert_ts = datetime(2026, 6, 5, 4, 20, tzinfo=timezone.utc)
        _monitoring_alert(db, user, watchlist, ts=alert_ts)

        digest = build_monitoring_digest(
            db,
            user,
            watchlist,
            datetime(2026, 5, 30, 7, 0, tzinfo=timezone.utc),
            window_end=datetime(2026, 6, 5, 4, 30, tzinfo=timezone.utc),
        )

        assert "Jun 4, 2026" in digest.context["digest_date"]
        assert "Jun 5, 2026" not in digest.context["digest_date"]
        assert "Jun 4, 2026, 9:20 PM PT" in digest.context["items_text"]
        assert "UTC" not in digest.context["items_text"]
    finally:
        db.close()


def test_monitoring_digest_excludes_broken_unknown_rows():
    db = _session()
    try:
        user = _user(db, "monitoring-unknown@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, symbol="UNKNOWN", payload={})

        digest = build_monitoring_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 0
        assert "UNKNOWN" not in digest.context["items_text"]
    finally:
        db.close()


def test_signal_digest_includes_saved_screen_monitoring_alert(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "signal-alert@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold")

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "log_only"
        assert result["item_count"] >= 1
        assert any(item["source_stack"] == "Bullish confirmation screen" for item in result["rendered_preview"]["sample_items"])
    finally:
        db.close()


def test_signal_digest_uses_template_sender_over_alerts_env(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("POSTMARK_SERVER_TOKEN", "server-token")
    monkeypatch.setenv("EMAIL_FROM_ALERTS", "Walnut Alerts <alerts@walnut-intel.com>")
    captured = {}

    def fake_post(url, headers, json, timeout):
        captured.update(json)
        return FakePostmarkResponse()

    monkeypatch.setattr("app.services.email_delivery.requests.post", fake_post)
    db = _session()
    try:
        user = _user(db, "signal-sender@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold")
        template = db.execute(select(EmailTemplate).where(EmailTemplate.template_key == "alerts.signal_alert")).scalar_one()
        template.from_email = "alerts@walnutmarkets.com"
        db.commit()

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        row = db.execute(select(EmailDelivery)).scalar_one()
        assert result["status"] == "sent"
        assert captured["From"] == "Walnut Alerts <alerts@walnutmarkets.com>"
        assert row.from_email == "alerts@walnutmarkets.com"
    finally:
        db.close()


def test_signal_digest_excludes_raw_watchlist_trade_events(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "signal-raw-excluded@example.com")
        _watchlist(db, user)
        _event(db, symbol="NVDA")

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "log_only"
        assert result["item_count"] == 1
        assert result["excluded_reasons"]["activity_section_only"] == 1
    finally:
        db.close()


def test_monitoring_digest_includes_next_week_calendar_dates_for_paid_users(monkeypatch):
    captured = {}

    def fake_upcoming(db, user, *, start, end, scope, limit, kinds=None, allow_live_fetch=True):
        assert allow_live_fetch is False
        captured.update({"start": start, "end": end, "scope": scope, "limit": limit, "kinds": kinds})
        return CalendarFetchResult(
            items=[
                {
                    "id": "earnings:test",
                    "kind": "earnings",
                    "date": "2026-07-13",
                    "symbol": "NVDA",
                    "title": "NVDA earnings",
                    "subtitle": "EPS est. 1.02",
                }
            ],
            errors=[],
        )

    monkeypatch.setattr("app.services.email_digests.upcoming_event_calendar_items", fake_upcoming)
    db = _session()
    try:
        user = _user(db, "calendar-digest@example.com", tier="premium")
        _watchlist(db, user)

        digest = build_signal_alert_digest(
            db,
            user,
            datetime(2026, 7, 9, 7, 0, tzinfo=timezone.utc),
            window_end=datetime(2026, 7, 10, 7, 0, tzinfo=timezone.utc),
        )

        assert captured["start"].isoformat() == "2026-07-10"
        assert captured["end"].isoformat() == "2026-07-17"
        assert captured["scope"] == "watchlist"
        assert captured["limit"] == 20
        assert captured["kinds"] == ("economic", "earnings", "dividend", "ipo", "split")
        assert "NVDA earnings" in digest.context["upcoming_events_text"]
        assert "NVDA earnings" in digest.context["upcoming_events_html"]
        assert digest.context["calendar_alert_filters_text"] == "Economic, Earnings, Dividends, IPOs, Splits"
    finally:
        db.close()


def test_monitoring_digest_ipo_calendar_detail_prefers_company_name(monkeypatch):
    def fake_upcoming(db, user, *, start, end, scope, limit, kinds=None, allow_live_fetch=True):
        assert allow_live_fetch is False
        return CalendarFetchResult(
            items=[
                {
                    "id": "ipo:goro",
                    "kind": "ipo",
                    "date": "2026-07-20",
                    "symbol": "GORO",
                    "company": "Gold Resource Corporation",
                    "title": "GORO IPO",
                    "subtitle": "Expected",
                },
            ],
            errors=[],
        )

    monkeypatch.setattr("app.services.email_digests.upcoming_event_calendar_items", fake_upcoming)
    db = _session()
    try:
        user = _user(db, "calendar-ipo-detail@example.com", tier="premium")
        _watchlist(db, user)

        digest = build_signal_alert_digest(
            db,
            user,
            datetime(2026, 7, 19, 7, 0, tzinfo=timezone.utc),
            window_end=datetime(2026, 7, 20, 7, 0, tzinfo=timezone.utc),
        )

        assert "Gold Resource Corporation" in digest.context["upcoming_events_text"]
        assert "Gold Resource Corporation" in digest.context["upcoming_events_html"]
        assert ">Expected<" not in digest.context["upcoming_events_html"]
    finally:
        db.close()


def test_monitoring_digest_filters_calendar_dates_by_saved_event_kinds(monkeypatch):
    def fake_upcoming(db, user, *, start, end, scope, limit, kinds=None, allow_live_fetch=True):
        assert allow_live_fetch is False
        assert kinds == ("earnings",)
        return CalendarFetchResult(
            items=[
                {"id": "earnings:test", "kind": "earnings", "date": "2026-07-14", "symbol": "NVDA", "title": "NVDA earnings"},
            ],
            errors=[],
        )

    monkeypatch.setattr("app.services.email_digests.upcoming_event_calendar_items", fake_upcoming)
    db = _session()
    try:
        user = _user(db, "calendar-kind-filter@example.com", tier="premium")
        _watchlist(db, user)
        db.add(
            NotificationSubscription(
                email=user.email,
                source_type="event_calendar",
                source_id="watchlist",
                source_name="Event calendar alerts",
                source_payload_json=json.dumps({"scope": "watchlist", "calendar_kinds": ["earnings"]}),
                active=True,
                frequency="daily",
                only_if_new=False,
                alert_triggers_json=json.dumps(["event_calendar"]),
            )
        )
        db.commit()

        digest = build_signal_alert_digest(
            db,
            user,
            datetime(2026, 7, 9, 7, 0, tzinfo=timezone.utc),
            window_end=datetime(2026, 7, 10, 7, 0, tzinfo=timezone.utc),
        )

        assert digest.context["calendar_alert_filters_text"] == "Earnings"
        assert "NVDA earnings" in digest.context["upcoming_events_text"]
        assert "CPI MoM" not in digest.context["upcoming_events_text"]
        assert "SPY dividend" not in digest.context["upcoming_events_text"]
    finally:
        db.close()


def test_monitoring_digest_hides_calendar_dates_for_free_users(monkeypatch):
    called = False

    def fake_upcoming(*args, **kwargs):
        nonlocal called
        called = True
        return CalendarFetchResult(items=[], errors=[])

    monkeypatch.setattr("app.services.email_digests.upcoming_event_calendar_items", fake_upcoming)
    db = _session()
    try:
        user = _user(db, "calendar-free-digest@example.com", tier="free")
        _watchlist(db, user)

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert called is False
        assert digest.context["upcoming_events_text"] == digest.context["upcoming_events_html"] == ""
    finally:
        db.close()


def test_signal_digest_excludes_unknown_ticker_rows():
    db = _session()
    try:
        user = _user(db, "signal-unknown@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold", symbol="UNKNOWN")

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 0
        assert digest.diagnostics["candidate_count"] == 1
        assert digest.diagnostics["excluded_reasons"]["missing_ticker"] == 1
        assert "UNKNOWN" not in digest.context["signals_text"]
        assert "--" not in digest.context["signals_text"]
    finally:
        db.close()


def test_signal_digest_excludes_null_score_rows():
    db = _session()
    try:
        user = _user(db, "signal-null-score@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="smart_score_threshold",
            symbol="NBIS",
            payload={"direction": "bearish"},
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 0
        assert digest.diagnostics["excluded_reasons"]["missing_score"] == 1
        assert "NBIS" not in digest.context["signals_text"]
    finally:
        db.close()


def test_signal_digest_excludes_generic_saved_screen_refresh_rows():
    db = _session()
    try:
        user = _user(db, "signal-refresh@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="saved_screen_refreshed",
            symbol="NVDA",
            title="Bullish confirmation screen refreshed",
            payload={"score": 91, "direction": "bullish"},
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 0
        assert digest.diagnostics["excluded_reasons"]["internal_refresh_event"] == 1
        assert "Bullish confirmation screen refreshed" not in digest.context["signals_text"]
    finally:
        db.close()


def test_signal_digest_includes_resolved_scored_signal_with_source_and_link():
    db = _session()
    try:
        user = _user(db, "signal-qualified@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="cross_source_confirmation",
            symbol="NBIS",
            title="NBIS lost multi-source confirmation",
            payload={"score": 39, "direction": "bearish", "source_stack": "Insiders + price/volume"},
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        item = digest.items[0]
        assert item["ticker"] == "NBIS"
        assert item["signal_score"] == 39
        assert item["direction"] == "bearish"
        assert item["why_notable"] == "NBIS lost multi-source confirmation"
        assert item["source_stack"] == "Insiders + price/volume"
        assert item["href"].endswith("/ticker/NBIS")
        assert "NBIS" in digest.context["signals_text"]
        assert "Insiders + price/volume" in digest.context["signals_text"]
    finally:
        db.close()


def test_signal_digest_includes_source_monitoring_alert_without_score():
    db = _session()
    try:
        user = _user(db, "signal-price-volume-source@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(
            db,
            user,
            watchlist,
            alert_type="price_volume_flip",
            symbol="NVDA",
            title="NVDA price/volume flipped from Mixed to Bearish",
            payload={"direction": "bearish", "source_stack": "Price/volume"},
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items[0]["alert_type"] == "price_volume_flip"
        assert digest.items[0]["source_stack"] == "Price/volume"
        assert "price/volume flipped" in digest.context["signals_text"]
    finally:
        db.close()


def test_signal_digest_does_not_cap_non_content_monitoring_changes():
    db = _session()
    try:
        user = _user(db, "signal-source-balance@example.com")
        watchlist = _watchlist(db, user)
        now = datetime.now(timezone.utc)
        saved_screen_symbols = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META")
        for index, symbol in enumerate(saved_screen_symbols):
            _monitoring_alert(
                db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold",
                event_id=1000 + index, symbol=symbol, ts=now - timedelta(minutes=index),
                payload={"score": 100 - index, "direction": "bullish"},
            )
        for index, symbol in enumerate(("TSLA", "IBM")):
            _monitoring_alert(
                db, user, watchlist, source_type="watchlist", alert_type="smart_score_threshold",
                event_id=2000 + index, symbol=symbol, ts=now - timedelta(minutes=10 + index),
                payload={"score": 80 - index, "direction": "bullish"},
            )

        digest = build_signal_alert_digest(db, user, now - timedelta(days=1))

        assert len(digest.items) == 8
        assert len([item for item in digest.items if item["source_type"] == "saved_screen"]) == 6
        assert {item["ticker"] for item in digest.items if item["source_type"] == "watchlist"} == {"TSLA", "IBM"}
        assert digest.context["signal_cta_label"] == "View all"
        assert "content_category_display_limit" not in digest.diagnostics["excluded_reasons"]
    finally:
        db.close()


def test_signal_digest_includes_up_to_four_daily_news_and_press_releases():
    db = _session()
    try:
        user = _user(db, "daily-news-press@example.com")
        delivery_modes = {
            "bullish_bearish_monitor": "off",
            "congress": "off",
            "conviction_threshold": "off",
            "cross_source": "off",
            "fundamentals": "off",
            "government_contracts": "off",
            "insiders": "off",
            "institutional_activity": "off",
            "large_trade_contract": "off",
            "news": "daily",
            "press_releases": "daily",
        }
        watchlist = _watchlist(
            db,
            user,
            source_payload={
                "daily_digest_enabled": True,
                "intraday_alerts_enabled": False,
                "alert_delivery_modes": delivery_modes,
            },
        )
        now = datetime.now(timezone.utc)
        for index in range(5):
            _monitoring_alert(
                db,
                user,
                watchlist,
                alert_type="news_article",
                event_id=30_000 + index,
                symbol=f"N{index:03}",
                ts=now - timedelta(minutes=index),
                title=f"News story {index}",
                payload={"event": {"summary": f"News summary {index}"}},
            )
            _monitoring_alert(
                db,
                user,
                watchlist,
                alert_type="press_release",
                event_id=40_000 + index,
                symbol=f"P{index:03}",
                ts=now - timedelta(minutes=10 + index),
                title=f"Press release {index}",
                payload={"event": {"summary": f"Press summary {index}"}},
            )

        digest = build_signal_alert_digest(db, user, now - timedelta(days=1))

        assert digest.items == []
        assert digest.items_count == 8
        assert digest.context["watchlist_news_html"].count("News story") == 4
        assert digest.context["press_releases_html"].count("Press release ") == 4
        assert "Score" not in digest.context["watchlist_news_html"]
        assert "Direction" not in digest.context["press_releases_html"]
        assert digest.context["signals_text"] == ""
        assert digest.diagnostics["excluded_reasons"]["content_category_display_limit"] == 2
    finally:
        db.close()


def test_signal_digest_materializes_a_daily_press_release_event():
    db = _session()
    try:
        user = _user(db, "daily-press-materialized@example.com")
        delivery_modes = {
            "bullish_bearish_monitor": "off",
            "congress": "off",
            "conviction_threshold": "off",
            "cross_source": "off",
            "fundamentals": "off",
            "government_contracts": "off",
            "insiders": "off",
            "institutional_activity": "off",
            "large_trade_contract": "off",
            "news": "off",
            "press_releases": "daily",
        }
        _watchlist(
            db,
            user,
            source_payload={
                "daily_digest_enabled": True,
                "intraday_alerts_enabled": False,
                "alert_delivery_modes": delivery_modes,
            },
        )
        now = datetime.now(timezone.utc)
        _bare_event(
            db,
            event_type="press_release",
            ts=now - timedelta(minutes=5),
            payload={"title": "Micron opens training center", "summary": "A new official company release."},
        )

        digest = build_signal_alert_digest(db, user, now - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items == []
        assert "Micron opens training center" in digest.context["press_releases_text"]
        assert digest.context["signals_text"] == ""
    finally:
        db.close()


def test_ranked_monitoring_digest_labels_confirmation_screen_and_groups_activity_sections():
    db = _session()
    try:
        user = _user(db, "signal-activity-sections@example.com", tier="pro")
        watchlist = _watchlist(db, user)
        _confirmation_event(db, user, watchlist, ticker="TSM", score_after=90)
        congress = _bare_event(
            db,
            symbol="NVDA",
            event_type="congress_trade",
            member_name="Rep. Example",
            payload={"trade_price": 125.25, "smart_score": 88},
            amount_max=50_000,
        )
        insider = _bare_event(
            db,
            symbol="MSFT",
            event_type="insider_trade",
            member_name=None,
            payload={"raw": {"reportingName": "Jane CFO"}, "price": 88.50, "direction": "bearish"},
            amount_max=2_500_000,
        )
        contract = _bare_event(
            db,
            symbol="LMT",
            event_type="government_contract",
            payload={"awarding_agency": "Department of Defense", "direction": "bullish"},
            amount_max=25_000_000,
        )
        institutional = _bare_event(
            db,
            symbol="AMD",
            event_type="institutional_accumulation",
            member_name="Blue Ridge Capital",
            payload={"holder_name": "Blue Ridge Capital", "direction": "bullish", "value_delta_usd": 10_000_000},
        )
        for event in (congress, insider, contract, institutional):
            _monitoring_alert(
                db,
                user,
                watchlist,
                source_type="watchlist",
                alert_type=event.event_type,
                event_id=event.id,
                symbol=event.symbol or "NVDA",
                title=f"{event.symbol} monitored activity",
                payload={"direction": "bullish"},
            )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        tsm = next(item for item in digest.items if item["ticker"] == "TSM")
        assert tsm["source_stack"] == watchlist.name
        assert "Score 50 -> 90" in tsm["why_notable"]
        assert "Rep. Example" in digest.context["congress_trades_html"]
        assert "$125.25" in digest.context["congress_trades_html"]
        assert "Jane CFO" in digest.context["insider_trades_html"]
        assert "$88.50" in digest.context["insider_trades_html"]
        assert "Department of Defense" in digest.context["government_contracts_html"]
        assert "$25,000,000" in digest.context["government_contracts_html"]
        assert "Blue Ridge Capital" in digest.context["institutional_activity_html"]
        assert "$10,000,000" in digest.context["institutional_activity_html"]
    finally:
        db.close()


def test_signal_digest_scheduled_send_skips_when_no_qualified_signals(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "signal-scheduled-skip@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold", symbol="UNKNOWN")

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert result["status"] == "skipped"
        assert result["error"] == "no_qualified_signals"
        assert result["candidate_count"] == 1
        assert result["qualified_count"] == 0
        assert result["excluded_count"] == 1
        assert result["excluded_reasons"]["missing_ticker"] == 1
    finally:
        db.close()


def test_signal_digest_force_test_does_not_change_scheduled_skip_logic(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "signal-force-empty@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold", symbol="UNKNOWN")
        since = datetime.now(timezone.utc) - timedelta(days=1)

        forced = send_signal_alert_digest(db, user, since, force=True)
        scheduled = send_signal_alert_digest(db, user, since)

        assert forced["status"] == "log_only"
        assert forced["item_count"] == 0
        assert scheduled["status"] == "skipped"
        assert scheduled["error"] == "no_qualified_signals"
    finally:
        db.close()


def test_admin_monitoring_digest_run_now_reports_watchlist_monitoring_items():
    db = _session()
    try:
        admin = _user(db, "monitoring-admin@example.com", role="admin")
        watchlist = _watchlist(db, admin)
        window_start, window_end = daily_digest_window(lookback_days=1)
        event_time = window_start + ((window_end - window_start) / 2)
        _monitoring_alert(db, admin, watchlist, source_type="watchlist", alert_type="insider_trade", event_id=1, symbol="UNKNOWN", ts=event_time)
        _monitoring_alert(db, admin, watchlist, source_type="watchlist", alert_type="insider_trade", event_id=2, symbol="NBIS", ts=event_time)

        result = admin_run_email_digest_now(
            AdminDigestRunNowPayload(kind="monitoring", lookback_days=1, limit=10, dry_run=True, force=True),
            _request_for_user(admin),
            db,
        )

        assert result["summary"]["qualified_count"] == 1
        assert result["items"][0]["template_key"] == "alerts.signal_alert"
        assert result["items"][0]["item_count"] == 1
        assert result["items"][0]["rendered_preview"]["sample_items"][0]["ticker"] == "NBIS"
    finally:
        db.close()


def test_single_signal_alert_subject_targets_one_ticker(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "single-signal@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold", symbol="XOM")

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))
        row = db.execute(select(EmailDelivery).where(EmailDelivery.id == result["id"])).scalar_one()

        assert row.subject == "Walnut monitoring digest"
        assert result["rendered_preview"]["sample_items"] == [result["rendered_preview"]["sample_items"][0]]
        assert result["rendered_preview"]["sample_items"][0]["ticker"] == "XOM"
    finally:
        db.close()


def test_multi_signal_digest_subject_matches_digest_content(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "multi-signal@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold", event_id=1, symbol="XOM")
        _confirmation_event(db, user, watchlist, ticker="MSFT")

        result = send_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))
        row = db.execute(select(EmailDelivery).where(EmailDelivery.id == result["id"])).scalar_one()
        tickers = {item["ticker"] for item in result["rendered_preview"]["sample_items"]}

        assert row.subject == "Walnut monitoring digest"
        assert result["item_count"] == 2
        assert {"XOM", "MSFT"}.issubset(tickers)
    finally:
        db.close()


def test_intraday_dry_run_keeps_low_priority_watchlist_item_in_digest():
    db = _session()
    try:
        user = _user(db, "intraday-low@example.com")
        _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="signal", ts=now - timedelta(minutes=5), impact_score=25, payload={"smart_score": 25})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)
        summary = summarize_intraday_alert_results(results)

        assert summary["candidate_count"] == 1
        assert summary["skipped_count"] == 1
        assert summary["skip_reasons"]["low_priority"] == 1
        assert results[0]["status"] == "skipped"
    finally:
        db.close()


def test_intraday_high_priority_watchlist_item_sends(monkeypatch):
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "intraday-watchlist@example.com")
        _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="signal", ts=now - timedelta(minutes=5), impact_score=91, payload={"smart_score": 91})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=False, now=now)
        summary = summarize_intraday_alert_results(results)

        assert summary["candidate_count"] == 1
        assert summary["sent_count"] == 1
        assert results[0]["status"] == "log_only"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["trigger"] == "smart_score_threshold"
    finally:
        db.close()


def test_intraday_high_conviction_signal_sends(monkeypatch):
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "intraday-signal@example.com")
        watchlist = _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="smart_score_threshold",
            symbol="NVDA",
            ts=now - timedelta(minutes=5),
        )

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=False, now=now)
        summary = summarize_intraday_alert_results(results)

        assert summary["candidate_count"] == 1
        assert summary["sent_count"] == 1
        assert results[0]["status"] == "log_only"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["trigger"] == "smart_score_threshold"
    finally:
        db.close()


def test_intraday_watchlist_trigger_preferences_are_enforced():
    db = _session()
    try:
        user = _user(db, "intraday-trigger-disabled@example.com")
        _watchlist(db, user, alert_triggers=["government_contract"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="signal", ts=now - timedelta(minutes=5), impact_score=91, payload={"smart_score": 91})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)
        summary = summarize_intraday_alert_results(results)

        assert summary["candidate_count"] == 1
        assert summary["skipped_count"] == 1
        assert results[0]["trigger"] == "smart_score_threshold"
        assert results[0]["skip_reason"] == "trigger_disabled"
    finally:
        db.close()


def test_intraday_watchlist_congress_trigger_catches_high_score_congress_trade():
    db = _session()
    try:
        user = _user(db, "intraday-congress-only@example.com")
        _watchlist(db, user, alert_triggers=["congress_activity"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="congress_trade", ts=now - timedelta(minutes=5), impact_score=91, payload={"smart_score": 91})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["event_type"] == "congress_trade"
        assert results[0]["trigger"] == "congress_activity"
    finally:
        db.close()


def test_intraday_member_watch_uses_member_label_and_public_congress_source():
    db = _session()
    try:
        user = _user(db, "intraday-member-label@example.com")
        watchlist = _watchlist(db, user)
        db.add(
            WatchlistItem(
                watchlist_id=watchlist.id,
                target_type="member",
                target_value="P000197",
                target_label="Nancy Pelosi",
            )
        )
        db.commit()
        event = _bare_event(
            db,
            symbol="BE",
            member_name="Nancy Pelosi",
            member_bioguide_id="FMP_HOUSE_CA11",
            impact_score=91,
            payload={"smart_score": 91, "source_stack": "house_fmp"},
        )

        candidate = _watchlist_candidate(db, user, watchlist, event)

        assert candidate.context["alert_title"] == "Watchlist activity: Nancy Pelosi"
        assert "Nancy Pelosi involving BE" in candidate.context["alert_intro"]
        assert candidate.context["ticker"] == "BE"
        assert candidate.context["source_stack"] == "Congress Disclosures"
    finally:
        db.close()


def test_member_watchlist_congress_trade_uses_name_fallback_for_legacy_provider_id():
    db = _session()
    try:
        user = _user(db, "intraday-member-target@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["congress_activity"])
        db.query(WatchlistItem).filter(WatchlistItem.watchlist_id == watchlist.id).delete()
        db.add(
            WatchlistItem(
                watchlist_id=watchlist.id,
                target_type="member",
                target_value="P000197",
                target_label="Nancy Pelosi",
            )
        )
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(
            db,
            symbol="BE",
            event_type="congress_trade",
            ts=now - timedelta(minutes=5),
            member_name="Nancy Pelosi",
            member_bioguide_id="FMP_HOUSE_CA11",
        )

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert len(results) == 1
        assert results[0]["status"] == "would_send"
        assert results[0]["source_type"] == "watchlist"
        assert results[0]["source_id"] == str(watchlist.id)
        assert results[0]["ticker"] == "BE"
        assert results[0]["trigger"] == "congress_activity"
    finally:
        db.close()


def test_all_non_ticker_watchlist_target_types_are_included_in_intraday_delivery():
    db = _session()
    try:
        user = _user(db, "intraday-all-targets@example.com", tier="pro")
        watchlist = _watchlist(
            db,
            user,
            alert_triggers=["congress_activity", "insider_activity", "institutional_activity", "government_contract"],
        )
        db.query(WatchlistItem).filter(WatchlistItem.watchlist_id == watchlist.id).delete()
        db.add_all(
            [
                WatchlistItem(watchlist_id=watchlist.id, target_type="member", target_value="P000197", target_label="Nancy Pelosi"),
                WatchlistItem(watchlist_id=watchlist.id, target_type="insider", target_value="0000320193", target_label="Example Insider"),
                WatchlistItem(watchlist_id=watchlist.id, target_type="institution", target_value="0001067983", target_label="Example Institution"),
                WatchlistItem(watchlist_id=watchlist.id, target_type="department", target_value="Department of Defense", target_label="Department of Defense"),
            ]
        )
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(
            db,
            symbol="BE",
            event_type="congress_trade",
            ts=now - timedelta(minutes=5),
            member_name="Nancy Pelosi",
            member_bioguide_id="FMP_HOUSE_CA11",
        )
        _bare_event(
            db,
            symbol="AAPL",
            event_type="insider_trade",
            ts=now - timedelta(minutes=4),
            payload={"reporting_cik": "320193"},
        )
        _bare_event(
            db,
            symbol="BRK.B",
            event_type="institutional_buy",
            ts=now - timedelta(minutes=3),
            payload={"institution_cik": "1067983"},
        )
        _bare_event(
            db,
            symbol="NOC",
            event_type="government_contract",
            ts=now - timedelta(minutes=2),
            payload={"awarding_agency": "Department of Defense"},
            amount_max=500_000,
        )

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert {item["event_type"] for item in results} == {
            "congress_trade",
            "insider_trade",
            "institutional_buy",
            "government_contract",
        }
        assert all(item["status"] == "would_send" for item in results)
        assert {item["source_id"] for item in results} == {str(watchlist.id)}
    finally:
        db.close()


def test_member_watchlist_activity_digest_includes_legacy_provider_identity_event():
    db = _session()
    try:
        user = _user(db, "daily-member-target@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["congress_activity"])
        db.query(WatchlistItem).filter(WatchlistItem.watchlist_id == watchlist.id).delete()
        db.add(WatchlistItem(watchlist_id=watchlist.id, target_type="member", target_value="P000197", target_label="Nancy Pelosi"))
        now = datetime.now(timezone.utc)
        _bare_event(
            db,
            symbol="BE",
            event_type="congress_trade",
            ts=now - timedelta(minutes=5),
            member_name="Nancy Pelosi",
            member_bioguide_id="FMP_HOUSE_CA11",
        )

        digest = build_watchlist_activity_digest(db, user, watchlist, now - timedelta(hours=1))

        assert digest.items_count == 1
        assert digest.items[0]["ticker"] == "BE"
        assert digest.items[0]["event_type"] == "congress trade"
    finally:
        db.close()


def test_monitoring_digest_job_respects_daily_digest_subscription_flag():
    db = _session()
    try:
        user = _user(db, "daily-disabled@example.com")
        watchlist = _watchlist(db, user)
        subscription = db.execute(select(NotificationSubscription).where(NotificationSubscription.source_id == str(watchlist.id))).scalar_one()
        subscription.source_payload_json = json.dumps({"daily_digest_enabled": False, "intraday_alerts_enabled": True})
        _monitoring_alert(db, user, watchlist, source_type="saved_screen", alert_type="smart_score_threshold")
        db.commit()

        results = run_digest_job(db, kind="monitoring", lookback_days=1, dry_run=True)

        assert results == []
    finally:
        db.close()


def test_monitoring_digest_respects_watchlist_trigger_preferences():
    db = _session()
    try:
        user = _user(db, "monitoring-trigger-filter@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["insider_activity"])
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="watchlist",
            alert_type="congress_trade",
            event_id=1,
            symbol="NVDA",
            title="NVDA congress trade",
        )
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="watchlist",
            alert_type="insider_trade",
            event_id=2,
            symbol="TSM",
            title="TSM insider trade",
        )

        digest = build_monitoring_digest(db, user, watchlist, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items[0]["ticker"] == "TSM"
        assert "TSM insider trade" in digest.context["items_text"]
        assert "NVDA congress trade" not in digest.context["items_text"]
    finally:
        db.close()


def test_signal_digest_respects_watchlist_trigger_preferences():
    db = _session()
    try:
        user = _user(db, "signal-trigger-filter@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["government_contract"])
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="watchlist",
            alert_type="smart_score_threshold",
            title="NVDA score cleared threshold",
            payload={"score": 91, "direction": "bullish"},
        )
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="watchlist",
            alert_type="government_contract",
            title="NVDA government contract",
            payload={"direction": "bullish"},
            event_id=778,
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items[0]["alert_type"] == "government_contract"
        assert "government contract" in digest.context["signals_text"]
        assert "score cleared threshold" not in digest.context["signals_text"]
    finally:
        db.close()


def test_watchlist_activity_digest_preview_respects_daily_digest_subscription_flag():
    db = _session()
    try:
        user = _user(db, "watchlist-daily-disabled@example.com")
        watchlist = _watchlist(db, user)
        subscription = db.execute(select(NotificationSubscription).where(NotificationSubscription.source_id == str(watchlist.id))).scalar_one()
        subscription.source_payload_json = json.dumps({"daily_digest_enabled": False, "intraday_alerts_enabled": True})
        _event(db)
        db.commit()

        results = run_digest_job(
            db,
            kind="watchlist_activity",
            lookback_days=1,
            dry_run=True,
            now=datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc),
        )

        assert len(results) == 1
        assert results[0]["status"] == "skipped"
        assert results[0]["error"] == "watchlist_daily_digest_disabled"
    finally:
        db.close()


def test_intraday_watchlist_respects_intraday_subscription_flag():
    db = _session()
    try:
        user = _user(db, "intraday-disabled@example.com")
        watchlist = _watchlist(db, user)
        subscription = db.execute(select(NotificationSubscription).where(NotificationSubscription.source_id == str(watchlist.id))).scalar_one()
        subscription.source_payload_json = json.dumps({"daily_digest_enabled": True, "intraday_alerts_enabled": False})
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, ts=now - timedelta(minutes=5), impact_score=91, payload={"smart_score": 91})
        db.commit()

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results == []
    finally:
        db.close()


def test_intraday_saved_screen_entry_is_eligible_below_score_threshold():
    db = _session()
    try:
        user = _user(db, "intraday-saved-screen@example.com")
        watchlist = _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="entered_screen",
            symbol="NVDA",
            ts=now - timedelta(minutes=5),
            payload={
                "saved_screen_event": {
                    "ticker": "NVDA",
                    "event_type": "entered_screen",
                    "after": {"confirmation_score": 42, "direction": "bullish"},
                }
            },
        )

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["trigger"] == "saved_screen_entry"
    finally:
        db.close()


def test_intraday_saved_screen_respects_daily_delivery_setting():
    db = _session()
    try:
        user = _user(db, "daily-saved-screen@example.com")
        watchlist = _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        db.add(
            NotificationSubscription(
                email=user.email,
                source_type="saved_view",
                source_id="saved-screen:42",
                source_name="Bullish confirmation",
                frequency="daily",
                only_if_new=True,
                active=True,
                source_payload_json=json.dumps({"daily_digest_enabled": True, "intraday_alerts_enabled": False}),
                alert_triggers_json="[]",
            )
        )
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            source_id="42",
            alert_type="entered_screen",
            symbol="NVDA",
            ts=now - timedelta(minutes=5),
            payload={"saved_screen_event": {"ticker": "NVDA", "event_type": "entered_screen", "after": {"confirmation_score": 42}}},
        )
        db.commit()

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert len(results) == 1
        assert results[0]["status"] == "skipped"
        assert results[0]["error"] == "intraday_alerts_disabled"
    finally:
        db.close()


def test_intraday_watchlist_government_contract_candidate():
    db = _session()
    try:
        user = _user(db, "intraday-contract@example.com")
        _watchlist(db, user, alert_triggers=["government_contract"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="government_contract", ts=now - timedelta(minutes=5), payload={"direction": "bullish"})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["event_type"] == "government_contract"
        assert results[0]["trigger"] == "government_contract"
    finally:
        db.close()


def test_intraday_watchlist_institutional_activity_candidate():
    db = _session()
    try:
        user = _user(db, "intraday-institutional@example.com", tier="pro")
        _watchlist(db, user, alert_triggers=["institutional_activity"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, event_type="institutional_accumulation", ts=now - timedelta(minutes=5), payload={"direction": "bullish"})

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["event_type"] == "institutional_accumulation"
        assert results[0]["trigger"] == "institutional_activity"
    finally:
        db.close()


def test_intraday_watchlist_price_volume_monitoring_candidate():
    db = _session()
    try:
        user = _user(db, "intraday-price-volume@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["price_volume"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _confirmation_event(db, user, watchlist, ticker="NVDA", event_type="price_volume_flip", score_after=55, ts=now - timedelta(minutes=5))

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["event_type"] == "price_volume_flip"
        assert results[0]["trigger"] == "price_volume"
    finally:
        db.close()


def test_watchlist_price_volume_confirmation_sends_intraday_and_stays_in_daily_digest(monkeypatch):
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "jarod-mu-watchlist@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["price_volume"])
        mu = Security(symbol="MU", name="Micron", asset_class="stock", sector="Technology")
        db.add(mu)
        db.flush()
        db.add(WatchlistItem(watchlist_id=watchlist.id, security_id=mu.id))
        db.commit()

        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        for index in range(12):
            _bare_event(
                db,
                event_type="signal",
                ts=now - timedelta(minutes=20, seconds=index),
                impact_score=15,
                payload={"smart_score": 15},
            )
        _confirmation_event(
            db,
            user,
            watchlist,
            ticker="MU",
            event_type="price_volume_flip",
            score_after=57,
            ts=now - timedelta(minutes=5),
        )

        first_intraday = run_intraday_alert_sweep(db, lookback_minutes=60, limit=10, dry_run=False, now=now)
        second_intraday = run_intraday_alert_sweep(db, lookback_minutes=60, limit=10, dry_run=False, now=now)
        digest = send_signal_alert_digest(db, user, now - timedelta(days=1), window_end=now)
        duplicate_digest = send_signal_alert_digest(db, user, now - timedelta(days=1), window_end=now)

        mu_alerts = [item for item in first_intraday if item["event_type"] == "price_volume_flip" and item["ticker"] == "MU"]
        assert len(mu_alerts) == 1
        assert mu_alerts[0]["status"] == "log_only"
        assert mu_alerts[0]["trigger"] == "price_volume"
        assert any(item["event_type"] == "price_volume_flip" and item["status"] == "skipped" for item in second_intraday)
        assert digest["status"] == "log_only"
        assert any(item["ticker"] == "MU" and item["alert_type"] == "price_volume_flip" for item in digest["rendered_preview"]["sample_items"])
        assert duplicate_digest["status"] == "skipped"
        assert db.query(EmailDelivery).count() == 2
    finally:
        db.close()


def test_signal_digest_maps_watchlist_direction_flip_to_monitor_state_trigger():
    db = _session()
    try:
        user = _user(db, "direction-flip-digest@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["monitor_state"])
        _confirmation_event(
            db,
            user,
            watchlist,
            ticker="MU",
            event_type="direction_flipped",
            score_after=47,
        )

        digest = build_signal_alert_digest(db, user, datetime.now(timezone.utc) - timedelta(days=1))

        assert digest.items_count == 1
        assert digest.items[0]["ticker"] == "MU"
        assert digest.items[0]["trigger"] == "monitor_state"
    finally:
        db.close()


def test_intraday_watchlist_fundamental_monitoring_candidate():
    db = _session()
    try:
        user = _user(db, "intraday-fundamentals@example.com")
        watchlist = _watchlist(db, user, alert_triggers=["fundamentals"])
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _confirmation_event(db, user, watchlist, ticker="NVDA", event_type="fundamentals_flip", score_after=52, ts=now - timedelta(minutes=5))

        results = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=True, now=now)

        assert results[0]["status"] == "would_send"
        assert results[0]["template_key"] == "alerts.signal_intraday"
        assert results[0]["event_type"] == "fundamentals_flip"
        assert results[0]["trigger"] == "fundamentals"
    finally:
        db.close()


def test_intraday_custom_price_alert_renders_the_triggering_quote():
    db = _session()
    try:
        user = _user(db, "custom-price-intraday@example.com", tier="pro")
        watchlist = _watchlist(db, user)
        alert = MonitoringAlert(
            user_id=user.id,
            source_type="watchlist",
            source_id=str(watchlist.id),
            source_name=watchlist.name,
            event_id=-1,
            alert_type="custom_alert",
            symbol="NVDA",
            title="Custom Alert - 5% Price Increase",
            body="NVDA: Price % change increases by 5% over 1 day",
            payload_json=json.dumps({
                "custom_alert": True,
                "rule_name": "5% Price Increase",
                "delivery": "immediate",
                "price_alert": True,
                "trigger_price": 196.59,
            }),
            event_created_at=datetime.now(timezone.utc),
        )
        db.add(alert)
        db.commit()

        candidate = _signal_alert_candidate(user, alert, {"NVDA"})
        template = db.execute(select(EmailTemplate).where(EmailTemplate.template_key == "alerts.signal_intraday")).scalar_one()
        variables = json.loads(template.variables_json)
        rendered_html = render_template_string(template.body_html, candidate.context, variables, html=True)

        assert candidate.context["metric_label"] == "Price"
        assert candidate.context["metric_value"] == "$196.59"
        assert ">Price</td>" in rendered_html
        assert ">$196.59</td>" in rendered_html
        assert "Signal score" not in rendered_html
    finally:
        db.close()


def test_price_only_lane_recovers_old_same_day_alert_and_sends_once(monkeypatch):
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("POSTMARK_SERVER_TOKEN", "test-token")
    sends = []
    def fake_send(**kwargs):
        sends.append(kwargs)
        return "price-provider-message"
    def slow_general_lane(**kwargs):
        raise AssertionError("price alerts must not query general watchlist activity")
    monkeypatch.setattr("app.services.email_delivery._send_with_provider", fake_send)
    monkeypatch.setattr("app.services.email_intraday._collect_intraday_candidates", slow_general_lane)
    db = _session()
    try:
        user = _user(db, "independent-price@example.test", tier="pro")
        watchlist = _watchlist(db, user, source_payload={"intraday_alerts_enabled": True})
        now = datetime(2026, 9, 15, 18, tzinfo=timezone.utc)
        for index in range(3):
            db.add(MonitoringAlert(user_id=user.id, source_type="watchlist", source_id=str(watchlist.id),
                source_name=watchlist.name, event_id=-100-index, symbol="BMNR", alert_type="custom_alert",
                title="5% Price Decrease", event_created_at=now-timedelta(hours=2, minutes=index),
                payload_json=json.dumps({"rule_name": "5% Price Decrease", "delivery": "immediate", "price_alert": True,
                    "trigger_price": 23.6, "conditions": [{"condition": "Price % change decreases by 5% over 1 day", "target": 5}],
                    "price_observation": {"status": "ok", "session_date": "2026-09-15", "reference_date": "2026-09-14",
                        "reference_price": 25.76, "current_price": 23.6, "change_pct": (23.6/25.76-1)*100}})))
        db.commit()
        kwargs = dict(lookback_minutes=600, dry_run=False, now=now, custom_price_only=True)
        first = run_intraday_alert_sweep(db, **kwargs)
        second = run_intraday_alert_sweep(db, **kwargs)
        assert sum(item["status"] == "sent" for item in first) == 1
        assert all(item["status"] == "skipped" for item in second)
        assert len(sends) == 1
    finally:
        db.close()


def test_intraday_duplicate_run_does_not_resend(monkeypatch):
    monkeypatch.setenv("EMAIL_ALERT_INTRADAY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.delenv("POSTMARK_SERVER_TOKEN", raising=False)
    db = _session()
    try:
        user = _user(db, "intraday-duplicate@example.com")
        _watchlist(db, user)
        now = datetime(2026, 6, 5, 17, 0, tzinfo=timezone.utc)
        _bare_event(db, ts=now - timedelta(minutes=5), impact_score=92, payload={"smart_score": 92})

        first = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=False, now=now)
        second = run_intraday_alert_sweep(db, lookback_minutes=60, dry_run=False, now=now)
        second_summary = summarize_intraday_alert_results(second)

        assert first[0]["status"] == "log_only"
        assert second[0]["status"] == "skipped"
        assert second[0]["skip_reason"] == "duplicate_alert_already_sent"
        assert second_summary["sent_count"] == 0
        assert db.query(EmailDelivery).count() == 1
    finally:
        db.close()


def test_admin_digest_run_now_dry_run_requires_admin_and_returns_summary():
    db = _session()
    try:
        admin = _user(db, "run-admin@example.com", role="admin")
        user = _user(db, "run-reader@example.com")
        watchlist = _watchlist(db, user)
        window_start, window_end = daily_digest_window(lookback_days=1)
        event_time = window_start + ((window_end - window_start) / 2)
        _monitoring_alert(db, user, watchlist, source_type="watchlist", alert_type="smart_score_threshold", event_id=1, symbol="NVDA", ts=event_time)

        result = admin_run_email_digest_now(
            AdminDigestRunNowPayload(kind="monitoring", lookback_days=1, limit=10, dry_run=True, force=True),
            _request_for_user(admin),
            db,
        )

        assert result["dry_run"] is True
        assert result["summary"]["total"] == 1
        assert result["summary"]["would_send"] == 1
        assert any(item["item_count"] == 1 for item in result["items"])
        assert db.query(EmailDelivery).count() == 0
    finally:
        db.close()


def test_admin_monitoring_digest_endpoint_targets_ranked_digest(monkeypatch):
    db = _session()
    try:
        admin = _user(db, "admin@example.com", role="admin")
        user = _user(db, "reader@example.com")
        calls = []

        def fake_send(db_arg, user_arg, since_arg, force=False):
            calls.append((user_arg.id, since_arg, force))
            return {
                "id": 123,
                "status": "log_only",
                "provider": "postmark",
                "provider_message_id": None,
                "template_key": "alerts.signal_alert",
                "category": "alerts",
                "to_email": user_arg.email,
                "error": None,
            }

        monkeypatch.setattr("app.routers.accounts.send_signal_alert_digest", fake_send)
        result = admin_send_monitoring_digest_test(
            AdminDigestSendTestPayload(user_id=user.id, lookback_days=7, force=True),
            _request_for_user(admin),
            db,
        )

        assert result["template_key"] == "alerts.signal_alert"
        assert len(calls) == 1
        assert calls[0][0] == user.id
        assert calls[0][2] is True
    finally:
        db.close()


def test_monitoring_digest_job_skips_weekends_but_runs_on_weekday_market_holidays():
    db = _session()
    try:
        user = _user(db, "weekend-digest@example.com")
        watchlist = _watchlist(db, user)
        saturday = datetime(2026, 7, 18, 14, 0, tzinfo=timezone.utc)
        observed_july_fourth = datetime(2026, 7, 3, 20, 5, tzinfo=timezone.utc)
        holiday_start, _ = daily_digest_window(now=observed_july_fourth)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="smart_score_threshold",
            ts=holiday_start + timedelta(hours=1),
        )

        assert monitoring_email_send_day(now=saturday) is False
        assert monitoring_email_send_day(now=observed_july_fourth) is True
        assert run_digest_job(db, kind="monitoring", lookback_days=1, dry_run=True, now=saturday) == []
        holiday_results = run_digest_job(
            db,
            kind="monitoring",
            lookback_days=1,
            dry_run=True,
            now=observed_july_fourth,
        )
        assert len(holiday_results) == 1
        assert holiday_results[0]["status"] == "would_send"
    finally:
        db.close()


def test_daily_digest_window_covers_activity_since_the_previous_weekday_close():
    start, end = daily_digest_window(
        lookback_days=1,
        now=datetime(2026, 9, 8, 20, 5, tzinfo=timezone.utc),
    )

    assert start == datetime(2026, 9, 7, 20, 5, tzinfo=timezone.utc)
    assert end == datetime(2026, 9, 8, 20, 5, tzinfo=timezone.utc)


def test_signal_digest_labels_the_single_delivery_date():
    db = _session()
    try:
        user = _user(db, "single-date-digest@example.com")
        _watchlist(db, user)

        digest = build_signal_alert_digest(
            db,
            user,
            datetime(2026, 9, 8, 20, 5, tzinfo=timezone.utc),
            window_end=datetime(2026, 9, 9, 20, 5, tzinfo=timezone.utc),
        )

        assert digest.context["signal_intro"] == "Your monitoring activity for Sep 9, 2026."
        assert "Sep 8" not in digest.context["signal_intro"]
        assert "window" not in digest.context["signal_intro"]
    finally:
        db.close()


def test_daily_digest_window_carries_weekend_activity_into_monday_close():
    start, end = daily_digest_window(
        lookback_days=1,
        now=datetime(2026, 9, 7, 20, 5, tzinfo=timezone.utc),
    )

    assert start == datetime(2026, 9, 4, 20, 5, tzinfo=timezone.utc)
    assert end == datetime(2026, 9, 7, 20, 5, tzinfo=timezone.utc)


def test_signal_digest_uses_discovery_time_for_date_only_congress_alerts():
    db = _session()
    try:
        user = _user(db, "date-only-congress-alert@example.com")
        watchlist = _watchlist(db, user)
        window_start = datetime(2026, 9, 7, 20, 5, tzinfo=timezone.utc)
        window_end = datetime(2026, 9, 8, 20, 5, tzinfo=timezone.utc)
        event = _bare_event(
            db,
            symbol="NVDA",
            ts=datetime(2026, 9, 7, 0, 0, tzinfo=timezone.utc),
            member_name="Gilbert Cisneros",
            amount_max=15_000,
            payload={"filing_date": "2026-09-07", "amount_range_min": 1_001},
        )
        alert = _monitoring_alert(
            db,
            user,
            watchlist,
            alert_type="congress_trade",
            event_id=event.id,
            symbol="NVDA",
            ts=datetime(2026, 9, 7, 0, 0, tzinfo=timezone.utc),
            payload={
                "event": {
                    "event_type": "congress_trade",
                    "ticker": "NVDA",
                    "filing_date": "2026-09-07",
                    "member": {"name": "Gilbert Cisneros"},
                    "transaction_type": "purchase",
                    "amount_range_min": 1_001,
                    "amount_range_max": 15_000,
                }
            },
        )
        alert.created_at = datetime(2026, 9, 8, 6, 25, tzinfo=timezone.utc)
        db.commit()

        digest = build_signal_alert_digest(db, user, window_start, window_end=window_end)

        assert digest.context["_watchlist_origin"] == "daily_digest"
        assert digest.items_count == 1
        assert "Gilbert Cisneros" in digest.context["congress_trades_text"]
        assert "NVDA" in digest.context["congress_trades_text"]
        assert "Sep 7, 2026" in digest.context["congress_trades_text"]
    finally:
        db.close()


def test_scheduled_signal_digest_catches_up_after_a_missed_close_run():
    db = _session()
    try:
        user = _user(db, "missed-close-catchup@example.com")
        watchlist = _watchlist(db, user)
        last_delivery = datetime(2026, 9, 4, 14, 0, tzinfo=timezone.utc)
        db.add(
            EmailDelivery(
                user_id=user.id,
                to_email=user.email,
                from_email="alerts@example.test",
                template_key="alerts.signal_alert",
                category="alerts",
                subject="Earlier digest",
                provider="test",
                status="sent",
                idempotency_key="digest:alerts.signal_alert:user:1:window:earlier",
                created_at=last_delivery,
                sent_at=last_delivery,
            )
        )
        _confirmation_event(
            db,
            user,
            watchlist,
            ticker="TSM",
            event_type="price_volume_flip",
            ts=datetime(2026, 9, 7, 13, 3, tzinfo=timezone.utc),
        )
        db.commit()

        results = run_digest_job(
            db,
            kind="monitoring",
            lookback_days=1,
            dry_run=True,
            now=datetime(2026, 9, 8, 20, 5, tzinfo=timezone.utc),
        )

        assert len(results) == 1
        assert results[0]["status"] == "would_send"
        assert results[0]["item_count"] == 1
        assert results[0]["rendered_preview"]["sample_items"][0]["ticker"] == "TSM"
        assert results[0]["window_start"] == datetime(2026, 9, 7, 20, 5, tzinfo=timezone.utc)
    finally:
        db.close()


def test_signal_digest_prefers_watchlist_source_over_overlapping_saved_screen():
    db = _session()
    try:
        user = _user(db, "watchlist-source-priority@example.com")
        watchlist = _watchlist(db, user)
        now = datetime.now(timezone.utc)
        _monitoring_alert(
            db,
            user,
            watchlist,
            source_type="saved_screen",
            alert_type="price_volume_flip",
            symbol="NVDA",
            event_id=9001,
            ts=now,
            payload={"score": 99, "direction": "bullish"},
        )
        _confirmation_event(
            db,
            user,
            watchlist,
            ticker="NVDA",
            event_type="price_volume_flip",
            score_after=81,
            ts=now - timedelta(minutes=1),
        )

        digest = build_signal_alert_digest(db, user, now - timedelta(days=1))

        nvda = [item for item in digest.items if item["ticker"] == "NVDA"]
        assert len(nvda) == 1
        assert nvda[0]["source_type"] == "confirmation_monitoring"
        assert nvda[0]["source_stack"] == watchlist.name
        assert nvda[0]["href"].endswith(f"/watchlists/{watchlist.id}")
    finally:
        db.close()


def test_monitoring_digest_force_can_preview_on_non_trading_day():
    db = _session()
    try:
        user = _user(db, "force-weekend-digest@example.com")
        watchlist = _watchlist(db, user)
        _monitoring_alert(db, user, watchlist, source_type="watchlist", alert_type="smart_score_threshold")

        results = run_digest_job(
            db,
            kind="monitoring",
            lookback_days=1,
            dry_run=True,
            force=True,
            now=datetime(2026, 7, 18, 14, 0, tzinfo=timezone.utc),
        )

        assert len(results) == 1
        assert results[0]["status"] == "would_send"
    finally:
        db.close()


def test_intraday_market_hours_excludes_market_holidays():
    assert is_market_hours(datetime(2026, 7, 3, 17, 0, tzinfo=timezone.utc)) is False
    assert is_market_hours(datetime(2026, 7, 6, 17, 0, tzinfo=timezone.utc)) is True


def test_intraday_index_prefilter_preserves_exact_availability_and_limit():
    from app.services.monitoring_alerts import watchlist_candidate_events

    with _session() as db:
        watch = _watchlist(db, _user(db, "cutoff@example.com"))
        cutoff = datetime(2026, 12, 29, 16, tzinfo=timezone.utc)
        old, new = cutoff - timedelta(days=90), cutoff + timedelta(minutes=2)
        direct = {"source_availability": {"basis": "direct_publication"}}
        late = _bare_event(db, ts=new, payload=direct)
        late.event_date = old
        legacy = _bare_event(db, ts=old)
        legacy.event_date = cutoff
        excluded = _bare_event(db, ts=old, payload=direct)
        excluded.event_date = new + timedelta(minutes=1)
        other = _bare_event(db, ts=new + timedelta(minutes=2))
        other.event_date = old
        db.commit()
        options = dict(watchlist_id=watch.id, event_types=("congress_trade",),
                       since=cutoff, descending=True, use_effective_activity=False)
        assert watchlist_candidate_events(db, **options, strict_since=False, limit=2) == [late, legacy]
        assert watchlist_candidate_events(db, **options, strict_since=True) == [late]


def test_intraday_loads_only_recent_signal_owners_including_confirmation_only(monkeypatch):
    from app.services import email_intraday as service

    with _session() as db:
        inactive = _user(db, "quiet@example.com")
        active = _user(db, "recent@example.com")
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=5)
        _confirmation_event(db, inactive, _watchlist(db, inactive), ts=cutoff - timedelta(seconds=1))
        _confirmation_event(db, active, _watchlist(db, active), ts=cutoff)
        seen = []
        monkeypatch.setattr(service, "_user_can_view_institutional_activity",
                            lambda db, user: seen.append(user.id) or False)
        rows = service._signal_intraday_candidates(db, since=cutoff, limit=10)
        assert seen == [active.id] and [r.user.id for r in rows] == [active.id]
        seen.clear()
        assert service._signal_intraday_candidates(db, since=cutoff, limit=10, custom_price_only=True) == []
        assert seen == []
