"""No network or live credentials. Check persisted records, not just template names."""
import json
from datetime import datetime, timedelta, timezone

import pytest
from app.models import EmailDelivery, MonitoringAlert
from app.services.email_delivery import _safe_payload, delivery_origin
from app.services.email_digests import send_signal_alert_digest
from app.services.email_intraday import _signal_alert_candidate, _send_intraday_candidate
from test_email_digests import _session, _user, _watchlist, _monitoring_alert, _confirmation_event

NOW = datetime(2026, 12, 9, 17, tzinfo=timezone.utc)


@pytest.fixture
def account(monkeypatch):
    monkeypatch.setenv("EMAIL_PROVIDER", "postmark")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("POSTMARK_SERVER_TOKEN", "test-only")
    requests = []
    def fake_send(**kw):
        requests.append(kw)
        return "simulated"
    monkeypatch.setattr("app.services.email_delivery._send_with_provider", fake_send)
    with _session() as db:
        user = _user(db, "source@example.test")
        watch = _watchlist(db, user, alert_triggers=["price_volume", "government_contract"])
        yield db, user, watch, requests


def test_price_rule_sent_only_once_with_shared_template(account):
    db, user, watch, calls = account
    payload = {"rule_name": "5% Price Increase", "price_alert": True, "daily_price_rule": True,
               "conditions": [{"condition": "increase", "target": 5, "value": 10, "matched": True}],
               "price_observation": {"status":"ok", "session_date":"2026-12-09","reference_date":"2026-12-08",
                                     "reference_price":100, "current_price":110, "change_pct":10}}
    alert = MonitoringAlert(id=1, user_id=user.id, source_type="watchlist", source_id=str(watch.id),
                            alert_type="custom_alert", symbol="NVDA", event_created_at=NOW,
                            payload_json=json.dumps(payload))
    candidate = _signal_alert_candidate(user, alert, {"NVDA"})
    assert candidate.skip_reason is None
    for expected in ["sent", "skipped"]:
        result = _send_intraday_candidate(db, candidate, NOW-timedelta(hours=1), NOW, None)
        assert result["status"] == expected
    record = db.query(EmailDelivery).one()
    assert record.template_key == "alerts.signal_intraday"
    assert len(calls) == 1
    assert delivery_origin(record, json.loads(record.payload_json)) == "price_rule"
    assert "NVDA" not in record.payload_json and watch.name not in record.payload_json
    assert "_watchlist_origin" not in str(calls)


@pytest.mark.parametrize("include_watchlist", [True, False])
def test_daily_origin_uses_actual_selected_items(account, include_watchlist):
    db, user, watch, calls = account
    _monitoring_alert(db, user, watch, source_type="saved_screen", alert_type="smart_score_threshold",
                      symbol="XOM", ts=NOW-timedelta(hours=1))
    _monitoring_alert(db, user, watch, source_type="watchlist", alert_type="smart_score_threshold",
                      event_id=778, ts=NOW-timedelta(minutes=40))
    if include_watchlist:
        _confirmation_event(db, user, watch, ticker="MSFT", event_type="price_volume_flip",
                            score_after=57, ts=NOW-timedelta(minutes=5))
    result = send_signal_alert_digest(db, user, NOW-timedelta(days=1), window_end=NOW)
    assert result["status"] == "sent" and len(calls) == 1
    record = db.query(EmailDelivery).one()
    assert record.template_key == "alerts.signal_alert"
    assert delivery_origin(record, json.loads(record.payload_json)) == ("daily_digest" if include_watchlist else "other")
    assert "XOM" not in record.payload_json


def test_no_qualified_items_no_send(account):
    db, user, watch, calls = account
    result = send_signal_alert_digest(db, user, NOW-timedelta(days=1), window_end=NOW)
    assert result["status"] == "skipped" and not calls
    record = db.query(EmailDelivery).one()
    assert delivery_origin(record, json.loads(record.payload_json)) == "unknown"


def test_legacy_labels_do_not_guess_digest_membership():
    record = EmailDelivery(user_id=5, template_key="alerts.signal_alert")
    assert delivery_origin(record, {"context_keys":["watchlist_news_html"]}) == "unknown"
    record.template_key = "alerts.signal_intraday"
    record.idempotency_key = "intraday:alerts.signal_intraday:user:5:price-session:XYZ:2026-12-09:key"
    assert delivery_origin(record, {}) == "legacy_price_session"
    record.user_id = 6
    assert delivery_origin(record, {}) == "unknown"
    record.idempotency_key = "intraday:alerts.signal_intraday:user:6:watchlist:7:event:8"
    assert delivery_origin(record, {}) == "watchlist_activity"
    assert "watchlist_origin" not in _safe_payload({"_watchlist_origin": "private details"})


def test_admin_readback_distinguishes_status_and_origin():
    from app.routers.accounts import _email_delivery_payload
    record = EmailDelivery(category="alerts", status="failed", template_key="alerts.signal_alert",
                           payload_json='{"watchlist_origin":"daily_digest"}')
    result = _email_delivery_payload(record)
    assert result["status"] == "failed"
    assert result["payload"]["watchlist_origin"] == "daily_digest"
    record.payload_json = "broken"
    assert _email_delivery_payload(record)["payload"]["watchlist_origin"] == "unknown"
    record.category = "account"
    assert _email_delivery_payload(record)["payload"] == {}
