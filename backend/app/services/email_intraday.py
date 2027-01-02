from __future__ import annotations

import json
import hashlib
import logging
import os
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from app.auth import normalize_email
from app.entitlements import entitlements_for_user
from app.models import (
    ConfirmationMonitoringEvent,
    EmailDelivery,
    Event,
    MonitoringAlert,
    NotificationSubscription,
    Security,
    UserAccount,
    Watchlist,
    WatchlistItem,
)
from app.services.email_delivery import send_email
from app.services.custom_alert_rules import DEFAULT_INTRADAY_PRICE_MOVE_ALERT_NAMES
from app.services.price_alert_reference import valid_daily_price_evidence
from app.services.email_digests import (
    DEFAULT_DIGEST_TIMEZONE,
    DUPLICATE_BLOCKING_STATUSES,
    _alert_skip_reason,
    _amount,
    _delivery_result,
    _event_actor,
    _format_date,
    _format_datetime,
    _frontend_base_url,
    _loads_dict,
    _score_display,
)
from app.services.institutional_activity import INSTITUTIONAL_EVENT_TYPES
from app.services.monitoring_alerts import watchlist_candidate_events
from app.services.notifications import normalize_alert_triggers
from app.services.price_lookup import is_market_trading_day
from app.services.watchlist_content_events import sync_watchlist_content_events
from app.services.watchlist_delivery import category_for_trigger, is_delivery_enabled

logger = logging.getLogger(__name__)

INTRADAY_MONITORING_TEMPLATE = "alerts.signal_intraday"
INTRADAY_WATCHLIST_TEMPLATE = INTRADAY_MONITORING_TEMPLATE
INTRADAY_SIGNAL_TEMPLATE = INTRADAY_MONITORING_TEMPLATE
GOVERNMENT_CONTRACT_EVENT_TYPES = (
    "government_contract",
    "government_contract_new",
    "government_contract_award",
    "contract_award",
    "government_exposure",
)
PRICE_VOLUME_EVENT_TYPES = (
    "price_volume_change",
    "price_volume_signal",
    "unusual_price_volume",
    "volume_surge",
    "technical_breakout",
    "technical_breakdown",
    "price_volume_flip",
)
FUNDAMENTAL_EVENT_TYPES = (
    "fundamental_change",
    "fundamentals_change",
    "fundamentals_flip",
)
MONITOR_STATE_EVENT_TYPES = (
    "entered_bullish_monitor",
    "entered_bearish_monitor",
    "exited_bullish_monitor",
    "exited_bearish_monitor",
)
INTRADAY_EVENT_TYPES = (
    "congress_trade",
    "congress_trade_new",
    "insider_trade",
    "insider_trade_new",
    "institutional_buy",
    *INSTITUTIONAL_EVENT_TYPES,
    "institutional_activity_change",
    *GOVERNMENT_CONTRACT_EVENT_TYPES,
    *PRICE_VOLUME_EVENT_TYPES,
    *FUNDAMENTAL_EVENT_TYPES,
    "signal",
    "news_article",
    "press_release",
)
INSTITUTIONAL_ALERT_TYPES = (
    *INSTITUTIONAL_EVENT_TYPES,
    "institutional_buy",
    "institutional_activity",
    "institutional_activity_change",
)
SIGNAL_ALERT_TYPES = (
    "signal",
    "score_change",
    "new_multi_source_confirmation",
    "confirmation_upgraded",
    "direction_flipped",
    *MONITOR_STATE_EVENT_TYPES,
    "price_volume_flip",
    "fundamentals_flip",
    "smart_score_threshold",
    "cross_source_confirmation",
)
SEND_LIKE_STATUSES = {"sent", "log_only", "queued"}
SAVED_SCREEN_ENTRY_TRIGGER = "saved_screen_entry"


@dataclass(frozen=True)
class IntradayAlertCandidate:
    source: str
    user: UserAccount
    template_key: str
    event_key: str
    ticker: str
    event_type: str
    score: int | None
    amount: int | float | None
    trigger: str | None
    skip_reason: str | None
    context: dict[str, Any]
    watchlist_id: int | None = None


def intraday_alerts_enabled() -> bool:
    return os.getenv("EMAIL_ALERT_INTRADAY_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}


def intraday_schedule_dry_run_default() -> bool:
    return os.getenv("EMAIL_ALERT_SCHEDULE_DRY_RUN", "true").strip().lower() not in {"0", "false", "no", "off"}


def email_alert_min_score() -> int:
    return _env_int("EMAIL_ALERT_MIN_SCORE", 80, minimum=0, maximum=100)


def email_alert_min_flow_usd() -> int:
    return _env_int("EMAIL_ALERT_MIN_FLOW_USD", 250_000, minimum=0)


def email_alert_sweep_lookback_minutes() -> int:
    return _env_int("EMAIL_ALERT_SWEEP_LOOKBACK_MINUTES", 60, minimum=1, maximum=1440)


def _research_sweep(db, candidates, start, current, outside, disabled, preview):
    from collections import defaultdict
    from app.services.email_delivery import ResearchClaimConflict
    from app.models import WatchlistResearchLink as Link
    from app.services import watchlist_research as research

    results, batches, seen = [], defaultdict(list), set()
    keys = [_intraday_key(c) for c in candidates if research.is_stock(c)]
    claimed, prior = set(), set()
    for offset in range(0, len(keys), 400):
        part = keys[offset:offset+400]
        claimed.update(db.scalars(select(Link.member_hash).where(Link.member_hash.in_([research.digest(k) for k in part]))))
        prior.update(db.scalars(select(EmailDelivery.idempotency_key).where(EmailDelivery.idempotency_key.in_(part))))
    for c in candidates:
        reason = c.skip_reason or _alert_skip_reason(c.user, "intraday_alerts")
        if not reason and outside:
            reason = "outside_market_hours"
        if not reason and disabled and not preview:
            reason = "intraday_disabled"
        key = _intraday_key(c)
        stock = research.is_stock(c)
        if not reason and stock and (key in seen or key in prior or research.digest(key) in claimed):
            reason = "duplicate_alert_already_sent"
        if reason or not stock:
            action = _preview_intraday_candidate if preview else _send_intraday_candidate
            results.append(action(c,start,current,reason) if preview else action(db,c,start,current,reason))
            continue
        seen.add(key)
        # Never wait for a future sweep. Only built-in moves for this recipient and session may share mail.
        group = (c.user.id, c.template_key, key)
        if c.context.get("_builtin_move") and _intraday_origin(c) == "price_rule":
            group = (c.user.id, c.template_key, c.context["price_session_identity"].split(":")[1])
        batches[group].append((c,key))
    for batch in batches.values():
        for offset in range(0,len(batch),research.MAX_ITEMS):
            items = batch[offset:offset+research.MAX_ITEMS]
            first,key = items[0]
            if preview:
                result = _preview_intraday_candidate(first,start,current,None)
            else:
                context = research.research_context(items,_frontend_base_url())
                context["_watchlist_origin"] = _intraday_origin(first)
                try:
                    sent = send_email(db, to_email=first.user.email, template_key=first.template_key,
                                      context=context,user_id=first.user.id,category="alerts",idempotency_key=key)
                except ResearchClaimConflict:
                    db.rollback()
                    # Only a verified pre-provider collision can be split. Each pass
                    # removes at least one claimed item, bounding work to MAX_ITEMS.
                    keys = [k for _,k in items]
                    taken = set(db.scalars(select(Link.member_hash).where(
                        Link.member_hash.in_([research.digest(k) for k in keys]))))
                    prior_keys = set(db.scalars(select(EmailDelivery.idempotency_key).where(
                        EmailDelivery.idempotency_key.in_(keys))))
                    remaining = []
                    for member, member_key in items:
                        if member_key in prior_keys or research.digest(member_key) in taken:
                            results.append(_with_intraday_meta(
                                _skip_result(member,"duplicate_alert_already_sent"),
                                member,start,current,member_key))
                        else:
                            remaining.append(member)
                    if len(remaining) == len(items):
                        raise
                    if remaining:
                        results.extend(_research_sweep(db,remaining,start,current,outside,disabled,preview))
                    continue
                result = _with_intraday_meta(sent, first, start, current, key)
            result.update(item_count=len(items),items_count=len(items))
            result["rendered_preview"].update(items_count=len(items),sample_items=[
                dict(ticker=c.ticker,event_type=c.event_type,trigger=c.trigger,score=c.score,amount=c.amount)
                for c,_ in items])
            results.append(result)
    return results


def run_intraday_alert_sweep(
    db: Session,
    *,
    lookback_minutes: int | None = None,
    limit: int = 100,
    dry_run: bool | None = None,
    now: datetime | None = None,
    market_hours_only: bool = True,
    custom_price_only: bool = False,
) -> list[dict[str, Any]]:
    current = _coerce_aware(now or datetime.now(timezone.utc))
    window_start = current - timedelta(minutes=lookback_minutes or email_alert_sweep_lookback_minutes())
    requested_limit = max(1, min(int(limit or 100), 500))
    should_dry_run = intraday_schedule_dry_run_default() if dry_run is None else bool(dry_run)
    outside_market_hours = market_hours_only and not is_market_hours(current)
    enabled = intraday_alerts_enabled()
    candidates = (_signal_intraday_candidates(db, since=window_start, limit=requested_limit, custom_price_only=True)
                  if custom_price_only else _collect_intraday_candidates(db, since=window_start, limit=requested_limit))
    from app.services.watchlist_research import enabled as research_enabled
    if research_enabled():
        return _research_sweep(db,candidates,window_start,current,outside_market_hours,not enabled,should_dry_run)
    # Disabling research must still honor every member of a previously queued group.
    from app.models import WatchlistResearchLink as Link
    from app.services.watchlist_research import digest
    hashes = [digest(_intraday_key(c)) for c in candidates if c.watchlist_id is not None]
    claimed = set()
    for offset in range(0, len(hashes), 400):
        claimed.update(db.scalars(select(Link.member_hash).where(Link.member_hash.in_(hashes[offset:offset+400]))))
    results: list[dict[str, Any]] = []
    for candidate in candidates:
        skip_reason = candidate.skip_reason or _alert_skip_reason(candidate.user, "intraday_alerts")
        if claimed and digest(_intraday_key(candidate)) in claimed:
            skip_reason = "duplicate_alert_already_sent"
        if skip_reason is None and outside_market_hours:
            skip_reason = "outside_market_hours"
        if skip_reason is None and not enabled and not should_dry_run:
            skip_reason = "intraday_disabled"
        results.append(
            _preview_intraday_candidate(candidate, window_start, current, skip_reason)
            if should_dry_run
            else _send_intraday_candidate(db, candidate, window_start, current, skip_reason)
        )
    return results


def summarize_intraday_alert_results(results: list[dict[str, Any]]) -> dict[str, Any]:
    skip_reasons: dict[str, int] = {}
    for item in results:
        reason = item.get("skip_reason") or item.get("error")
        if item.get("status") == "skipped" and reason:
            skip_reasons[str(reason)] = skip_reasons.get(str(reason), 0) + 1
    sent_count = sum(1 for item in results if item.get("status") in SEND_LIKE_STATUSES)
    return {
        "candidate_count": sum(r.get("item_count", 1) for r in results),
        "sent_count": sent_count,
        "skipped_count": sum(1 for item in results if item.get("status") == "skipped"),
        "would_send_count": sum(1 for item in results if item.get("status") == "would_send"),
        "failed_count": sum(1 for item in results if item.get("status") == "failed"),
        "skip_reasons": skip_reasons,
    }


def is_market_hours(value: datetime | None = None, *, timezone_name: str = DEFAULT_DIGEST_TIMEZONE) -> bool:
    current = _coerce_aware(value or datetime.now(timezone.utc)).astimezone(ZoneInfo(timezone_name))
    if not is_market_trading_day(current.date()):
        return False
    local_time = current.time()
    return time(6, 30) <= local_time <= time(13, 0)


def _collect_intraday_candidates(db: Session, *, since: datetime, limit: int) -> list[IntradayAlertCandidate]:
    candidates = [
        *_watchlist_intraday_candidates(db, since=since, limit=limit),
        *_signal_intraday_candidates(db, since=since, limit=limit),
    ]
    return sorted(candidates, key=lambda item: str(item.context.get("sort_timestamp") or ""), reverse=True)


def _watchlist_intraday_candidates(db: Session, *, since: datetime, limit: int) -> list[IntradayAlertCandidate]:
    subscriptions = (
        db.execute(
            select(NotificationSubscription)
            .where(NotificationSubscription.source_type == "watchlist")
            .where(NotificationSubscription.active == True)  # noqa: E712
            .where(NotificationSubscription.frequency == "daily")
            .order_by(NotificationSubscription.id.asc())
        )
        .scalars()
        .all()
    )
    candidates: list[IntradayAlertCandidate] = []
    for subscription in subscriptions:
        if not _subscription_intraday_alerts_enabled(subscription):
            continue
        user = db.execute(select(UserAccount).where(func.lower(UserAccount.email) == normalize_email(subscription.email))).scalar_one_or_none()
        watchlist_id = _int_value(subscription.source_id)
        watchlist = db.get(Watchlist, watchlist_id) if watchlist_id is not None else None
        if not user or not watchlist:
            continue
        sync_watchlist_content_events(db, watchlist.id)
        event_types = _intraday_event_types_for_user(db, user)
        rows = watchlist_candidate_events(
            db,
            watchlist_id=watchlist.id,
            event_types=event_types,
            since=since,
            strict_since=False,
            descending=True,
            limit=limit,
            use_effective_activity=False,
        )
        for event in rows:
            candidates.append(_with_subscription_trigger_skip(_watchlist_candidate(db, user, watchlist, event), subscription))
    return candidates


def _signal_intraday_candidates(db: Session, *, since: datetime, limit: int, custom_price_only: bool = False) -> list[IntradayAlertCandidate]:
    # Only load entitlements and subscriptions for accounts with recent
    # candidates. Keep both per-user limits and the delivery checks below.
    owners = select(MonitoringAlert.user_id).where(
        MonitoringAlert.dismissed_at.is_(None),
        MonitoringAlert.event_created_at >= since,
    )
    if custom_price_only:
        owners = owners.where(MonitoringAlert.alert_type == "custom_alert")
    else:
        owners = owners.union_all(
            select(ConfirmationMonitoringEvent.user_id).where(ConfirmationMonitoringEvent.created_at >= since)
        )
    users = (
        db.execute(
            select(UserAccount)
            .where(UserAccount.is_suspended == False)  # noqa: E712
            .where(UserAccount.id.in_(owners))
            .order_by(UserAccount.id.asc())
        )
        .scalars()
        .all()
    )
    candidates: list[IntradayAlertCandidate] = []
    for user in users:
        can_view_institutional = _user_can_view_institutional_activity(db, user)
        alert_rows = (
            db.execute(
                select(MonitoringAlert)
                .where(MonitoringAlert.user_id == user.id)
                .where(MonitoringAlert.dismissed_at.is_(None))
                .where(MonitoringAlert.alert_type == "custom_alert" if custom_price_only else True)
                .where(MonitoringAlert.event_created_at >= since)
                .where(
                    or_(
                        MonitoringAlert.source_type == "saved_screen",
                        (MonitoringAlert.source_type != "watchlist") & MonitoringAlert.alert_type.in_(SIGNAL_ALERT_TYPES),
                        MonitoringAlert.alert_type == "custom_alert",
                    )
                )
                .order_by(MonitoringAlert.event_created_at.desc(), MonitoringAlert.id.desc())
                .limit(limit)
            )
            .scalars()
            .all()
        )
        watchlist_symbols = set(_user_watchlist_symbols(db, user.id))
        subscriptions = _active_subscriptions_for_user(db, user)
        subscription_by_source = {(row.source_type, row.source_id): row for row in subscriptions}
        watchlist_subscription_by_id = {row.source_id: row for row in subscriptions if row.source_type == "watchlist"}
        saved_screen_subscription_by_id = _saved_screen_subscriptions_by_id(db, user)
        for alert in alert_rows:
            if _is_institutional_alert_type(alert.alert_type) and not can_view_institutional:
                continue
            if alert.alert_type == "custom_alert":
                payload = _loads_dict(alert.payload_json)
                if custom_price_only and not _is_custom_price_alert(payload):
                    continue
                is_default_price_move_alert = payload.get("rule_name") in DEFAULT_INTRADAY_PRICE_MOVE_ALERT_NAMES
                if not entitlements_for_user(db, user).has_feature("custom_alert_rules") and not is_default_price_move_alert:
                    continue
                if payload.get("delivery") not in {"immediate", "both"}:
                    continue
                subscription = subscription_by_source.get((alert.source_type, alert.source_id))
                if subscription is None or not _subscription_intraday_alerts_enabled(subscription):
                    continue
                candidates.append(_signal_alert_candidate(user, alert, watchlist_symbols))
                continue
            candidate = _signal_alert_candidate(user, alert, watchlist_symbols)
            subscription = subscription_by_source.get((alert.source_type, alert.source_id))
            if alert.source_type == "saved_screen":
                subscription = saved_screen_subscription_by_id.get(_saved_screen_id(alert.source_id))
            candidates.append(_with_optional_subscription_trigger_skip(candidate, subscription))
        if custom_price_only:
            continue
        confirmation_rows = (
            db.execute(
                select(ConfirmationMonitoringEvent)
                .where(ConfirmationMonitoringEvent.user_id == user.id)
                .where(ConfirmationMonitoringEvent.created_at >= since)
                .order_by(ConfirmationMonitoringEvent.created_at.desc(), ConfirmationMonitoringEvent.id.desc())
                .limit(limit)
            )
            .scalars()
            .all()
        )
        for event in confirmation_rows:
            if _is_institutional_alert_type(event.event_type) and not can_view_institutional:
                continue
            candidate = _confirmation_candidate(user, event, watchlist_symbols)
            subscription = watchlist_subscription_by_id.get(str(event.watchlist_id)) if event.watchlist_id is not None else None
            candidates.append(_with_optional_subscription_trigger_skip(candidate, subscription))
    return candidates


def _user_can_view_institutional_activity(db: Session, user: UserAccount) -> bool:
    return entitlements_for_user(db, user).has_feature("institutional_feed")


def _intraday_event_types_for_user(db: Session, user: UserAccount) -> tuple[str, ...]:
    if _user_can_view_institutional_activity(db, user):
        return INTRADAY_EVENT_TYPES
    return tuple(event_type for event_type in INTRADAY_EVENT_TYPES if event_type not in INSTITUTIONAL_ALERT_TYPES)


def _is_institutional_alert_type(value: str | None) -> bool:
    return (value or "").strip().lower() in INSTITUTIONAL_ALERT_TYPES


def _watchlist_candidate(db: Session, user: UserAccount, watchlist: Watchlist, event: Event) -> IntradayAlertCandidate:
    payload = _loads_dict(event.payload_json)
    from app.services.event_availability import verified_sec_release_date
    sec_filed = verified_sec_release_date(event.event_type, payload)
    score = _event_score(event, payload)
    amount = event.amount_max if event.amount_max is not None else event.amount_min
    trigger = _watchlist_trigger(event, payload, score, amount)
    ticker = (event.symbol or "UNKNOWN").upper()
    matched_target, matched_target_type = _watchlist_matched_target(db, watchlist.id, event, ticker)
    actor = _event_actor(event, payload)
    is_content = event.event_type in {"news_article", "press_release"}
    content_label = "News" if event.event_type == "news_article" else "Press release"
    headline = str(payload.get("title") or "").strip()
    is_member_alert = matched_target_type == "member"
    alert_title = f"{ticker} — {content_label}" if is_content else f"Watchlist activity: {matched_target}"
    if is_content and headline:
        alert_intro = headline
    elif is_member_alert and event.event_type.startswith("congress_trade"):
        alert_intro = f"Walnut found new congressional activity for {matched_target} involving {ticker} on {watchlist.name}."
    else:
        alert_intro = f"Walnut found monitoring activity for {matched_target} on {watchlist.name}."
    context = {
        "first_name": _first_name(user),
        "ticker": ticker,
        "watchlist_name": watchlist.name,
        "alert_title": alert_title,
        "alert_intro": alert_intro,
        "event_type": content_label if is_content else event.event_type.replace("_", " "),
        "actor": actor,
        "amount": _amount(event.amount_min, event.amount_max),
        "signal_score": _score_display(score),
        "metric_label": "Signal score",
        "metric_value": _score_display(score),
        "direction": _direction_from_payload(payload),
        "trigger": _trigger_label(trigger),
        "monitored_through": watchlist.name,
        "monitoring_source_type": "Watchlist",
        "alert_type": _trigger_label(trigger),
        "why_notable": _watchlist_reason(event, trigger),
        "source_stack": _source_stack(payload, event.source),
        "event_date": f'Filed {sec_filed.isoformat()}' if sec_filed else _format_date(event.event_date or event.ts),
        "alert_url": str(payload.get("url") or f"{_frontend_base_url()}/watchlists/{watchlist.id}"),
        "sort_timestamp": _coerce_aware(event.event_date or event.ts).isoformat(),
    }
    return IntradayAlertCandidate(
        source="watchlist_activity",
        user=user,
        template_key=INTRADAY_WATCHLIST_TEMPLATE,
        event_key=f"event:{event.id}",
        ticker=ticker,
        event_type=event.event_type,
        score=score,
        amount=amount,
        trigger=trigger,
        skip_reason=None if trigger else "low_priority",
        context=context,
        watchlist_id=watchlist.id,
    )


def _watchlist_matched_target(db: Session, watchlist_id: int, event: Event, ticker: str) -> tuple[str, str]:
    """Return the user-facing target that caused this event to be selected.

    A Congress member watch can surface a trade in any ticker.  Showing that
    ticker as the watchlist activity title implies the ticker was watched, so
    member labels take precedence for Congress events.
    """
    rows = db.execute(
        select(WatchlistItem.target_type, WatchlistItem.target_value, WatchlistItem.target_label, Security.symbol)
        .outerjoin(Security, Security.id == WatchlistItem.security_id)
        .where(WatchlistItem.watchlist_id == watchlist_id)
        .order_by(WatchlistItem.id.asc())
    ).all()
    event_member_id = (event.member_bioguide_id or "").strip().upper()
    event_member_name = _member_name_key(event.member_name)
    for target_type, target_value, target_label, _symbol in rows:
        if (target_type or "").strip().lower() != "member":
            continue
        label = (target_label or target_value or "Congress member").strip()
        if not label:
            continue
        if event_member_id and event_member_id == (target_value or "").strip().upper():
            return label, "member"
        if event.event_type.startswith("congress_trade") and event_member_name and event_member_name == _member_name_key(label):
            return label, "member"
    return ticker, "ticker"


def _signal_alert_candidate(user: UserAccount, alert: MonitoringAlert, watchlist_symbols: set[str]) -> IntradayAlertCandidate:
    payload = _loads_dict(alert.payload_json)
    saved_screen_event = payload.get("saved_screen_event") if isinstance(payload.get("saved_screen_event"), dict) else {}
    after = saved_screen_event.get("after") if isinstance(saved_screen_event.get("after"), dict) else {}
    score = _numeric_score(payload.get("score") or after.get("confirmation_score") or after.get("smart_score"))
    ticker = (alert.symbol or saved_screen_event.get("ticker") or "UNKNOWN").upper()
    is_custom_alert = alert.alert_type == "custom_alert"
    is_custom_price_alert = is_custom_alert and _is_custom_price_alert(payload)
    try:
        trigger_price = float(payload.get("trigger_price")) if is_custom_price_alert and payload.get("trigger_price") is not None else None
    except (TypeError, ValueError):
        trigger_price = None
    trigger = "custom_alert" if is_custom_alert else _signal_trigger(alert.alert_type, payload, score, ticker in watchlist_symbols, source_type=alert.source_type)
    rule_name = str(payload.get("rule_name") or "Custom alert").strip()
    watchlist_url = f"{_frontend_base_url()}/watchlists/{alert.source_id}" if alert.source_id else f"{_frontend_base_url()}/monitoring"
    context = {
        "first_name": _first_name(user),
        "ticker": ticker,
        "alert_title": f"Custom alert triggered: {rule_name}" if is_custom_alert else f"High-conviction signal: {ticker}",
        "alert_intro": (alert.body or f"{ticker} matched the conditions for {rule_name}.") if is_custom_alert else f"A saved Walnut signal matched high-conviction intraday criteria for {ticker}.",
        "event_type": alert.alert_type.replace("_", " "),
        "signal_score": _score_display(score),
        "metric_label": "Price" if trigger_price is not None else "Signal score",
        "metric_value": _price_display(trigger_price) if trigger_price is not None else _score_display(score),
        "direction": str(payload.get("direction") or after.get("direction") or "mixed"),
        "trigger": _trigger_label(trigger),
        "monitored_through": rule_name if is_custom_alert else alert.source_name or alert.source_type.replace("_", " ").title(),
        "monitoring_source_type": "Custom Alert Rule" if is_custom_alert else "Saved screen" if alert.source_type == "saved_screen" else alert.source_type.replace("_", " ").title(),
        "alert_type": _trigger_label(trigger),
        "why_notable": alert.body or alert.title or alert.alert_type.replace("_", " "),
        "source_stack": rule_name if is_custom_alert else alert.source_name or alert.source_type.replace("_", " "),
        "event_date": _format_datetime(alert.event_created_at),
        "alert_url": watchlist_url if is_custom_alert else f"{_frontend_base_url()}/ticker/{ticker}" if ticker != "UNKNOWN" else f"{_frontend_base_url()}/signals",
        "sort_timestamp": _coerce_aware(alert.event_created_at).isoformat(),
    }
    if alert.source_type != "watchlist":
        context["_watchlist_origin"] = "other"
    if is_custom_price_alert and payload.get("builtin_move") is True and payload.get("delivery") == "immediate":
        context["_builtin_move"] = True
    price_reference_skip = None
    if is_custom_price_alert and (payload.get("daily_price_rule") or rule_name in DEFAULT_INTRADAY_PRICE_MOVE_ALERT_NAMES):
        # Price values/alert row IDs change across repeated observations. The
        # user's ticker, condition and market date identify the actual alert.
        conditions = [(item.get("condition"), item.get("target")) for item in payload.get("conditions", [])]
        identity = hashlib.sha256(json.dumps(conditions, sort_keys=True).encode()).hexdigest()[:24]
        session_date = _coerce_aware(alert.event_created_at).astimezone(ZoneInfo("America/New_York")).date()
        context["price_session_identity"] = f"{ticker}:{session_date}:{identity}"
        evidence = payload.get("price_observation")
        if not valid_daily_price_evidence(evidence, _coerce_aware(alert.event_created_at)):
            price_reference_skip = "unverified_daily_price_reference"
        else:
            explanation = (f"Observed move: {evidence['change_pct']:+.2f}% from the "
                           f"{evidence['reference_date']} close of ${evidence['reference_price']:.4f} "
                           f"to ${evidence['current_price']:.4f}.")
            context["alert_intro"] += " " + explanation
            context["why_notable"] += " " + explanation
    from app.services.price_alert_reference import price_observation_timing
    timing = price_observation_timing(payload.get("price_observation")) if is_custom_alert else ""
    if timing:
        context["alert_intro"] += " " + timing
        context["why_notable"] += " " + timing
    return IntradayAlertCandidate(
        source="custom_alert" if is_custom_alert else "signal",
        user=user,
        template_key=INTRADAY_SIGNAL_TEMPLATE,
        event_key=f"monitoring-alert:{alert.id}",
        ticker=ticker,
        event_type=alert.alert_type,
        score=score,
        amount=None,
        trigger=trigger,
        skip_reason=price_reference_skip or (None if trigger else "low_conviction"),
        watchlist_id=int(alert.source_id) if is_custom_alert and str(alert.source_id or "").isdigit() else None,
        context=context,
    )


def _is_custom_price_alert(payload: dict[str, Any]) -> bool:
    """Identify price-rule payloads, including alerts queued before this field existed."""
    if payload.get("price_alert") is True:
        return True
    conditions = payload.get("conditions")
    return isinstance(conditions, list) and any(
        isinstance(condition, dict)
        and bool(condition.get("matched"))
        and str(condition.get("condition") or "").strip().lower().startswith("price")
        for condition in conditions
    )


def _price_display(value: int | float | None) -> str:
    if value is None:
        return "--"
    return f"${float(value):,.2f}"


def _confirmation_candidate(user: UserAccount, event: ConfirmationMonitoringEvent, watchlist_symbols: set[str]) -> IntradayAlertCandidate:
    ticker = (event.ticker or "UNKNOWN").upper()
    score = _numeric_score(event.score_after)
    trigger = _confirmation_trigger(event, ticker in watchlist_symbols)
    context = {
        "first_name": _first_name(user),
        "ticker": ticker,
        "alert_title": f"Major monitoring change: {ticker}",
        "alert_intro": f"Walnut monitoring detected a major confirmation change for {ticker}.",
        "event_type": event.event_type.replace("_", " "),
        "signal_score": _score_display(score),
        "metric_label": "Signal score",
        "metric_value": _score_display(score),
        "direction": event.direction_after or "mixed",
        "trigger": _trigger_label(trigger),
        "why_notable": event.title or event.event_type.replace("_", " "),
        "source_stack": "Confirmation monitoring",
        "event_date": _format_datetime(event.created_at),
        "alert_url": f"{_frontend_base_url()}/ticker/{ticker}" if ticker != "UNKNOWN" else f"{_frontend_base_url()}/signals",
        "sort_timestamp": _coerce_aware(event.created_at).isoformat(),
    }
    return IntradayAlertCandidate(
        source="signal",
        user=user,
        template_key=INTRADAY_SIGNAL_TEMPLATE,
        event_key=f"confirmation-event:{event.id}",
        ticker=ticker,
        event_type=event.event_type,
        score=score,
        amount=None,
        trigger=trigger,
        skip_reason=None if trigger else "monitoring_digest_only",
        context=context,
        watchlist_id=event.watchlist_id,
    )


def _send_intraday_candidate(
    db: Session,
    candidate: IntradayAlertCandidate,
    window_start: datetime,
    window_end: datetime,
    skip_reason: str | None,
) -> dict[str, Any]:
    idempotency_key = _intraday_key(candidate)
    duplicate = _duplicate_intraday_result(db, idempotency_key)
    if duplicate:
        return _with_intraday_meta(duplicate, candidate, window_start, window_end, idempotency_key)
    if skip_reason:
        return _with_intraday_meta(_skip_result(candidate, skip_reason), candidate, window_start, window_end, idempotency_key)
    result = send_email(
        db,
        to_email=candidate.user.email,
        template_key=candidate.template_key,
        context={**candidate.context, "_watchlist_origin": _intraday_origin(candidate)},
        user_id=candidate.user.id,
        category="alerts",
        idempotency_key=idempotency_key,
    )
    return _with_intraday_meta(result, candidate, window_start, window_end, idempotency_key)


def _preview_intraday_candidate(
    candidate: IntradayAlertCandidate,
    window_start: datetime,
    window_end: datetime,
    skip_reason: str | None,
) -> dict[str, Any]:
    idempotency_key = _intraday_key(candidate)
    status = "skipped" if skip_reason else "would_send"
    result = {
        "id": None,
        "status": status,
        "provider": os.getenv("EMAIL_PROVIDER", "resend").strip().lower() or "resend",
        "provider_message_id": None,
        "template_key": candidate.template_key,
        "category": "alerts",
        "to_email": normalize_email(candidate.user.email),
        "idempotency_key": idempotency_key,
        "error": skip_reason,
    }
    return _with_intraday_meta(result, candidate, window_start, window_end, idempotency_key)


def _with_intraday_meta(
    result: dict[str, Any],
    candidate: IntradayAlertCandidate,
    window_start: datetime,
    window_end: datetime,
    idempotency_key: str,
) -> dict[str, Any]:
    payload = {
        **result,
        "source": candidate.source,
        "source_type": "watchlist" if candidate.watchlist_id is not None else candidate.source,
        "source_id": str(candidate.watchlist_id) if candidate.watchlist_id is not None else None,
        "user_id": candidate.user.id,
        "ticker": candidate.ticker,
        "event_type": candidate.event_type,
        "event_key": candidate.event_key,
        "trigger": candidate.trigger,
        "skip_reason": result.get("error") if result.get("status") == "skipped" else None,
        "item_count": 1,
        "items_count": 1,
        "window_start": window_start,
        "window_end": window_end,
        "idempotency_key": idempotency_key,
        "rendered_preview": {
            "summary": candidate.context.get("why_notable"),
            "items_count": 1,
            "sample_items": [
                {
                    "ticker": candidate.ticker,
                    "event_type": candidate.event_type,
                    "trigger": candidate.trigger,
                    "score": candidate.score,
                    "amount": candidate.amount,
                }
            ],
        },
    }
    logger.info(
        "monitoring_email_intraday_decision event_key=%s user_id=%s source_type=%s source_id=%s ticker=%s event_type=%s trigger=%s eligible=%s excluded_reason=%s send_attempted=%s status=%s provider=%s provider_message_id=%s sent_at=%s",
        candidate.event_key,
        candidate.user.id,
        payload["source_type"],
        payload["source_id"],
        candidate.ticker,
        candidate.event_type,
        candidate.trigger,
        payload.get("skip_reason") is None and payload.get("status") in {"would_send", "sent", "log_only", "queued"},
        payload.get("skip_reason"),
        payload.get("status") in {"sent", "log_only", "queued"},
        payload.get("status"),
        payload.get("provider"),
        payload.get("provider_message_id"),
        payload.get("sent_at") or payload.get("delivered_at"),
    )
    return payload


def _duplicate_intraday_result(db: Session, idempotency_key: str) -> dict[str, Any] | None:
    existing = db.execute(select(EmailDelivery).where(EmailDelivery.idempotency_key == idempotency_key)).scalar_one_or_none()
    if existing is None or existing.status not in DUPLICATE_BLOCKING_STATUSES:
        return None
    return _delivery_result(existing) | {"status": "skipped", "error": "duplicate_alert_already_sent"}


def _skip_result(candidate: IntradayAlertCandidate, reason: str) -> dict[str, Any]:
    return {
        "id": None,
        "status": "skipped",
        "provider": os.getenv("EMAIL_PROVIDER", "resend").strip().lower() or "resend",
        "provider_message_id": None,
        "template_key": candidate.template_key,
        "category": "alerts",
        "to_email": normalize_email(candidate.user.email),
        "error": reason,
    }


def _intraday_origin(candidate: IntradayAlertCandidate) -> str:
    if candidate.watchlist_id is None or candidate.context.get("_watchlist_origin") == "other":
        return "other"
    if candidate.context.get("price_session_identity"):
        return "price_rule"
    return "watchlist_activity"


def _intraday_key(candidate: IntradayAlertCandidate) -> str:
    if candidate.context.get("price_session_identity"):
        return f"intraday:{candidate.template_key}:user:{candidate.user.id}:price-session:{candidate.context['price_session_identity']}"
    watchlist_part = f":watchlist:{candidate.watchlist_id}" if candidate.watchlist_id is not None else ""
    return f"intraday:{candidate.template_key}:user:{candidate.user.id}{watchlist_part}:{candidate.event_key}"


def _watchlist_trigger(event: Event, payload: dict[str, Any], score: int | None, amount: int | float | None) -> str | None:
    event_type = (event.event_type or "").strip().lower()
    if event_type in {"news", "news_article", "market_news"}:
        return "news"
    if event_type in {"press_release", "press_releases", "issuer_press_release"}:
        return "press_releases"
    if event_type in GOVERNMENT_CONTRACT_EVENT_TYPES:
        if amount is None:
            return "government_contract"
        if float(amount) >= email_alert_min_flow_usd():
            return "large_trade_threshold"
        return None
    if event_type in INSTITUTIONAL_ALERT_TYPES or event_type == "institutional_activity_change":
        return "institutional_activity"
    if event_type in PRICE_VOLUME_EVENT_TYPES:
        return "price_volume"
    if event_type in FUNDAMENTAL_EVENT_TYPES:
        return "fundamentals"
    if event_type.startswith("congress_trade"):
        return "congress_activity"
    if event_type.startswith("insider_trade"):
        return "insider_activity"
    if score is not None and score >= email_alert_min_score():
        return "smart_score_threshold"
    if amount is not None and float(amount) >= email_alert_min_flow_usd():
        return "large_trade_threshold"
    if _has_cross_source_confirmation(payload):
        return "cross_source_confirmation"
    if _major_direction_change(payload):
        return "major_direction_change"
    return None


def _signal_trigger(alert_type: str, payload: dict[str, Any], score: int | None, on_watchlist: bool, *, source_type: str | None = None) -> str | None:
    if source_type == "saved_screen" and alert_type == "entered_screen":
        return SAVED_SCREEN_ENTRY_TRIGGER
    if alert_type in MONITOR_STATE_EVENT_TYPES:
        return "monitor_state"
    if alert_type in PRICE_VOLUME_EVENT_TYPES:
        return "price_volume"
    if alert_type in FUNDAMENTAL_EVENT_TYPES:
        return "fundamentals"
    if score is not None and score >= email_alert_min_score():
        return "smart_score_threshold"
    if _strong_conviction(payload):
        return "strong_saved_screen_match"
    if _has_cross_source_confirmation(payload) or alert_type in {"cross_source_confirmation", "new_multi_source_confirmation"}:
        return "cross_source_confirmation"
    if on_watchlist and _strong_signal(payload, score):
        return "watchlist_strong_signal"
    return None


def _confirmation_trigger(event: ConfirmationMonitoringEvent, on_watchlist: bool) -> str | None:
    if event.event_type in MONITOR_STATE_EVENT_TYPES:
        return "monitor_state"
    if event.event_type == "direction_flipped":
        return "monitor_state"
    if event.event_type in PRICE_VOLUME_EVENT_TYPES:
        return "price_volume"
    if event.event_type in FUNDAMENTAL_EVENT_TYPES:
        return "fundamentals"
    if event.score_after >= email_alert_min_score():
        return "smart_score_threshold"
    if event.source_count_after >= 2 and (event.source_count_before or 0) < event.source_count_after:
        return "cross_source_confirmation"
    direction_changed = bool(event.direction_before and event.direction_after and event.direction_before != event.direction_after)
    score_delta = event.score_after - (event.score_before or 0)
    if direction_changed and score_delta >= 20:
        return "major_direction_change"
    if on_watchlist and event.score_after >= max(email_alert_min_score() - 10, 0):
        return "watchlist_strong_signal"
    return None


def _with_subscription_trigger_skip(
    candidate: IntradayAlertCandidate,
    subscription: NotificationSubscription,
) -> IntradayAlertCandidate:
    category = category_for_trigger(candidate.trigger, candidate.event_type, candidate.context)
    uses_matrix = isinstance(_loads_dict(subscription.source_payload_json).get("alert_delivery_modes"), dict)
    if subscription.source_type == "watchlist" and uses_matrix and category and not is_delivery_enabled(subscription, category, "intraday"):
        return _replace_skip_reason(candidate, "intraday_delivery_disabled")
    if not _subscription_intraday_alerts_enabled(subscription):
        return _replace_skip_reason(candidate, "intraday_alerts_disabled")
    if candidate.skip_reason is None and not _subscription_allows_trigger(subscription, candidate.trigger, candidate.event_type):
        return _replace_skip_reason(candidate, "trigger_disabled")
    return candidate


def _with_optional_subscription_trigger_skip(
    candidate: IntradayAlertCandidate,
    subscription: NotificationSubscription | None,
) -> IntradayAlertCandidate:
    if subscription is None:
        return candidate
    return _with_subscription_trigger_skip(candidate, subscription)


def _subscription_allows_trigger(subscription: NotificationSubscription, trigger: str | None, event_type: str | None) -> bool:
    if not trigger:
        return False
    category = category_for_trigger(trigger, event_type)
    uses_matrix = isinstance(_loads_dict(subscription.source_payload_json).get("alert_delivery_modes"), dict)
    if subscription.source_type == "watchlist" and uses_matrix and category:
        return is_delivery_enabled(subscription, category, "intraday")
    triggers = set(normalize_alert_triggers(_loads_list(subscription.alert_triggers_json)))
    if trigger in triggers:
        return True
    event_key = (event_type or "").strip().lower()
    if trigger == "large_trade_threshold" and event_key in GOVERNMENT_CONTRACT_EVENT_TYPES and "government_contract" in triggers:
        return True
    if trigger == "government_contract" and "large_trade_threshold" in triggers:
        return True
    return False


def _active_subscriptions_for_user(db: Session, user: UserAccount) -> list[NotificationSubscription]:
    return (
        db.execute(
            select(NotificationSubscription)
            .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
            .where(NotificationSubscription.active == True)  # noqa: E712
            .where(NotificationSubscription.frequency == "daily")
            .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
        )
        .scalars()
        .all()
    )


def _saved_screen_id(value: str | None) -> int | None:
    raw = str(value or "").strip()
    if raw.isdigit():
        return int(raw)
    prefix = "saved-screen:"
    if raw.startswith(prefix) and raw[len(prefix) :].isdigit():
        return int(raw[len(prefix) :])
    return None


def _saved_screen_id_from_subscription(subscription: NotificationSubscription) -> int | None:
    direct = _saved_screen_id(subscription.source_id)
    if direct is not None:
        return direct
    payload = _loads_dict(subscription.source_payload_json)
    for key in ("saved_screen_id", "savedScreenId", "id", "scopeKey"):
        saved_screen_id = _saved_screen_id(str(payload.get(key) or ""))
        if saved_screen_id is not None:
            return saved_screen_id
    return None


def _saved_screen_subscriptions_by_id(db: Session, user: UserAccount) -> dict[int, NotificationSubscription]:
    subscriptions = (
        db.execute(
            select(NotificationSubscription)
            .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
            .where(NotificationSubscription.source_type.in_(("saved_view", "saved_screen")))
            .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
        )
        .scalars()
        .all()
    )
    by_id: dict[int, NotificationSubscription] = {}
    for subscription in subscriptions:
        saved_screen_id = _saved_screen_id_from_subscription(subscription)
        if saved_screen_id is not None:
            by_id.setdefault(saved_screen_id, subscription)
    return by_id


def _subscription_intraday_alerts_enabled(subscription: NotificationSubscription) -> bool:
    payload = _loads_dict(subscription.source_payload_json)
    value = payload.get("intraday_alerts_enabled")
    return bool(subscription.active) if value is None else bool(value)


def _replace_skip_reason(candidate: IntradayAlertCandidate, reason: str) -> IntradayAlertCandidate:
    return IntradayAlertCandidate(
        source=candidate.source,
        user=candidate.user,
        template_key=candidate.template_key,
        event_key=candidate.event_key,
        ticker=candidate.ticker,
        event_type=candidate.event_type,
        score=candidate.score,
        amount=candidate.amount,
        trigger=candidate.trigger,
        skip_reason=reason,
        context=candidate.context,
        watchlist_id=candidate.watchlist_id,
    )


def _watchlist_reason(event: Event, trigger: str | None) -> str:
    if trigger == "smart_score_threshold":
        return "Signal score cleared the intraday alert threshold."
    if trigger == "large_trade_threshold":
        return "Dollar flow cleared the intraday materiality threshold."
    if trigger == "government_contract":
        return "A watched ticker has a new government contract with no reported amount."
    if trigger == "institutional_activity":
        return "Material institutional activity changed for a watched ticker."
    if trigger == "price_volume":
        return "Price or volume monitoring changed materially for a watched ticker."
    if trigger == "fundamentals":
        return "Fundamental monitoring changed materially for a watched ticker."
    if trigger == "congress_activity":
        return "New congressional activity was detected for a watched ticker."
    if trigger == "insider_activity":
        return "New insider activity was detected for a watched ticker."
    if trigger == "cross_source_confirmation":
        return "Multiple source types confirmed the activity."
    if trigger == "major_direction_change":
        return "Confirmation direction changed materially."
    return f"{event.event_type.replace('_', ' ').title()} is available in the daily digest."


def _trigger_label(trigger: str | None) -> str:
    if not trigger:
        return "Daily digest"
    return trigger.replace("_", " ").title()


def _event_score(event: Event, payload: dict[str, Any]) -> int | None:
    return _numeric_score(
        payload.get("smart_score")
        or payload.get("signal_score")
        or payload.get("confirmation_score")
        or (round(event.impact_score) if event.impact_score is not None else None)
    )


def _numeric_score(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(round(float(value)))
    if isinstance(value, str) and value.strip():
        try:
            return int(round(float(value.strip())))
        except ValueError:
            return None
    return None


def _has_cross_source_confirmation(payload: dict[str, Any]) -> bool:
    confirmation = payload.get("confirmation_30d") if isinstance(payload.get("confirmation_30d"), dict) else {}
    if confirmation.get("cross_source_confirmed_30d"):
        return True
    if payload.get("cross_source_confirmation") or payload.get("cross_source_confirmed"):
        return True
    source_count = _numeric_score(payload.get("source_count") or payload.get("confirming_source_count"))
    return bool(source_count is not None and source_count >= 2)


def _strong_conviction(payload: dict[str, Any]) -> bool:
    conviction = str(payload.get("conviction") or payload.get("strength") or payload.get("match_strength") or "").strip().lower()
    return conviction in {"strong", "high", "high_conviction", "strong_match"}


def _strong_signal(payload: dict[str, Any], score: int | None) -> bool:
    if score is not None and score >= max(email_alert_min_score() - 10, 0):
        return True
    return _strong_conviction(payload)


def _major_direction_change(payload: dict[str, Any]) -> bool:
    if payload.get("major_confirmation_direction_change") or payload.get("major_direction_change"):
        return True
    before = str(payload.get("direction_before") or "").strip().lower()
    after = str(payload.get("direction_after") or payload.get("direction") or "").strip().lower()
    return bool(before and after and before != after and after not in {"neutral", "mixed"})


def _direction_from_payload(payload: dict[str, Any]) -> str:
    return str(payload.get("direction_after") or payload.get("direction") or payload.get("side") or "mixed")


def _source_stack(payload: dict[str, Any], fallback: str | None) -> str:
    value = payload.get("source_stack") or payload.get("sources") or fallback
    if isinstance(value, list):
        return ", ".join(_source_label(item) for item in value if item)
    return _source_label(value)


def _source_label(value: Any) -> str:
    raw = str(value or "").strip()
    labels = {
        "house_fmp": "Congress Disclosures",
        "senate_fmp": "Congress Disclosures",
    }
    return labels.get(raw.casefold(), raw or "Walnut activity feed")


def _member_name_key(value: str | None) -> str:
    return " ".join("".join(char if char.isalnum() else " " for char in (value or "").casefold()).split())


def _watchlist_symbols(db: Session, watchlist_id: int) -> list[str]:
    return [
        symbol.upper()
        for symbol in db.execute(
            select(Security.symbol)
            .join(WatchlistItem, WatchlistItem.security_id == Security.id)
            .where(WatchlistItem.watchlist_id == watchlist_id)
            .where(Security.symbol.is_not(None))
        ).scalars()
        if symbol and symbol.strip()
    ]


def _user_watchlist_symbols(db: Session, user_id: int) -> list[str]:
    return [
        symbol.upper()
        for symbol in db.execute(
            select(Security.symbol)
            .join(WatchlistItem, WatchlistItem.security_id == Security.id)
            .join(Watchlist, Watchlist.id == WatchlistItem.watchlist_id)
            .where(Watchlist.owner_user_id == user_id)
            .where(Security.symbol.is_not(None))
        ).scalars()
        if symbol and symbol.strip()
    ]


def _int_value(value: Any) -> int | None:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def _loads_list(value: str | None) -> list[str]:
    if not value:
        return []
    try:
        parsed = json.loads(value)
    except Exception:
        return []
    return [str(item) for item in parsed] if isinstance(parsed, list) else []


def _env_int(name: str, default: int, *, minimum: int | None = None, maximum: int | None = None) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError:
        value = default
    if minimum is not None:
        value = max(value, minimum)
    if maximum is not None:
        value = min(value, maximum)
    return value


def _first_name(user: UserAccount) -> str:
    return (user.first_name or user.name or "there").strip().split(" ", 1)[0] or "there"


def _coerce_aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
