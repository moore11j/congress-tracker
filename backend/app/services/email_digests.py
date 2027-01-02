from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from html import escape as html_escape
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session

from app.auth import normalize_email
from app.entitlements import entitlements_for_user
from app.models import (
    BillingTransaction,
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
from app.services.email_delivery import (
    email_delivery_enabled,
    log_sender_resolution,
    resolve_sender_for_template,
    send_email,
)
from app.services.email_renderer import render_template_string
from app.services.email_templates import reset_email_template_to_default, seed_default_email_templates, walnut_metric_card
from app.services.event_calendar import upcoming_event_calendar_items
from app.services.fmp_news import get_press_releases, get_stock_news
from app.services.institutional_activity import INSTITUTIONAL_EVENT_TYPES
from app.services.monitoring_titles import normalize_trade_side, resolve_insider_name
from app.services.monitoring_alerts import refresh_watchlist_alerts, watchlist_candidate_events
from app.services.notifications import normalize_alert_triggers
from app.services.watchlist_content_events import sync_watchlist_content_events
from app.services.watchlist_delivery import category_for_trigger, categories_for_event, is_delivery_enabled

logger = logging.getLogger(__name__)

ALERT_EVENT_TYPES = (
    "congress_trade",
    "congress_trade_new",
    "insider_trade",
    "insider_trade_new",
    "institutional_buy",
    *INSTITUTIONAL_EVENT_TYPES,
    "institutional_activity_change",
    "government_contract",
    "government_contract_new",
    "government_contract_award",
    "contract_award",
    "government_exposure",
    "price_volume_change",
    "price_volume_signal",
    "unusual_price_volume",
    "volume_surge",
    "technical_breakout",
    "technical_breakdown",
    "price_volume_flip",
    "fundamental_change",
    "fundamentals_change",
    "fundamentals_flip",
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
GOVERNMENT_CONTRACT_ALERT_TYPES = (
    "government_contract",
    "government_contract_new",
    "government_contract_award",
    "contract_award",
    "government_exposure",
)
PRICE_VOLUME_ALERT_TYPES = (
    "price_volume_change",
    "price_volume_signal",
    "unusual_price_volume",
    "volume_surge",
    "technical_breakout",
    "technical_breakdown",
    "price_volume_flip",
)
FUNDAMENTAL_ALERT_TYPES = (
    "fundamental_change",
    "fundamentals_change",
    "fundamentals_flip",
)
SOURCE_MONITORING_ALERT_TYPES = (
    "congress_trade",
    "congress_trade_new",
    "insider_trade",
    "insider_trade_new",
    *GOVERNMENT_CONTRACT_ALERT_TYPES,
    "institutional_buy",
    *INSTITUTIONAL_EVENT_TYPES,
    "institutional_activity",
    "institutional_activity_change",
    *PRICE_VOLUME_ALERT_TYPES,
    *FUNDAMENTAL_ALERT_TYPES,
    "entered_bullish_monitor",
    "entered_bearish_monitor",
    "exited_bullish_monitor",
    "exited_bearish_monitor",
    "direction_flipped",
    "smart_score_threshold",
    "cross_source_confirmation",
    "new_multi_source_confirmation",
    "large_trade",
    "large_trade_contract",
    "large_trade_threshold",
    "news",
    "news_article",
    "market_news",
    "press_release",
    "press_releases",
    "issuer_press_release",
)
ACTIVITY_SECTION_ALERT_TYPES = (
    "congress_trade",
    "congress_trade_new",
    "insider_trade",
    "insider_trade_new",
    *GOVERNMENT_CONTRACT_ALERT_TYPES,
    *INSTITUTIONAL_ALERT_TYPES,
)
SUPPORT_EMAIL = "support@walnutmarkets.com"
DEFAULT_DIGEST_TIMEZONE = "America/Los_Angeles"
SEND_LIKE_STATUSES = {"sent", "log_only", "queued"}
DUPLICATE_BLOCKING_STATUSES = SEND_LIKE_STATUSES | {"skipped"}
WATCHLIST_DISPLAY_LIMIT = 10
WATCHLIST_FETCH_LIMIT = 25
WATCHLIST_MARKET_NEWS_DISPLAY_LIMIT = 8
WATCHLIST_MARKET_NEWS_PER_SYMBOL_LIMIT = 3
# Content feeds can be noisy, so retain four news items and four press releases.
# User-authored monitoring changes are not capped: dropping the fifth change
# makes an enabled alert indistinguishable from a broken one.
SIGNAL_CONTENT_ITEMS_PER_CATEGORY_LIMIT = 4
SIGNAL_CONTENT_CATEGORIES = {"news", "press_releases"}
DIGEST_CATCHUP_MAX_DAYS = 7
# Evaluate the entire digest window before applying the four-per-category
# display cap, so a high-volume category cannot hide a quieter enabled one.
SIGNAL_QUERY_LIMIT: int | None = None
CALENDAR_ITEMS_PER_KIND_LIMIT = 4
SIGNAL_ACTIVITY_SECTION_LIMIT = 8
SIGNAL_ALLOWED_DIRECTIONS = {"bullish", "bearish", "mixed", "neutral"}
SIGNAL_REFRESH_TOKENS = ("refresh", "refreshed", "status", "sync", "screen refreshed")
CALENDAR_EVENT_KINDS = ("economic", "earnings", "dividend", "ipo", "split")
CALENDAR_EVENT_LABELS = {
    "economic": "Economic",
    "earnings": "Earnings",
    "dividend": "Dividends",
    "ipo": "IPOs",
    "split": "Splits",
}


@dataclass(frozen=True)
class DigestBuild:
    template_key: str
    context: dict[str, Any]
    items_count: int
    summary: str
    items: list[dict[str, Any]]
    diagnostics: dict[str, Any] = field(default_factory=dict)


def build_watchlist_activity_digest(db: Session, user: UserAccount, watchlist: Watchlist, since: datetime) -> DigestBuild:
    subscription = _watchlist_subscription(db, user, watchlist)
    rows = _watchlist_events(db, watchlist.id, since=since, limit=WATCHLIST_FETCH_LIMIT, user=user, subscription=subscription)
    items = [_event_item(row) for row in rows]
    total_count = _watchlist_events_count(db, watchlist.id, since=since, user=user, subscription=subscription)
    market_news_items = _watchlist_market_news_items(db, watchlist, since=since, subscription=subscription)
    summary_count = total_count + len(market_news_items)
    summary = (
        _count_summary(summary_count, "new filing, event, or market item", "new filings, events, or market items")
        if market_news_items
        else _count_summary(total_count, "new filing or event", "new filings or events")
    )
    return DigestBuild(
        template_key="alerts.watchlist_activity",
        items_count=summary_count,
        summary=summary,
        items=[*items, *market_news_items],
        context={
            "monitoring_user_id": user.id,
            "first_name": _first_name(user),
            "watchlist_name": watchlist.name,
            "summary": summary,
            "items_text": _watchlist_items_text(items, total_count=total_count),
            "items_html": _watchlist_items_html(items, total_count=total_count),
            "market_news_text": _watchlist_market_news_text(market_news_items),
            "market_news_html": _watchlist_market_news_html(market_news_items),
            "activity_url": f"{_frontend_base_url()}/watchlists/{watchlist.id}",
        },
    )


def send_watchlist_activity_digest(
    db: Session,
    user: UserAccount,
    watchlist: Watchlist,
    since: datetime,
    window_end: datetime | None = None,
    force: bool = False,
) -> dict[str, Any]:
    template_key = "alerts.watchlist_activity"
    window_end = _coerce_aware(window_end or datetime.now(timezone.utc))
    since = _coerce_aware(since)
    subscription = _watchlist_subscription(db, user, watchlist)
    skip = _alert_skip_reason(user, "watchlist_activity")
    only_if_new = True if subscription is None else bool(subscription.only_if_new)
    if skip is None and subscription is None and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not subscription.active and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not _subscription_daily_digest_enabled(subscription) and not force:
        skip = "watchlist_daily_digest_disabled"

    digest = build_watchlist_activity_digest(db, user, watchlist, since)
    idempotency_key = None if force else _digest_key(template_key, user.id, watchlist.id, since, window_end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        return _with_digest_meta(duplicate, digest, since, window_end, idempotency_key)
    if skip:
        return _with_digest_meta(
            _log_skip(db, user=user, template_key=template_key, category="alerts", context=digest.context, idempotency_key=idempotency_key, reason=skip),
            digest,
            since,
            window_end,
            idempotency_key,
        )
    if only_if_new and digest.items_count == 0 and not force:
        return _with_digest_meta(
            _log_skip(db, user=user, template_key=template_key, category="alerts", context=digest.context, idempotency_key=idempotency_key, reason="no_new_items"),
            digest,
            since,
            window_end,
            idempotency_key,
        )
    result = _send_digest(db, user=user, digest=digest, category="alerts", idempotency_key=idempotency_key)
    _mark_subscription_delivered(db, subscription, result)
    return _with_digest_meta(result, digest, since, window_end, idempotency_key)


def build_monitoring_digest(
    db: Session,
    user: UserAccount,
    watchlist: Watchlist,
    since: datetime,
    window_end: datetime | None = None,
) -> DigestBuild:
    confirmation_query = (
        select(ConfirmationMonitoringEvent)
        .where(ConfirmationMonitoringEvent.user_id == user.id)
        .where(ConfirmationMonitoringEvent.watchlist_id == watchlist.id)
        .where(ConfirmationMonitoringEvent.created_at >= since)
        .order_by(ConfirmationMonitoringEvent.created_at.desc(), ConfirmationMonitoringEvent.id.desc())
        .limit(12)
    )
    if not _user_can_view_institutional_activity(db, user):
        confirmation_query = confirmation_query.where(ConfirmationMonitoringEvent.event_type.notin_(INSTITUTIONAL_ALERT_TYPES))
    confirmation_rows = (
        db.execute(confirmation_query)
        .scalars()
        .all()
    )
    alert_query = (
        select(MonitoringAlert)
        .where(MonitoringAlert.user_id == user.id)
        .where(MonitoringAlert.source_type == "watchlist")
        .where(MonitoringAlert.source_id == str(watchlist.id))
        .where(MonitoringAlert.dismissed_at.is_(None))
        .where(MonitoringAlert.event_created_at >= since)
        .order_by(MonitoringAlert.event_created_at.desc(), MonitoringAlert.id.desc())
        .limit(12)
    )
    alert_rows = (
        db.execute(_exclude_institutional_alerts_for_user(db, user, alert_query))
        .scalars()
        .all()
    )
    items = _apply_monitoring_subscription_preferences(
        _qualify_monitoring_items(
            sorted(
                [_monitoring_item(row) for row in confirmation_rows] + [_monitoring_alert_item(row) for row in alert_rows],
                key=lambda item: str(item.get("sort_timestamp") or ""),
                reverse=True,
            )[:12]
        ),
        _watchlist_subscription(db, user, watchlist),
    )
    items = sorted(
        items,
        key=lambda item: str(item.get("sort_timestamp") or ""),
        reverse=True,
    )[:12]
    summary = _count_summary(len(items), "monitoring change", "monitoring changes")
    digest_date = _format_window_label(since, window_end or datetime.now(timezone.utc))
    return DigestBuild(
        template_key="alerts.monitoring_digest",
        items_count=len(items),
        summary=summary,
        items=items,
        context={
            "monitoring_user_id": user.id,
            "first_name": _first_name(user),
            "watchlist_name": watchlist.name,
            "digest_date": digest_date,
            "summary": summary,
            "items_text": _monitoring_items_text(items),
            "items_html": _monitoring_items_html(items),
            "digest_url": f"{_frontend_base_url()}/watchlists/{watchlist.id}",
        },
    )

def send_monitoring_digest(
    db: Session,
    user: UserAccount,
    watchlist: Watchlist,
    since: datetime,
    window_end: datetime | None = None,
    force: bool = False,
) -> dict[str, Any]:
    return send_signal_alert_digest(db, user, since, window_end=window_end, force=force)


def build_signal_alert_digest(
    db: Session,
    user: UserAccount,
    since: datetime,
    watchlist: Watchlist | None = None,
    window_end: datetime | None = None,
    query_since: datetime | None = None,
) -> DigestBuild:
    selection_since = _coerce_aware(query_since or since)
    # Content ingestion stores news and press releases as Event rows. Ensure
    # the daily job materializes those (and any other watchlist events) into
    # monitoring alerts for this exact window before selecting digest items.
    _materialize_daily_watchlist_alerts(db, user, selection_since)
    # Fetch enough history to let each monitoring source contribute its best
    # candidates. A global "latest 10" query lets a noisy saved screen crowd
    # out watchlists and other monitoring sources before ranking even starts.
    query_end = _coerce_aware(window_end or datetime.now(timezone.utc))
    alert_rows = _signal_monitoring_alerts(db, user, since=selection_since, before=query_end, limit=SIGNAL_QUERY_LIMIT)
    confirmation_rows = _signal_confirmation_events(db, user, since=selection_since, before=query_end, watchlist=watchlist, limit=SIGNAL_QUERY_LIMIT)
    # The public Monitoring digest is a qualified ranked board. Candidates may
    # originate from MonitoringAlert rows, but broken or internal
    # monitoring changes are gated out before they reach public email content.
    raw_items = [_signal_alert_item(row) for row in alert_rows] + [_confirmation_signal_item(row) for row in confirmation_rows]
    raw_items = _apply_daily_signal_subscription_preferences(db, user, raw_items)
    # Apply the same current delivery preferences to both the ranked board
    # and the concrete trade/filing sections, before section limits/deduping.
    allowed_alert_ids = {item.get("monitoring_alert_id") for item in raw_items}
    activity_sections = _signal_activity_sections(
        db, [row for row in alert_rows if row.id in allowed_alert_ids]
    )
    qualified_items, diagnostics = _qualify_signal_items(raw_items)
    qualified_items, category_limited_count = _limit_signal_items_per_category(qualified_items)
    if category_limited_count:
        diagnostics["qualified_count"] = len(qualified_items)
        diagnostics["excluded_count"] += category_limited_count
        reasons = diagnostics["excluded_reasons"]
        reasons["content_category_display_limit"] = reasons.get("content_category_display_limit", 0) + category_limited_count
    _attach_company_names(db, qualified_items)
    scoring_items = [item for item in qualified_items if _signal_item_category(item) not in SIGNAL_CONTENT_CATEGORIES]
    news_items = [item for item in qualified_items if _signal_item_category(item) == "news"]
    press_release_items = [item for item in qualified_items if _signal_item_category(item) == "press_releases"]
    activity_item_count = sum(len(section_items) for section_items in activity_sections.values())
    # Count only content retained after preferences, qualification and display caps.
    includes_watchlist = any(
        item.get("source_type") == "watchlist"
        or (item.get("source_type") == "confirmation_monitoring" and item.get("source_id"))
        for item in qualified_items
    ) or any(item.get("_from_watchlist") for section in activity_sections.values() for item in section)
    lead = scoring_items[0] if scoring_items else {}
    is_single = len(scoring_items) == 1
    ticker = str(lead.get("ticker") or "Monitoring digest")
    signal_title = "Daily monitoring digest"
    signal_subject = "Walnut monitoring digest"
    signal_intro = f"Your monitoring activity for {_format_daily_digest_date(query_end)}."
    delivery_item_count = len(qualified_items) + activity_item_count
    summary = _count_summary(delivery_item_count, "monitoring item", "monitoring items")
    upcoming_events, calendar_filters_text, calendar_coverage = _upcoming_calendar_events_for_digest(db, user, window_end=window_end)
    _attach_calendar_company_names(db, upcoming_events)
    return DigestBuild(
        template_key="alerts.signal_alert",
        items_count=delivery_item_count,
        summary=summary,
        items=scoring_items,
        context={
            "monitoring_user_id": user.id,
            "_watchlist_origin": "daily_digest" if includes_watchlist else "other",
            "first_name": _first_name(user),
            "signal_subject": signal_subject,
            "signal_title": signal_title,
            "signal_intro": signal_intro,
            "signal_cta_label": f"View {ticker} monitoring" if is_single else "View all",
            "ticker": ticker,
            "signal_score": _score_display(lead.get("signal_score")),
            "direction": str(lead.get("direction") or "No qualified monitoring candidates"),
            "why_notable": str(lead.get("why_notable") or summary),
            "source_stack": str(lead.get("source_stack") or "Qualified Walnut monitoring candidates"),
            "cautions": "Review source context before acting.",
            "scoring_summary_text": _signal_lead_text(lead),
            "scoring_summary_html": _signal_lead_html(lead),
            "signals_text": _signal_items_text(scoring_items) if scoring_items else "",
            "signals_html": _signal_items_html(scoring_items) if scoring_items else "",
            "watchlist_news_text": _signal_content_items_text("Watchlist news", news_items),
            "watchlist_news_html": _signal_content_items_html("Watchlist news", news_items),
            "press_releases_text": _signal_content_items_text("Press releases", press_release_items),
            "press_releases_html": _signal_content_items_html("Press releases", press_release_items),
            "congress_trades_text": _activity_items_text("Congress trades", activity_sections["congress_trades"]),
            "congress_trades_html": _activity_items_html("Congress trades", activity_sections["congress_trades"]),
            "insider_trades_text": _activity_items_text("Insider trades", activity_sections["insider_trades"]),
            "insider_trades_html": _activity_items_html("Insider trades", activity_sections["insider_trades"]),
            "government_contracts_text": _activity_items_text("Government contracts", activity_sections["government_contracts"]),
            "government_contracts_html": _activity_items_html("Government contracts", activity_sections["government_contracts"]),
            "institutional_activity_text": _activity_items_text("Institutional activity", activity_sections["institutional_activity"]),
            "institutional_activity_html": _activity_items_html("Institutional activity", activity_sections["institutional_activity"]),
            "upcoming_events_text": _calendar_items_text(upcoming_events, coverage_message=calendar_coverage),
            "upcoming_events_html": _calendar_items_html(upcoming_events, coverage_message=calendar_coverage),
            "calendar_alert_filters_text": calendar_filters_text,
            "signal_url": str(lead.get("href") or _signal_url(ticker)) if is_single else f"{_frontend_base_url()}/signals",
        },
        diagnostics=diagnostics,
    )


def send_signal_alert_digest(
    db: Session,
    user: UserAccount,
    since: datetime,
    window_end: datetime | None = None,
    force: bool = False,
) -> dict[str, Any]:
    template_key = "alerts.signal_alert"
    window_end = _coerce_aware(window_end or datetime.now(timezone.utc))
    since = _coerce_aware(since)
    query_since = _signal_digest_query_since(db, user, scheduled_since=since)
    digest = build_signal_alert_digest(db, user, since, window_end=window_end, query_since=query_since)
    idempotency_key = None if force else _digest_key(template_key, user.id, None, since, window_end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        return _with_digest_meta(duplicate, digest, since, window_end, idempotency_key)
    skip = _alert_skip_reason(user, "signals")
    if skip:
        return _with_digest_meta(
            _log_skip(db, user=user, template_key=template_key, category="alerts", context=digest.context, idempotency_key=idempotency_key, reason=skip),
            digest,
            since,
            window_end,
            idempotency_key,
        )
    if digest.items_count == 0 and not force:
        return _with_digest_meta(
            _log_skip(db, user=user, template_key=template_key, category="alerts", context=digest.context, idempotency_key=idempotency_key, reason="no_qualified_signals"),
            digest,
            since,
            window_end,
            idempotency_key,
        )
    return _with_digest_meta(
        _send_digest(db, user=user, digest=digest, category="alerts", idempotency_key=idempotency_key),
        digest,
        since,
        window_end,
        idempotency_key,
    )


def send_monthly_billing_statement(
    db: Session,
    user: UserAccount,
    period_start: datetime | date,
    period_end: datetime | date,
    force: bool = False,
) -> dict[str, Any]:
    start = _coerce_window_start(period_start)
    end = _coerce_window_end(period_end)
    template_key = "billing.monthly_statement"
    digest = _build_billing_statement(db, user, start, end)
    idempotency_key = None if force else _digest_key(template_key, user.id, None, start, end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        return duplicate
    if not _valid_user_email(user):
        return _log_skip(db, user=user, template_key=template_key, category="billing", context=digest.context, idempotency_key=idempotency_key, reason="invalid_email")
    return _with_preview(_send_digest(db, user=user, digest=digest, category="billing", idempotency_key=idempotency_key), digest)


def run_digest_job(
    db: Session,
    *,
    kind: str,
    lookback_days: int = 1,
    limit: int = 100,
    force: bool = False,
    dry_run: bool = False,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    if kind == "top_ideas":
        from app.services.top_ideas_digest import run_top_ideas_digest
        return run_top_ideas_digest(db, limit=limit, dry_run=dry_run, now=now)
    since, window_end = daily_digest_window(lookback_days=lookback_days, now=now)
    if not force and not monitoring_email_send_day(now=now):
        return []
    results: list[dict[str, Any]] = []
    if kind in {"signals", "monitoring"}:
        users = _eligible_monitoring_digest_users(db, limit=limit)
        for user in users:
            user_id = user.id
            try:
                results.append(
                    _preview_signal_alert_digest(db, user, since, window_end, force=force)
                    if dry_run else send_signal_alert_digest(db, user, since, window_end=window_end, force=force)
                )
            except Exception:
                db.rollback()
                logger.exception("monitoring_digest_user_failed user_id=%s", user_id)
                results.append({"user_id": user_id, "status": "failed", "error": "digest_build_failed"})
        return results

    subscriptions = (
        db.execute(
            select(NotificationSubscription)
            .where(NotificationSubscription.source_type == "watchlist")
            .where(NotificationSubscription.active == True)  # noqa: E712
            .where(NotificationSubscription.frequency == "daily")
            .order_by(NotificationSubscription.id.asc())
            .limit(limit)
        )
        .scalars()
        .all()
    )
    for subscription in subscriptions:
        user = db.execute(select(UserAccount).where(func.lower(UserAccount.email) == normalize_email(subscription.email))).scalar_one_or_none()
        watchlist_id = _int_value(subscription.source_id)
        watchlist = db.get(Watchlist, watchlist_id) if watchlist_id is not None else None
        if not user or not watchlist:
            continue
        if kind == "watchlist_activity":
            results.append(
                _preview_watchlist_activity_digest(db, user, watchlist, since, window_end, force=force)
                if dry_run
                else send_watchlist_activity_digest(db, user, watchlist, since, window_end=window_end, force=force)
            )
    return results


def summarize_digest_results(results: list[dict[str, Any]]) -> dict[str, Any]:
    sent = sum(1 for item in results if item.get("status") == "sent")
    log_only = sum(1 for item in results if item.get("status") == "log_only")
    queued = sum(1 for item in results if item.get("status") == "queued")
    failed = sum(1 for item in results if item.get("status") == "failed")
    skipped = sum(1 for item in results if item.get("status") == "skipped")
    would_send = sum(1 for item in results if item.get("status") == "would_send")
    item_count = sum(int(item.get("item_count") or item.get("items_count") or 0) for item in results)
    candidate_count = sum(int(item.get("candidate_count") or 0) for item in results)
    qualified_count = sum(int(item.get("qualified_count") or item.get("item_count") or item.get("items_count") or 0) for item in results)
    excluded_count = sum(int(item.get("excluded_count") or 0) for item in results)
    excluded_reasons: dict[str, int] = {}
    for item in results:
        reasons = item.get("excluded_reasons") or {}
        if not isinstance(reasons, dict):
            continue
        for reason, count in reasons.items():
            excluded_reasons[str(reason)] = excluded_reasons.get(str(reason), 0) + int(count or 0)
    return {
        "total": len(results),
        "sent": sent,
        "log_only": log_only,
        "queued": queued,
        "failed": failed,
        "skipped": skipped,
        "would_send": would_send,
        "item_count": item_count,
        "candidate_count": candidate_count,
        "qualified_count": qualified_count,
        "excluded_count": excluded_count,
        "excluded_reasons": excluded_reasons,
    }


def daily_digest_window(
    *,
    lookback_days: int = 1,
    now: datetime | None = None,
    timezone_name: str = DEFAULT_DIGEST_TIMEZONE,
) -> tuple[datetime, datetime]:
    tz = ZoneInfo(timezone_name)
    current = now or datetime.now(timezone.utc)
    current = current if current.tzinfo else current.replace(tzinfo=timezone.utc)
    local_now = current.astimezone(tz)
    local_end = datetime.combine(local_now.date(), time(13, 5), tzinfo=tz)
    days = max(int(lookback_days or 1), 1)
    # End-of-day digests cover activity discovered since the prior weekday's
    # close. This includes overnight and weekend activity without waiting for
    # the following morning or leaving gaps after a previous close.
    start_day = local_now.date()
    for _ in range(days):
        start_day -= timedelta(days=1)
        while start_day.weekday() >= 5:
            start_day -= timedelta(days=1)
    local_start = datetime.combine(start_day, time(13, 5), tzinfo=tz)
    return local_start.astimezone(timezone.utc), local_end.astimezone(timezone.utc)


def monitoring_email_send_day(*, now: datetime | None = None, timezone_name: str = DEFAULT_DIGEST_TIMEZONE) -> bool:
    tz = ZoneInfo(timezone_name)
    current = now or datetime.now(timezone.utc)
    current = current if current.tzinfo else current.replace(tzinfo=timezone.utc)
    # Monitoring sources can publish on market holidays. Keep the user-facing
    # daily cadence on weekdays so those events are delivered the same day.
    return current.astimezone(tz).weekday() < 5


def _build_billing_statement(db: Session, user: UserAccount, start: datetime, end: datetime) -> DigestBuild:
    rows = (
        db.execute(
            select(BillingTransaction)
            .where(
                or_(
                    BillingTransaction.user_id == user.id,
                    func.lower(BillingTransaction.customer_email) == normalize_email(user.email),
                )
            )
            .where(or_(BillingTransaction.charged_at.is_(None), BillingTransaction.charged_at >= start))
            .where(or_(BillingTransaction.charged_at.is_(None), BillingTransaction.charged_at < end))
            .order_by(BillingTransaction.charged_at.desc().nullslast(), BillingTransaction.id.desc())
            .limit(5)
        )
        .scalars()
        .all()
    )
    latest = rows[0] if rows else None
    amount_cents = latest.total_amount if latest and latest.total_amount is not None else user.monthly_price_override
    currency = (latest.currency if latest and latest.currency else user.override_currency or "USD").upper()
    amount = _money(amount_cents, currency)
    status = latest.payment_status if latest and latest.payment_status else user.subscription_status or "recorded"
    plan = user.subscription_plan or user.entitlement_tier or "Walnut Market Terminal"
    period = f"{_format_date(start)} - {_format_date(end - timedelta(seconds=1))}"
    return DigestBuild(
        template_key="billing.monthly_statement",
        items_count=len(rows),
        summary=f"Statement for {period}",
        items=[],
        context={
            "first_name": _first_name(user),
            "billing_period": period,
            "plan": plan,
            "amount_due": amount,
            "currency": currency,
            "payment_status": status,
            "statement_url": f"{_frontend_base_url()}/account/billing",
        },
    )


def _send_digest(db: Session, *, user: UserAccount, digest: DigestBuild, category: str, idempotency_key: str | None) -> dict[str, Any]:
    template = _template(db, digest.template_key)
    if not template.enabled:
        return _log_skip(
            db,
            user=user,
            template_key=digest.template_key,
            category=category,
            context=digest.context,
            idempotency_key=idempotency_key,
            reason="template_disabled",
        )
    if not email_delivery_enabled():
        return _log_skip(
            db,
            user=user,
            template_key=digest.template_key,
            category=category,
            context=digest.context,
            idempotency_key=idempotency_key,
            reason="delivery_disabled",
        )
    return send_email(
        db,
        to_email=user.email,
        template_key=digest.template_key,
        context=digest.context,
        user_id=user.id,
        category=category,
        idempotency_key=idempotency_key,
        provider_idempotency_key=idempotency_key,
        retry_failed=True,
    )


def _log_skip(
    db: Session,
    *,
    user: UserAccount,
    template_key: str,
    category: str,
    context: dict[str, Any],
    idempotency_key: str | None,
    reason: str,
) -> dict[str, Any]:
    delivery_idempotency_key = f"skip:{reason}:{idempotency_key}" if idempotency_key else None
    if delivery_idempotency_key:
        existing = db.execute(select(EmailDelivery).where(EmailDelivery.idempotency_key == delivery_idempotency_key)).scalar_one_or_none()
        if existing:
            return _delivery_result(existing) | {"status": "skipped", "error": reason}
    template = _template(db, template_key)
    sender = resolve_sender_for_template(template)
    log_sender_resolution(template.template_key, sender)
    delivery = EmailDelivery(
        user_id=user.id,
        to_email=normalize_email(user.email),
        from_email=sender.from_email,
        template_key=template.template_key,
        category=category,
        subject=_render_subject(template, context),
        provider=_provider_name(),
        status="skipped",
        idempotency_key=delivery_idempotency_key,
        error=reason,
        payload_json=json.dumps({"context_keys": sorted(context.keys()), "skip_reason": reason}, sort_keys=True),
    )
    db.add(delivery)
    db.commit()
    db.refresh(delivery)
    return _delivery_result(delivery)


def _template(db: Session, template_key: str) -> EmailTemplate:
    template = db.execute(select(EmailTemplate).where(EmailTemplate.template_key == template_key)).scalar_one_or_none()
    if template:
        if template_key == "alerts.monitoring_digest" and "Your Walnut monitoring digest for {{digest_date}} is ready." in (template.body_text or ""):
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and template.subject == "Walnut signal alert: {{ticker}}":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and template.subject == "Walnut signal digest":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and template.name in {"Signal alert", "Signal digest"}:
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and template.preheader == "Daily summary of Walnut Market Terminal signal activity.":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and template.preheader == "Your ranked signal candidates.":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and "calendar_alert_filters_text" not in (template.variables_json or ""):
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and "congress_trades_html" not in (template.variables_json or ""):
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_alert" and "watchlist_news_html" not in (template.variables_json or ""):
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_intraday" and template.name == "Intraday signal alert":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.signal_intraday" and template.subject in {
            "Walnut high-conviction signal: {{ticker}}",
            "Walnut intraday monitoring alert: {{ticker}}",
        }:
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.watchlist_activity" and template.name == "Watchlist activity alert":
            template = reset_email_template_to_default(db, template_key) or template
        if template_key == "alerts.watchlist_activity" and "market_news_html" not in (template.variables_json or ""):
            template = reset_email_template_to_default(db, template_key) or template
        return template
    seed_default_email_templates(db)
    return db.execute(select(EmailTemplate).where(EmailTemplate.template_key == template_key)).scalar_one()


def _render_subject(template: EmailTemplate, context: dict[str, Any]) -> str:
    try:
        variables = json.loads(template.variables_json or "[]")
    except Exception:
        variables = []
    allowed = [str(item) for item in variables] if isinstance(variables, list) else []
    return render_template_string(template.subject, context, allowed)


def _delivery_result(delivery: EmailDelivery) -> dict[str, Any]:
    return {
        "id": delivery.id,
        "status": delivery.status,
        "provider": delivery.provider,
        "provider_message_id": delivery.provider_message_id,
        "template_key": delivery.template_key,
        "category": delivery.category,
        "to_email": delivery.to_email,
        "idempotency_key": delivery.idempotency_key,
        "error": delivery.error,
    }


def _duplicate_digest_result(db: Session, idempotency_key: str | None) -> dict[str, Any] | None:
    if not idempotency_key:
        return None
    existing = db.execute(select(EmailDelivery).where(EmailDelivery.idempotency_key == idempotency_key)).scalar_one_or_none()
    if existing is None:
        return None
    if existing.status not in DUPLICATE_BLOCKING_STATUSES:
        return None
    return _delivery_result(existing) | {"status": "skipped", "error": "duplicate_window_already_sent"}


def _with_digest_meta(
    result: dict[str, Any],
    digest: DigestBuild,
    window_start: datetime,
    window_end: datetime,
    idempotency_key: str | None,
) -> dict[str, Any]:
    diagnostics = digest.diagnostics or {}
    payload = {
        **result,
        "skip_reason": result.get("error") if result.get("status") == "skipped" else None,
        "item_count": digest.items_count,
        "items_count": digest.items_count,
        "candidate_count": diagnostics.get("candidate_count", digest.items_count),
        "qualified_count": diagnostics.get("qualified_count", digest.items_count),
        "excluded_count": diagnostics.get("excluded_count", 0),
        "excluded_reasons": diagnostics.get("excluded_reasons", {}),
        "window_start": _coerce_aware(window_start),
        "window_end": _coerce_aware(window_end),
        "idempotency_key": idempotency_key,
        "rendered_preview": {
            "summary": digest.summary,
            "items_count": digest.items_count,
            "window_label": digest.context.get("digest_date"),
            "sample_items": digest.items[:3],
            "diagnostics": diagnostics,
        },
    }
    sample = digest.items[0] if digest.items else {}
    logger.info(
        "monitoring_email_digest_decision user_id=%s source_type=%s source_id=%s ticker=%s event_type=%s daily_eligible=%s excluded_reason=%s send_attempted=%s status=%s provider=%s provider_message_id=%s item_count=%s idempotency_key=%s",
        digest.context.get("monitoring_user_id"),
        sample.get("source_type"),
        sample.get("source_id"),
        sample.get("ticker"),
        sample.get("alert_type") or sample.get("event_type"),
        payload.get("skip_reason") is None and digest.items_count > 0,
        payload.get("skip_reason"),
        payload.get("status") in {"sent", "log_only", "queued"},
        payload.get("status"),
        payload.get("provider"),
        payload.get("provider_message_id"),
        digest.items_count,
        idempotency_key,
    )
    return payload


def _with_preview(result: dict[str, Any], digest: DigestBuild) -> dict[str, Any]:
    diagnostics = digest.diagnostics or {}
    return {
        **result,
        "item_count": digest.items_count,
        "items_count": digest.items_count,
        "candidate_count": diagnostics.get("candidate_count", digest.items_count),
        "qualified_count": diagnostics.get("qualified_count", digest.items_count),
        "excluded_count": diagnostics.get("excluded_count", 0),
        "excluded_reasons": diagnostics.get("excluded_reasons", {}),
        "skip_reason": result.get("error") if result.get("status") == "skipped" else None,
        "rendered_preview": {
            "summary": digest.summary,
            "items_count": digest.items_count,
            "sample_items": digest.items[:3],
            "diagnostics": diagnostics,
        },
    }


def _preview_watchlist_activity_digest(
    db: Session,
    user: UserAccount,
    watchlist: Watchlist,
    since: datetime,
    window_end: datetime,
    *,
    force: bool = False,
) -> dict[str, Any]:
    template_key = "alerts.watchlist_activity"
    digest = build_watchlist_activity_digest(db, user, watchlist, since)
    subscription = _watchlist_subscription(db, user, watchlist)
    skip = _alert_skip_reason(user, "watchlist_activity")
    only_if_new = True if subscription is None else bool(subscription.only_if_new)
    if skip is None and subscription is None and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not subscription.active and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not _subscription_daily_digest_enabled(subscription) and not force:
        skip = "watchlist_daily_digest_disabled"
    if skip is None and only_if_new and digest.items_count == 0 and not force:
        skip = "no_new_items"
    idempotency_key = None if force else _digest_key(template_key, user.id, watchlist.id, since, window_end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        skip = duplicate.get("error") or "duplicate_window_already_sent"
    return _with_digest_meta(
        _preview_result(user, template_key=template_key, skip_reason=skip),
        digest,
        since,
        window_end,
        idempotency_key,
    )


def _preview_monitoring_digest(
    db: Session,
    user: UserAccount,
    watchlist: Watchlist,
    since: datetime,
    window_end: datetime,
    *,
    force: bool = False,
) -> dict[str, Any]:
    template_key = "alerts.monitoring_digest"
    digest = build_monitoring_digest(db, user, watchlist, since, window_end=window_end)
    subscription = _watchlist_subscription(db, user, watchlist)
    skip = _alert_skip_reason(user, "watchlist_activity")
    only_if_new = True if subscription is None else bool(subscription.only_if_new)
    if skip is None and subscription is None and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not subscription.active and not force:
        skip = "watchlist_digest_inactive"
    if skip is None and subscription is not None and not _subscription_daily_digest_enabled(subscription) and not force:
        skip = "watchlist_daily_digest_disabled"
    if skip is None and only_if_new and digest.items_count == 0 and not force:
        skip = "no_new_items"
    idempotency_key = None if force else _digest_key(template_key, user.id, watchlist.id, since, window_end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        skip = duplicate.get("error") or "duplicate_window_already_sent"
    return _with_digest_meta(
        _preview_result(user, template_key=template_key, skip_reason=skip),
        digest,
        since,
        window_end,
        idempotency_key,
    )


def _preview_signal_alert_digest(
    db: Session,
    user: UserAccount,
    since: datetime,
    window_end: datetime,
    *,
    force: bool = False,
) -> dict[str, Any]:
    template_key = "alerts.signal_alert"
    query_since = _signal_digest_query_since(db, user, scheduled_since=since)
    digest = build_signal_alert_digest(db, user, since, window_end=window_end, query_since=query_since)
    skip = _alert_skip_reason(user, "signals")
    if skip is None and digest.items_count == 0 and not force:
        skip = "no_qualified_signals"
    idempotency_key = None if force else _digest_key(template_key, user.id, None, since, window_end)
    duplicate = _duplicate_digest_result(db, idempotency_key)
    if duplicate:
        skip = duplicate.get("error") or "duplicate_window_already_sent"
    return _with_digest_meta(
        _preview_result(user, template_key=template_key, skip_reason=skip),
        digest,
        since,
        window_end,
        idempotency_key,
    )


def _preview_result(user: UserAccount, *, template_key: str, skip_reason: str | None) -> dict[str, Any]:
    return {
        "id": None,
        "status": "skipped" if skip_reason else "would_send",
        "provider": _provider_name(),
        "provider_message_id": None,
        "template_key": template_key,
        "category": "alerts",
        "to_email": normalize_email(user.email),
        "error": skip_reason,
    }


def _alert_skip_reason(user: UserAccount, kind: str) -> str | None:
    if not _valid_user_email(user):
        return "invalid_email"
    if user.is_suspended:
        return "user_suspended"
    if not user.alerts_enabled:
        return "user_alerts_disabled"
    if not user.email_notifications_enabled:
        return "user_email_notifications_disabled"
    if kind == "watchlist_activity" and not user.watchlist_activity_notifications:
        return "user_alerts_disabled"
    if kind == "signals" and not user.watchlist_activity_notifications:
        return "user_alerts_disabled"
    if kind == "intraday_alerts" and not user.signals_notifications:
        return "user_alerts_disabled"
    return None


def _valid_user_email(user: UserAccount) -> bool:
    email = normalize_email(user.email)
    return bool(email and "@" in email)


def _watchlist_subscription(db: Session, user: UserAccount, watchlist: Watchlist) -> NotificationSubscription | None:
    return (
        db.execute(
            select(NotificationSubscription)
            .where(NotificationSubscription.source_type == "watchlist")
            .where(NotificationSubscription.source_id == str(watchlist.id))
            .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
            .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )


def _subscription_payload(subscription: NotificationSubscription) -> dict[str, Any]:
    return _loads_dict(subscription.source_payload_json)


def _subscription_daily_digest_enabled(subscription: NotificationSubscription) -> bool:
    payload = _subscription_payload(subscription)
    value = payload.get("daily_digest_enabled")
    return bool(subscription.active) if value is None else bool(value)


def _eligible_monitoring_digest_users(db: Session, *, limit: int) -> list[UserAccount]:
    users = _eligible_users(db, limit=limit)
    eligible: list[UserAccount] = []
    for user in users:
        subscriptions = (
            db.execute(
                select(NotificationSubscription)
                .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
                .where(NotificationSubscription.source_type == "watchlist")
                .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
            )
            .scalars()
            .all()
        )
        if any(_subscription_daily_digest_enabled(subscription) for subscription in subscriptions):
            eligible.append(user)
    return eligible


def _signal_digest_query_since(db: Session, user: UserAccount, *, scheduled_since: datetime) -> datetime:
    """Carry forward a bounded interval when a prior scheduled digest did not run."""
    scheduled_start = _coerce_aware(scheduled_since)
    latest = (
        db.execute(
            select(EmailDelivery)
            .where(EmailDelivery.user_id == user.id)
            .where(EmailDelivery.template_key == "alerts.signal_alert")
            .where(EmailDelivery.status.in_(("sent", "log_only")))
            .order_by(func.coalesce(EmailDelivery.sent_at, EmailDelivery.created_at).desc(), EmailDelivery.id.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )
    if latest is None:
        return scheduled_start
    delivered_at = _coerce_aware(latest.sent_at or latest.created_at)
    catchup_floor = scheduled_start - timedelta(days=DIGEST_CATCHUP_MAX_DAYS)
    return max(min(delivered_at, scheduled_start), catchup_floor)


def _event_calendar_subscription(db: Session, user: UserAccount) -> NotificationSubscription | None:
    return (
        db.execute(
            select(NotificationSubscription)
            .where(NotificationSubscription.source_type == "event_calendar")
            .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
            .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )


def _calendar_kinds_for_subscription(subscription: NotificationSubscription | None) -> tuple[str, ...]:
    if subscription is None:
        return CALENDAR_EVENT_KINDS
    try:
        payload = json.loads(subscription.source_payload_json or "{}")
    except Exception:
        payload = {}
    raw_kinds = payload.get("calendar_kinds") if isinstance(payload, dict) else None
    if raw_kinds is None:
        return CALENDAR_EVENT_KINDS
    if not isinstance(raw_kinds, list):
        return CALENDAR_EVENT_KINDS
    selected: list[str] = []
    for kind in raw_kinds:
        key = str(kind)
        if key in CALENDAR_EVENT_KINDS and key not in selected:
            selected.append(key)
    return tuple(selected)


def _calendar_filter_label(kinds: tuple[str, ...]) -> str:
    if not kinds:
        return "None"
    if set(kinds) == set(CALENDAR_EVENT_KINDS):
        return "Economic, Earnings, Dividends, IPOs, Splits"
    return ", ".join(CALENDAR_EVENT_LABELS.get(kind, kind.title()) for kind in kinds)


def _upcoming_calendar_events_for_digest(
    db: Session,
    user: UserAccount,
    *,
    window_end: datetime | None,
) -> tuple[list[dict[str, Any]], str, str | None]:
    if not entitlements_for_user(db, user).has_feature("event_calendar"):
        return [], _calendar_filter_label(CALENDAR_EVENT_KINDS), ""
    subscription = _event_calendar_subscription(db, user)
    if subscription is not None and (not subscription.active or subscription.source_id == "none"):
        return [], "None", ""
    enabled_kinds = _calendar_kinds_for_subscription(subscription)
    if not enabled_kinds:
        return [], "None", ""
    anchor = _coerce_aware(window_end or datetime.now(timezone.utc)).date()
    try:
        result = upcoming_event_calendar_items(
            db,
            user,
            start=anchor,
            end=anchor + timedelta(days=7),
            scope="watchlist",
            limit=CALENDAR_ITEMS_PER_KIND_LIMIT * len(enabled_kinds),
            kinds=enabled_kinds,
            allow_live_fetch=False,
        )
    except Exception:
        return [], _calendar_filter_label(enabled_kinds), "Upcoming calendar coverage is currently unavailable."
    failed_kinds = {error.get("kind") for error in result.errors} & set(enabled_kinds)
    coverage = None
    if failed_kinds:
        labels = _calendar_filter_label(tuple(kind for kind in enabled_kinds if kind in failed_kinds))
        coverage = f"Upcoming calendar coverage is currently unavailable for: {labels}."
        if result.items:
            coverage += " Available dates are shown below."
    return result.items, _calendar_filter_label(enabled_kinds), coverage


def _watchlist_events(
    db: Session,
    watchlist_id: int,
    *,
    since: datetime,
    limit: int,
    user: UserAccount,
    subscription: NotificationSubscription | None,
) -> list[Event]:
    sync_watchlist_content_events(db, watchlist_id)
    event_types = _alert_event_types_for_user(db, user)
    query_limit = max(limit * 4, 100) if _subscription_has_trigger_filters(subscription) else limit
    rows = watchlist_candidate_events(
        db,
        watchlist_id=watchlist_id,
        event_types=event_types,
        since=since,
        strict_since=False,
        descending=True,
        limit=query_limit,
        use_effective_activity=False,
    )
    return [row for row in rows if _watchlist_event_allowed(subscription, row)][:limit]


def _watchlist_events_count(
    db: Session,
    watchlist_id: int,
    *,
    since: datetime,
    user: UserAccount,
    subscription: NotificationSubscription | None,
) -> int:
    event_types = _alert_event_types_for_user(db, user)
    rows = watchlist_candidate_events(
        db,
        watchlist_id=watchlist_id,
        event_types=event_types,
        since=since,
        strict_since=False,
        use_effective_activity=False,
    )
    return sum(1 for row in rows if _watchlist_event_allowed(subscription, row))


def _watchlist_symbols(db: Session, watchlist_id: int) -> list[str]:
    return [
        symbol.upper()
        for symbol in db.execute(
            select(Security.symbol)
            .join(WatchlistItem, WatchlistItem.security_id == Security.id)
            .where(WatchlistItem.watchlist_id == watchlist_id)
            .where(WatchlistItem.target_type == "ticker")
            .where(Security.symbol.is_not(None))
        ).scalars()
        if symbol and symbol.strip()
    ]


def _watchlist_market_news_items(
    db: Session,
    watchlist: Watchlist,
    *,
    since: datetime,
    subscription: NotificationSubscription | None,
) -> list[dict[str, Any]]:
    # Matrix subscribers use persisted Event rows exclusively. Retain this
    # provider fallback only for untouched legacy subscriptions so existing
    # `watchlist_news_enabled` customers are not silently switched off before
    # their next preference save.
    if subscription is None or "alert_delivery_modes" in _subscription_payload(subscription):
        return []
    if not _watchlist_market_news_enabled(subscription):
        return []
    symbols = _watchlist_symbols(db, watchlist.id)
    collected: list[dict[str, Any]] = []
    for symbol in symbols:
        for kind, getter in (("news_article", get_stock_news), ("press_release", get_press_releases)):
            try:
                from app.services.sec_press_releases import selected_press_provider, get_sec_releases
                from app.services.finnhub_research import selected_news_provider
                if kind == 'news_article' and selected_news_provider() == 'finnhub':
                    from app.services.replacement_news import prepared_news
                    payload = prepared_news(symbol=symbol, page=0,
                        limit=WATCHLIST_MARKET_NEWS_PER_SYMBOL_LIMIT, public=True, enqueue_on_miss=False)
                elif kind == 'press_release' and selected_press_provider() == 'sec_edgar':
                    # Digest construction cannot trigger a multi-document SEC
                    # crawl. Undated source links remain in the ticker panel
                    # until a dated canonical alert publisher is validated.
                    payload = get_sec_releases(symbol=symbol, page=0,
                        limit=WATCHLIST_MARKET_NEWS_PER_SYMBOL_LIMIT, prepared_only=True)
                else:
                    payload = getter(symbol=symbol, page=0, limit=WATCHLIST_MARKET_NEWS_PER_SYMBOL_LIMIT)
            except Exception:
                continue
            for row in payload.get("items", []) if isinstance(payload, dict) else []:
                if isinstance(row, dict) and (item := _market_news_item(symbol, kind, row, since=since)):
                    collected.append(item)
    deduped: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in sorted(collected, key=lambda row: str(row.get("sort_timestamp") or ""), reverse=True):
        key = str(item.get("url") or "").lower()
        if key and key not in seen:
            seen.add(key)
            deduped.append(item)
        if len(deduped) >= WATCHLIST_MARKET_NEWS_DISPLAY_LIMIT:
            break
    return deduped


def _watchlist_market_news_enabled(subscription: NotificationSubscription | None) -> bool:
    if subscription is None or not subscription.active:
        return False
    payload = _subscription_payload(subscription)
    return bool(payload.get("watchlist_news_enabled"))


def _subscription_has_trigger_filters(subscription: NotificationSubscription | None) -> bool:
    return subscription is not None and bool(normalize_alert_triggers(_loads_list(subscription.alert_triggers_json)))


def _watchlist_event_allowed(subscription: NotificationSubscription | None, event: Event) -> bool:
    if subscription is None:
        return True
    payload = _loads_dict(event.payload_json)
    categories = categories_for_event(event.event_type, payload)
    if categories and not any(is_delivery_enabled(subscription, category, "daily") for category in categories):
        return False
    return _subscription_allows_any_trigger(subscription, _watchlist_event_triggers(event))


def _watchlist_event_triggers(event: Event) -> set[str]:
    payload = _loads_dict(event.payload_json)
    event_type = (event.event_type or "").strip().lower()
    triggers: set[str] = set()
    if event_type in GOVERNMENT_CONTRACT_ALERT_TYPES:
        triggers.add("government_contract")
    if event_type in INSTITUTIONAL_ALERT_TYPES or event_type == "institutional_activity_change":
        triggers.add("institutional_activity")
    if event_type in PRICE_VOLUME_ALERT_TYPES:
        triggers.add("price_volume")
    if event_type in FUNDAMENTAL_ALERT_TYPES:
        triggers.add("fundamentals")
    if event_type.startswith("congress_trade"):
        triggers.add("congress_activity")
    if event_type.startswith("insider_trade"):
        triggers.add("insider_activity")
    if event_type in {"news", "news_article", "market_news"}:
        triggers.add("news")
    if event_type in {"press_release", "press_releases", "issuer_press_release"}:
        triggers.add("press_releases")
    if _numeric_score(payload.get("smart_score") or payload.get("signal_score") or (round(event.impact_score) if event.impact_score else None)) is not None:
        triggers.add("smart_score_threshold")
    if event.amount_max is not None or event.amount_min is not None:
        triggers.add("large_trade_threshold")
    if payload.get("cross_source") or payload.get("source_count") or payload.get("confirmation_sources"):
        triggers.add("cross_source_confirmation")
    return triggers


def _subscription_allows_any_trigger(subscription: NotificationSubscription, item_triggers: set[str]) -> bool:
    if subscription.source_type == "watchlist" and isinstance(_subscription_payload(subscription).get("alert_delivery_modes"), dict):
        for trigger in item_triggers:
            category = category_for_trigger(trigger)
            if category and is_delivery_enabled(subscription, category, "daily"):
                return True
        # An explicit matrix replaces legacy trigger chips, including Off
        # and intraday-only choices. Never fall through to old preferences.
        return False
    selected = set(normalize_alert_triggers(_loads_list(subscription.alert_triggers_json)))
    if not selected:
        return False
    if selected.intersection(item_triggers):
        return True
    if "government_contract" in item_triggers and "large_trade_threshold" in selected:
        return True
    if "large_trade_threshold" in item_triggers and "government_contract" in selected:
        return True
    return False


def _market_news_item(symbol: str, kind: str, row: dict[str, Any], *, since: datetime) -> dict[str, Any] | None:
    title = _clean_text(row.get("title"))
    url = _clean_text(row.get("url"))
    if not title or not url or not _is_http_url(url):
        return None
    published_at = _parse_provider_datetime(row.get("published_at"))
    if published_at is None or published_at < _coerce_aware(since):
        return None
    image_url = _clean_text(row.get("image_url")) if kind == "news_article" else None
    return {
        "ticker": _normalize_ticker(row.get("symbol") or symbol),
        "kind": kind,
        "label": "News article" if kind == "news_article" else "Press release",
        "title": title,
        "site": _clean_text(row.get("site")) or ("Market news" if kind == "news_article" else "Press release"),
        "published_at": _format_datetime(published_at),
        "sort_timestamp": published_at.isoformat(),
        "url": url,
        "image_url": image_url if image_url and _is_http_url(image_url) else None,
        "summary": _clean_text(row.get("summary")),
    }


def _parse_provider_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _coerce_aware(value)
    if isinstance(value, date):
        return datetime.combine(value, time.min, tzinfo=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        try:
            parsed_date = date.fromisoformat(raw[:10])
        except ValueError:
            return None
        return datetime.combine(parsed_date, time.min, tzinfo=timezone.utc)
    return _coerce_aware(parsed)


def _is_http_url(value: str) -> bool:
    return value.startswith(("https://", "http://"))


def _user_watchlist_symbols(db: Session, user_id: int) -> list[str]:
    rows = (
        db.execute(
            select(Security.symbol)
            .join(WatchlistItem, WatchlistItem.security_id == Security.id)
            .join(Watchlist, Watchlist.id == WatchlistItem.watchlist_id)
            .where(Watchlist.owner_user_id == user_id)
            .where(Security.symbol.is_not(None))
        )
        .scalars()
        .all()
    )
    return sorted({row.strip().upper() for row in rows if row and row.strip()})


def _eligible_users(db: Session, *, limit: int) -> list[UserAccount]:
    # Delivery jobs must not permanently starve users whose IDs fall beyond a
    # global batch cap. Item queries remain bounded per user/source.
    return (
        db.execute(
            select(UserAccount)
            .where(UserAccount.is_suspended == False)  # noqa: E712
            .order_by(UserAccount.id.asc())
        )
        .scalars()
        .all()
    )


def _event_item(event: Event) -> dict[str, Any]:
    payload = _loads_dict(event.payload_json)
    actor = _event_actor(event, payload)
    reported_holdings = payload.get("data_semantics") == "institutional_13f_reported_holdings"
    return {
        "ticker": (event.symbol or "").upper() or "UNKNOWN",
        "event_type": event.event_type.replace("_", " "),
        "actor": actor,
        "trade": _activity_action(event, payload) if reported_holdings or payload.get("sec_verification") else event.trade_type or event.transaction_type or payload.get("action") or "activity",
        "amount": _activity_value(event, payload) if reported_holdings else _amount(event.amount_min, event.amount_max),
        "date": _activity_display_date(event, payload) if reported_holdings or payload.get("sec_verification") or payload.get('source_verification') else _format_date(event.event_date or event.ts),
        "signal_score": _numeric_score(payload.get("smart_score") or payload.get("signal_score") or (round(event.impact_score) if event.impact_score else None)),
    }


def _event_actor(event: Event, payload: dict[str, Any]) -> str:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    if event.event_type == "insider_trade":
        return (
            resolve_insider_name(payload, event_member_name=event.member_name)
            or _clean_text(raw.get("reportingName"))
            or _clean_text(raw.get("insiderName"))
            or "Unresolved insider"
        )
    if event.event_type == "congress_trade":
        return _clean_text(event.member_name) or _clean_text(payload.get("member_name")) or "Unavailable"
    if event.event_type == "government_contract":
        return (
            _clean_text(payload.get("agency"))
            or _clean_text(payload.get("recipient"))
            or _clean_text(payload.get("recipient_name"))
            or _clean_text(payload.get("company"))
            or _clean_text(event.source)
            or "Unavailable"
        )
    return _clean_text(event.member_name) or _clean_text(payload.get("actor")) or _clean_text(event.source) or "Unavailable"


def _signal_activity_sections(db: Session, alerts: list[MonitoringAlert]) -> dict[str, list[dict[str, Any]]]:
    sections: dict[str, list[dict[str, Any]]] = {
        "congress_trades": [],
        "insider_trades": [],
        "government_contracts": [],
        "institutional_activity": [],
    }
    event_ids = sorted({alert.event_id for alert in alerts if alert.event_id})
    if not event_ids:
        return sections
    events = db.execute(select(Event).where(Event.id.in_(event_ids))).scalars().all()
    event_by_id = {event.id: event for event in events}
    seen: set[int] = set()
    for alert in sorted(alerts, key=lambda row: _coerce_aware(row.event_created_at).isoformat() if row.event_created_at else "", reverse=True):
        if alert.event_id in seen:
            continue
        event = event_by_id.get(alert.event_id)
        if event is None:
            continue
        section = _signal_activity_section_key(event.event_type)
        if section is None or len(sections[section]) >= SIGNAL_ACTIVITY_SECTION_LIMIT:
            continue
        item = _activity_item_from_event(event)
        if item:
            item["_from_watchlist"] = alert.source_type == "watchlist"
            sections[section].append(item)
            seen.add(alert.event_id)
    return sections


def _signal_activity_section_key(event_type: str | None) -> str | None:
    normalized = (event_type or "").strip().lower()
    if normalized.startswith("congress_trade"):
        return "congress_trades"
    if normalized.startswith("insider_trade"):
        return "insider_trades"
    if normalized in GOVERNMENT_CONTRACT_ALERT_TYPES:
        return "government_contracts"
    if normalized in INSTITUTIONAL_ALERT_TYPES or normalized == "institutional_activity_change":
        return "institutional_activity"
    return None


def _activity_item_from_event(event: Event) -> dict[str, Any]:
    payload = _loads_dict(event.payload_json)
    return {
        "date": _activity_display_date(event, payload),
        "name": _activity_actor(event, payload),
        "ticker": _normalize_ticker(event.symbol or payload.get("symbol") or payload.get("ticker")),
        "action": _activity_action(event, payload),
        "value": _activity_value(event, payload),
        "trade_price": _activity_trade_price(event, payload),
        "sort_timestamp": _coerce_aware(event.event_date or event.ts).isoformat() if (event.event_date or event.ts) else "",
    }


def _activity_actor(event: Event, payload: dict[str, Any]) -> str:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    normalized_type = (event.event_type or "").strip().lower()
    if normalized_type.startswith("congress_trade"):
        return _clean_text(event.member_name) or _clean_text(payload.get("member_name")) or _clean_text(payload.get("memberName")) or "Unavailable"
    if normalized_type.startswith("insider_trade"):
        return resolve_insider_name(payload, event_member_name=event.member_name) or "Unresolved insider"
    if normalized_type in GOVERNMENT_CONTRACT_ALERT_TYPES:
        return (
            _clean_text(payload.get("department"))
            or _clean_text(payload.get("awarding_agency"))
            or _clean_text(payload.get("awardingAgency"))
            or _clean_text(payload.get("agency"))
            or _clean_text(raw.get("awarding_agency"))
            or _clean_text(raw.get("awardingAgency"))
            or _clean_text(event.source)
            or "Unavailable department"
        )
    if normalized_type in INSTITUTIONAL_ALERT_TYPES or normalized_type == "institutional_activity_change":
        return (
            _clean_text(payload.get("holder_name"))
            or _clean_text(payload.get("holderName"))
            or _clean_text(payload.get("institution_name"))
            or _clean_text(payload.get("institutionName"))
            or _clean_text(event.member_name)
            or _clean_text(raw.get("holder_name"))
            or "Institutional holder"
        )
    return _event_actor(event, payload)


def _activity_action(event: Event, payload: dict[str, Any]) -> str:
    if payload.get("data_semantics") == "institutional_13f_reported_holdings":
        from app.services.monitoring_titles import _institutional_action_label
        return "13F " + _institutional_action_label(event.event_type)
    if event.event_type == "insider_trade" and payload.get("sec_verification"):
        from app.services.monitoring_titles import verified_insider_action
        return verified_insider_action(payload)
    normalized_type = (event.event_type or "").strip().lower()
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    side = normalize_trade_side(
        event.trade_type,
        event.transaction_type,
        payload.get("trade_type"),
        payload.get("tradeType"),
        payload.get("transaction_type"),
        payload.get("transactionType"),
        payload.get("side"),
        raw.get("transaction_type"),
        raw.get("transactionType"),
        raw.get("acquiredDisposedCode"),
    )
    if side:
        return "Buy" if side == "purchase" else "Sell" if side == "sale" else side.title()
    if normalized_type in GOVERNMENT_CONTRACT_ALERT_TYPES:
        return "Award"
    if normalized_type in {"new_institutional_position", "institutional_accumulation", "cluster_accumulation", "contrarian_accumulation", "smart_money_confirmation"}:
        return "Buy"
    if normalized_type in {"major_holder_exit", "institutional_distribution", "major_holder_reduction", "cluster_distribution"}:
        return "Sell"
    return _clean_text(event.trade_type) or _clean_text(event.transaction_type) or event.event_type.replace("_", " ").title()


def _activity_value(event: Event, payload: dict[str, Any]) -> str:
    if payload.get("data_semantics") == "institutional_13f_reported_holdings":
        value = _intish(payload.get("reported_value_usd"))
        if value is None:
            return "--"
        label = "Prior reported holding" if event.event_type == "major_holder_exit" else "Reported holding"
        return f"{label}: ${value:,}"
    if event.event_type == "insider_trade" and payload.get("sec_verification"):
        value = _intish(payload.get("value"))
        return _amount(value, value)
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    amount_min = event.amount_min if event.amount_min is not None else _intish(payload.get("amount_min") or payload.get("amountMin") or payload.get("amount_low") or payload.get("amountLow"))
    amount_max = event.amount_max if event.amount_max is not None else _intish(
        _first_present(
            payload,
            raw,
            keys=(
                "amount_max",
                "amountMax",
                "amount_high",
                "amountHigh",
                "value",
                "value_usd",
                "valueUsd",
                "reported_value_usd",
                "reportedValueUsd",
                "value_delta_usd",
                "valueDeltaUsd",
                "award_amount",
                "awardAmount",
            ),
        )
    )
    return _amount(amount_min, amount_max)


def _activity_trade_price(event: Event, payload: dict[str, Any]) -> str:
    if payload.get("data_semantics") == "institutional_13f_reported_holdings":
        return "--"
    if event.event_type == "insider_trade" and payload.get("sec_verification"):
        # An explicit missing SEC price must not fall back to the retained
        # vendor payload (which may contain an option exercise price).
        value = payload.get("price")
        return "--" if value is None else f"${float(value):,.2f}"
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    value = _first_present(
        payload,
        raw,
        keys=(
            "trade_price",
            "tradePrice",
            "price_per_share",
            "pricePerShare",
            "transaction_price",
            "transactionPrice",
            "transactionPricePerShare",
            "share_price",
            "sharePrice",
        ),
    )
    if value is None and (event.event_type or "").strip().lower().startswith("insider_trade"):
        value = _first_present(payload, raw, keys=("price",))
    if value is None:
        return "--"
    try:
        number = float(str(value).replace("$", "").replace(",", "").strip())
    except (TypeError, ValueError):
        text = str(value).strip()
        return text or "--"
    return f"${number:,.2f}"


def _first_present(*sources: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for source in sources:
        for key in keys:
            value = source.get(key)
            if value not in (None, ""):
                return value
    return None


def _intish(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(float(str(value).replace("$", "").replace(",", "").strip()))
    except (TypeError, ValueError):
        return None


def _monitoring_item(event: ConfirmationMonitoringEvent) -> dict[str, Any]:
    payload = _loads_dict(event.payload_json)
    score = event.score_after
    trigger = _daily_signal_trigger(event.event_type, payload, score, source_type="confirmation_monitoring")
    return {
        "ticker": _normalize_ticker(event.ticker),
        "title": event.title,
        "score_change": _score_change(event.score_before, event.score_after),
        "direction_change": _direction_change(event.direction_before, event.direction_after),
        "timestamp": _format_datetime(event.created_at),
        "sort_timestamp": _coerce_aware(event.created_at).isoformat() if event.created_at else "",
        "reason": event.body or payload.get("event_type") or event.event_type,
        "monitored_through": "Watchlist",
        "monitoring_source_type": "Watchlist",
        "source_type": "confirmation_monitoring",
        "source_id": str(event.watchlist_id),
        "alert_type": event.event_type,
        "trigger": trigger,
        "delivery_triggers": _daily_signal_triggers(event.event_type, payload, score, source_type="confirmation_monitoring"),
    }


def _monitoring_alert_item(alert: MonitoringAlert) -> dict[str, Any]:
    from app.services.event_availability import verified_insider_dates, verified_sec_release_date
    payload = _loads_dict(alert.payload_json)
    score = payload.get("score")
    event_payload = payload.get("event") if isinstance(payload.get("event"), dict) else {}
    source_dates = verified_insider_dates(alert.alert_type, event_payload)
    sec_filed = verified_sec_release_date(alert.alert_type, event_payload)
    if score is None and isinstance(event_payload, dict):
        score = event_payload.get("smart_score") or event_payload.get("confirmation_score")
    trigger = _daily_signal_trigger(alert.alert_type, event_payload or payload, score, source_type=alert.source_type)
    return {
        "ticker": _normalize_ticker(alert.symbol) if alert.symbol else "Unresolved security",
        "title": alert.title,
        "date_context": (f"Traded {_friendly_date(source_dates[0])}; filed {_friendly_date(source_dates[1])}"
                         if source_dates else f'Filed {_friendly_date(sec_filed)}' if sec_filed else None),
        "score_change": f"score {score}" if isinstance(score, (int, float)) else "--",
        "direction_change": str(payload.get("direction") or event_payload.get("direction") or "--"),
        "timestamp": _format_datetime(alert.event_created_at),
        "sort_timestamp": _coerce_aware(alert.event_created_at).isoformat() if alert.event_created_at else "",
        "reason": alert.body or alert.alert_type.replace("_", " "),
        "monitored_through": alert.source_name,
        "monitoring_source_type": "Watchlist" if alert.source_type == "watchlist" else alert.source_type.replace("_", " ").title(),
        "source_type": alert.source_type,
        "source_id": alert.source_id,
        "alert_type": alert.alert_type,
        "trigger": trigger,
        "delivery_triggers": _daily_signal_triggers(alert.alert_type, event_payload or payload, score, source_type=alert.source_type),
    }


def _signal_alert_item(alert: MonitoringAlert) -> dict[str, Any]:
    payload = _loads_dict(alert.payload_json)
    if not _is_signal_monitoring_alert(alert, payload):
        return {}
    score = payload.get("score")
    event_payload = payload.get("event") if isinstance(payload.get("event"), dict) else {}
    saved_screen_event = payload.get("saved_screen_event") if isinstance(payload.get("saved_screen_event"), dict) else {}
    after = saved_screen_event.get("after") if isinstance(saved_screen_event.get("after"), dict) else {}
    if score is None and isinstance(after, dict):
        score = after.get("confirmation_score") or after.get("smart_score")
    if score is None and isinstance(event_payload, dict):
        score = event_payload.get("smart_score") or event_payload.get("confirmation_score") or event_payload.get("signal_score")
    ticker = _normalize_ticker(alert.symbol or saved_screen_event.get("ticker") or event_payload.get("symbol"))
    is_custom_alert = alert.alert_type == "custom_alert"
    direction = _normalize_direction(
        (after.get("direction") if isinstance(after, dict) else None)
        or payload.get("direction")
        or event_payload.get("direction")
    )
    why_notable = _clean_text(alert.title) or _clean_text(alert.body) or alert.alert_type.replace("_", " ")
    if is_custom_alert:
        from app.services.price_alert_reference import price_observation_timing
        timing = price_observation_timing(payload.get("price_observation"))
        if timing:
            why_notable += " " + timing
    source_stack = _signal_source_label(
        source_type=alert.source_type,
        source_name=alert.source_name,
        direction=direction,
        fallback=_clean_text(payload.get("source_stack")),
    )
    if is_custom_alert:
        source_stack = str(payload.get("rule_name") or "Custom Alert Rule")
    delivery_payload = event_payload or payload
    from app.services.event_availability import verified_sec_release_date
    sec_filed = verified_sec_release_date(alert.alert_type, delivery_payload)
    trigger = _daily_signal_trigger(alert.alert_type, delivery_payload, score, source_type=alert.source_type)
    return {
        "ticker": ticker,
        "company_name": _clean_text(payload.get("company_name")) or _clean_text(event_payload.get("company_name")) or _clean_text(after.get("company_name")),
        "signal_score": _numeric_score(score),
        "direction": direction if not is_custom_alert else "neutral",
        "why_notable": why_notable,
        "source_stack": source_stack,
        "cautions": "Review source context before acting.",
        "date": f'Filed {_friendly_date(sec_filed)}' if sec_filed else _format_date(alert.event_created_at),
        "date_kind": 'sec_filing' if sec_filed else 'published',
        "latest_event_date": _format_date(alert.event_created_at),
        "sort_timestamp": _coerce_aware(alert.event_created_at).isoformat() if alert.event_created_at else "",
        "href": f"{_frontend_base_url()}/watchlists/{alert.source_id}" if is_custom_alert and alert.source_id else _signal_url(ticker),
        "source_type": alert.source_type,
        "source_id": alert.source_id,
        "alert_type": alert.alert_type,
        "trigger": trigger,
        "delivery_triggers": _daily_signal_triggers(alert.alert_type, delivery_payload, score, source_type=alert.source_type),
        "custom_delivery": payload.get("delivery"),
        "watchlist_boost": alert.source_type == "watchlist",
        "canonical_activity_event": bool(event_payload),
        "monitoring_alert_id": alert.id,
        "canonical_event_id": alert.event_id,
        "content_url": event_payload.get("url") or payload.get("url"),
    }


def _confirmation_signal_item(event: ConfirmationMonitoringEvent) -> dict[str, Any]:
    payload = _loads_dict(event.payload_json)
    score = event.score_after
    ticker = _normalize_ticker(event.ticker)
    trigger = _daily_signal_trigger(event.event_type, payload, score, source_type="confirmation_monitoring")
    return {
        "ticker": ticker,
        "company_name": None,
        "signal_score": _numeric_score(score),
        "direction": _normalize_direction(event.direction_after),
        "why_notable": _confirmation_signal_reason(event),
        "source_stack": "Watchlist",
        "cautions": "Review source context before acting.",
        "date": _format_date(event.created_at),
        "latest_event_date": _format_date(event.created_at),
        "sort_timestamp": _coerce_aware(event.created_at).isoformat() if event.created_at else "",
        "href": _signal_url(ticker),
        "source_type": "confirmation_monitoring",
        "source_id": str(event.watchlist_id) if event.watchlist_id is not None else None,
        "alert_type": event.event_type,
        "trigger": trigger,
        "delivery_triggers": _daily_signal_triggers(event.event_type, payload, score, source_type="confirmation_monitoring"),
        "watchlist_boost": event.watchlist_id is not None,
    }


def _confirmation_signal_reason(event: ConfirmationMonitoringEvent) -> str:
    score = _score_change(event.score_before, event.score_after)
    direction = _direction_change(event.direction_before, event.direction_after)
    source_count = _score_change(event.source_count_before, event.source_count_after)
    body = _clean_text(event.body)
    title = _clean_text(event.title) or event.event_type.replace("_", " ")
    parts = [title, f"Score {score}", f"direction {direction}", f"sources {source_count}"]
    if body and body.lower() not in title.lower():
        parts.append(body)
    return "; ".join(parts)


def _confirmation_screen_label(direction: Any) -> str:
    normalized = _normalize_direction(direction)
    if normalized in {"bullish", "bearish"}:
        return f"{normalized.title()} confirmation screen"
    return "Confirmation screen"


def _signal_source_label(*, source_type: str, source_name: str | None, direction: Any, fallback: str | None) -> str:
    if source_type == "saved_screen":
        if fallback and fallback.strip().lower() not in {"confirmation monitoring", "saved screen", "screen"}:
            return fallback
        name = _clean_text(source_name) or fallback
        if name:
            if "screen" in name.lower():
                return name
            if "confirmation" in name.lower():
                return f"{name} screen"
        return _confirmation_screen_label(direction)
    return fallback or _clean_text(source_name) or source_type.replace("_", " ")


def _signal_monitoring_alerts(
    db: Session,
    user: UserAccount,
    *,
    since: datetime,
    before: datetime,
    limit: int | None,
) -> list[MonitoringAlert]:
    signal_types = (
        "signal",
        "score_change",
        "new_multi_source_confirmation",
        "confirmation_upgraded",
        "direction_flipped",
        *SOURCE_MONITORING_ALERT_TYPES,
        "smart_score_threshold",
        "cross_source_confirmation",
        "custom_alert",
    )
    event_window = and_(
        MonitoringAlert.event_created_at >= since,
        MonitoringAlert.event_created_at < before,
    )
    # Date-only Congress and similar source events are timestamped at UTC
    # midnight for their displayed event date. Deliver them when Walnut first
    # creates the alert; otherwise a Pacific-time window can discard an event
    # that was discovered after the prior digest already ran.
    activity_discovery_window = and_(
        MonitoringAlert.alert_type.in_(ACTIVITY_SECTION_ALERT_TYPES),
        MonitoringAlert.created_at >= since,
        MonitoringAlert.created_at < before,
    )
    query = (
        select(MonitoringAlert)
        .where(MonitoringAlert.user_id == user.id)
        .where(MonitoringAlert.dismissed_at.is_(None))
        .where(or_(event_window, activity_discovery_window))
        .where(or_(MonitoringAlert.source_type == "saved_screen", MonitoringAlert.alert_type.in_(signal_types)))
        .order_by(MonitoringAlert.event_created_at.desc(), MonitoringAlert.id.desc())
    )
    if limit is not None:
        query = query.limit(max(int(limit), 1))
    return (
        db.execute(_exclude_institutional_alerts_for_user(db, user, query))
        .scalars()
        .all()
    )


def _materialize_daily_watchlist_alerts(db: Session, user: UserAccount, since: datetime) -> None:
    subscriptions = (
        db.execute(
            select(NotificationSubscription)
            .where(func.lower(NotificationSubscription.email) == normalize_email(user.email))
            .where(NotificationSubscription.source_type == "watchlist")
            .where(NotificationSubscription.active == True)  # noqa: E712
        )
        .scalars()
        .all()
    )
    for subscription in subscriptions:
        if not _subscription_daily_digest_enabled(subscription):
            continue
        watchlist_id = _int_value(subscription.source_id)
        watchlist = db.get(Watchlist, watchlist_id) if watchlist_id is not None else None
        if watchlist is None or watchlist.owner_user_id != user.id:
            continue
        refresh_watchlist_alerts(db, user_id=user.id, watchlist=watchlist, since=since, discovery_window=True)


def _user_can_view_institutional_activity(db: Session, user: UserAccount) -> bool:
    return entitlements_for_user(db, user).has_feature("institutional_feed")


def _alert_event_types_for_user(db: Session, user: UserAccount) -> tuple[str, ...]:
    if _user_can_view_institutional_activity(db, user):
        return ALERT_EVENT_TYPES
    return tuple(event_type for event_type in ALERT_EVENT_TYPES if event_type not in INSTITUTIONAL_ALERT_TYPES)


def _exclude_institutional_alerts_for_user(db: Session, user: UserAccount, query):
    if _user_can_view_institutional_activity(db, user):
        return query
    return query.where(MonitoringAlert.alert_type.notin_(INSTITUTIONAL_ALERT_TYPES))


def _signal_confirmation_events(
    db: Session,
    user: UserAccount,
    *,
    since: datetime,
    before: datetime,
    watchlist: Watchlist | None,
    limit: int | None,
) -> list[ConfirmationMonitoringEvent]:
    query = (
        select(ConfirmationMonitoringEvent)
        .where(ConfirmationMonitoringEvent.user_id == user.id)
        .where(ConfirmationMonitoringEvent.created_at >= since)
        .where(ConfirmationMonitoringEvent.created_at < before)
        .order_by(ConfirmationMonitoringEvent.created_at.desc(), ConfirmationMonitoringEvent.id.desc())
    )
    if limit is not None:
        query = query.limit(max(int(limit), 1))
    if watchlist is not None:
        query = query.where(ConfirmationMonitoringEvent.watchlist_id == watchlist.id)
    if not _user_can_view_institutional_activity(db, user):
        query = query.where(ConfirmationMonitoringEvent.event_type.notin_(INSTITUTIONAL_ALERT_TYPES))
    return db.execute(query).scalars().all()


def _is_signal_monitoring_alert(alert: MonitoringAlert, payload: dict[str, Any]) -> bool:
    if alert.source_type == "saved_screen":
        return True
    if alert.alert_type in {
        "signal",
        "score_change",
        "new_multi_source_confirmation",
        "confirmation_upgraded",
        "direction_flipped",
        *SOURCE_MONITORING_ALERT_TYPES,
        "smart_score_threshold",
        "cross_source_confirmation",
        "custom_alert",
    }:
        return True
    return bool(payload.get("saved_screen_event"))


def _apply_daily_signal_subscription_preferences(db: Session, user: UserAccount, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    subscriptions: dict[str, NotificationSubscription | None] = {}
    filtered: list[dict[str, Any]] = []
    for item in items:
        source_type = str(item.get("source_type") or "")
        if source_type not in {"watchlist", "confirmation_monitoring"}:
            filtered.append(item)
            continue
        source_id = str(item.get("source_id") or "").strip()
        if not source_id:
            filtered.append(item)
            continue
        if source_id not in subscriptions:
            watchlist_id = _int_value(source_id)
            watchlist = db.get(Watchlist, watchlist_id) if watchlist_id is not None else None
            subscriptions[source_id] = _watchlist_subscription(db, user, watchlist) if watchlist is not None else None
        subscription = subscriptions[source_id]
        if subscription is None:
            continue
        if not subscription.active or not _subscription_daily_digest_enabled(subscription):
            continue
        if item.get("alert_type") == "custom_alert":
            if item.get("custom_delivery") in {"daily", "both"}:
                filtered.append(item)
            continue
        if source_type == "confirmation_monitoring":
            source_name = _clean_text(subscription.source_name) or "Watchlist"
            item["source_stack"] = source_name
            item["href"] = f"{_frontend_base_url()}/watchlists/{source_id}"
            item["watchlist_boost"] = True
        triggers = _item_delivery_triggers(item)
        if _subscription_allows_any_trigger(subscription, triggers):
            filtered.append(item)
    return filtered


def _apply_monitoring_subscription_preferences(items: list[dict[str, Any]], subscription: NotificationSubscription | None) -> list[dict[str, Any]]:
    if subscription is None:
        return []
    if not subscription.active or not _subscription_daily_digest_enabled(subscription):
        return []
    filtered: list[dict[str, Any]] = []
    for item in items:
        if _subscription_allows_any_trigger(subscription, _item_delivery_triggers(item)):
            filtered.append(item)
    return filtered


def _item_delivery_triggers(item: dict[str, Any]) -> set[str]:
    values = item.get("delivery_triggers")
    if isinstance(values, (list, tuple, set)):
        return {str(value).strip() for value in values if str(value).strip()}
    trigger = str(item.get("trigger") or "").strip()
    return {trigger} if trigger else set()


def _daily_signal_trigger(alert_type: str, payload: dict[str, Any], score: Any, *, source_type: str | None = None) -> str | None:
    normalized = (alert_type or "").strip().lower()
    if normalized == "custom_alert":
        return "custom_alert"
    if source_type == "saved_screen" and normalized == "entered_screen":
        return "saved_screen_entry"
    if normalized in {"entered_bullish_monitor", "entered_bearish_monitor", "exited_bullish_monitor", "exited_bearish_monitor"}:
        return "monitor_state"
    if source_type == "confirmation_monitoring" and normalized == "direction_flipped":
        return "monitor_state"
    if normalized in PRICE_VOLUME_ALERT_TYPES:
        return "price_volume"
    if normalized in FUNDAMENTAL_ALERT_TYPES:
        return "fundamentals"
    if normalized in GOVERNMENT_CONTRACT_ALERT_TYPES:
        return "government_contract"
    if normalized in INSTITUTIONAL_ALERT_TYPES or normalized == "institutional_activity_change":
        return "institutional_activity"
    if normalized.startswith("congress_trade"):
        return "congress_activity"
    if normalized.startswith("insider_trade"):
        return "insider_activity"
    if normalized in {"large_trade", "large_trade_contract", "large_trade_threshold"} or payload.get("large_trade"):
        return "large_trade_threshold"
    if normalized in {"news", "news_article", "market_news"}:
        return "news"
    if normalized in {"press_release", "press_releases", "issuer_press_release"}:
        return "press_releases"
    if normalized in {"cross_source_confirmation", "new_multi_source_confirmation"} or payload.get("cross_source") or payload.get("source_count"):
        return "cross_source_confirmation"
    if _numeric_score(score) is not None:
        return "smart_score_threshold"
    return None


def _daily_signal_triggers(alert_type: str, payload: dict[str, Any], score: Any, *, source_type: str | None = None) -> list[str]:
    """Return every matrix trigger an event can legitimately satisfy.

    A congress item can also be a cross-source confirmation, for example. The
    matrix should include it when either matching daily category is enabled.
    """
    triggers: list[str] = []
    primary = _daily_signal_trigger(alert_type, payload, score, source_type=source_type)
    if primary:
        triggers.append(primary)
    normalized = (alert_type or "").strip().lower()
    if normalized in {"cross_source_confirmation", "new_multi_source_confirmation"} or payload.get("cross_source") or payload.get("source_count") or payload.get("confirmation_sources"):
        triggers.append("cross_source_confirmation")
    if normalized in {"large_trade", "large_trade_contract", "large_trade_threshold"} or payload.get("large_trade"):
        triggers.append("large_trade_threshold")
    return list(dict.fromkeys(triggers))


def _qualify_signal_items(raw_items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    candidates = [item for item in raw_items if item]
    qualified: list[dict[str, Any]] = []
    excluded_reasons: dict[str, int] = {}
    seen_identities: set[tuple[str, ...]] = set()

    # A ticker/category can be discovered by both a saved screen and a
    # watchlist. Prefer the explicitly watched source for that overlap.
    for item in sorted(candidates, key=lambda value: (1 if value.get("watchlist_boost") else 0, *_signal_rank_key(value)), reverse=True):
        reason = _signal_exclusion_reason(item)
        identities = _signal_item_identities(item)
        if reason is None and identities.intersection(seen_identities):
            # Retain both aliases when a duplicate bridges a provider URL
            # and an event ID used by another watchlist copy.
            seen_identities.update(identities)
            reason = "duplicate"
        if reason is not None:
            excluded_reasons[reason] = excluded_reasons.get(reason, 0) + 1
            continue
        seen_identities.update(identities)
        qualified.append(item)

    return qualified, {
        "candidate_count": len(candidates),
        "qualified_count": len(qualified),
        "excluded_count": len(candidates) - len(qualified),
        "excluded_reasons": excluded_reasons,
    }


def _signal_item_identities(item: dict[str, Any]) -> set[tuple[str, ...]]:
    category = _signal_item_category(item)
    ticker = str(item.get("ticker") or "")
    if category not in SIGNAL_CONTENT_CATEGORIES:
        return {(category, ticker)}
    # Distinct articles about one ticker are not duplicate monitoring signals.
    # Event IDs preserve overlap across watchlists; canonical URLs reconcile
    # retained old-provider rows without folding case-sensitive URL paths.
    from app.services.finnhub_research import canonical_news_url
    identities: set[tuple[str, ...]] = set()
    if item.get("canonical_event_id") is not None:
        identities.add((category, ticker, "event", str(item["canonical_event_id"])))
    url = canonical_news_url(item.get("content_url"))
    if url:
        identities.add((category, ticker, "url", url))
    if not identities:
        title = " ".join(str(item.get("why_notable") or "").split()).casefold()
        identities.add((category, ticker, "legacy_title", title, str(item.get("latest_event_date") or "")))
    return identities


def _limit_signal_items_per_category(items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Cap noisy content categories without dropping monitoring changes."""
    selected: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    for item in sorted(items, key=_signal_rank_key, reverse=True):
        category = _signal_item_category(item)
        if category in SIGNAL_CONTENT_CATEGORIES and counts.get(category, 0) >= SIGNAL_CONTENT_ITEMS_PER_CATEGORY_LIMIT:
            continue
        counts[category] = counts.get(category, 0) + 1
        selected.append(item)
    return selected, max(len(items) - len(selected), 0)


def _signal_item_category(item: dict[str, Any]) -> str:
    alert_type = str(item.get("alert_type") or "").strip().lower()
    primary_trigger = str(item.get("trigger") or "").strip()
    primary_category = category_for_trigger(primary_trigger, alert_type)
    if primary_category:
        return primary_category
    for trigger in _item_delivery_triggers(item):
        category = category_for_trigger(trigger, alert_type)
        if category:
            return category
    return alert_type or "other_monitoring"


def _signal_source_bucket(item: dict[str, Any]) -> str:
    """Combine watchlist confirmation rows and watchlist alerts into one source."""
    source_type = str(item.get("source_type") or "monitoring").strip().lower()
    source_id = str(item.get("source_id") or "").strip()
    if source_type in {"watchlist", "confirmation_monitoring"}:
        return f"watchlist:{source_id or 'default'}"
    if source_type == "saved_screen":
        return f"saved_screen:{source_id or 'default'}"
    return f"{source_type}:{source_id or 'default'}"


def _signal_exclusion_reason(item: dict[str, Any]) -> str | None:
    ticker = str(item.get("ticker") or "").strip().upper()
    if not ticker or ticker == "UNKNOWN":
        return "missing_ticker"
    if _is_internal_refresh_signal(item):
        return "internal_refresh_event"
    if item.get("canonical_activity_event") and str(item.get("alert_type") or "").strip().lower() in {
        "congress_trade",
        "congress_trade_new",
        "insider_trade",
        "insider_trade_new",
        *GOVERNMENT_CONTRACT_ALERT_TYPES,
        *INSTITUTIONAL_ALERT_TYPES,
    }:
        return "activity_section_only"
    is_custom_alert = str(item.get("alert_type") or "").strip().lower() == "custom_alert"
    if _numeric_score(item.get("signal_score")) is None and not _is_source_monitoring_item(item) and not is_custom_alert:
        return "missing_score"
    if str(item.get("direction") or "").lower() not in SIGNAL_ALLOWED_DIRECTIONS and not _is_source_monitoring_item(item) and not is_custom_alert:
        return "missing_direction"
    if not _clean_text(item.get("why_notable")):
        return "missing_reason"
    if not _clean_text(item.get("source_stack")):
        return "missing_source"
    if not _clean_text(item.get("href")):
        return "unresolved_security"
    return None


def _is_source_monitoring_item(item: dict[str, Any]) -> bool:
    # Concrete activity and source-change events remain useful without a
    # numeric score/direction. Threshold-style signals must still carry the
    # values their titles claim were crossed.
    return str(item.get("alert_type") or "").strip().lower() in {
        "congress_trade",
        "congress_trade_new",
        "insider_trade",
        "insider_trade_new",
        *GOVERNMENT_CONTRACT_ALERT_TYPES,
        *INSTITUTIONAL_ALERT_TYPES,
        *PRICE_VOLUME_ALERT_TYPES,
        *FUNDAMENTAL_ALERT_TYPES,
        "news",
        "news_article",
        "market_news",
        "press_release",
        "press_releases",
        "issuer_press_release",
        "large_trade",
        "large_trade_contract",
        "large_trade_threshold",
    }


def _activity_display_date(event: Event, payload: dict[str, Any]) -> str:
    from app.services.event_availability import verified_sec_release_date
    sec_filed = verified_sec_release_date(event.event_type, payload)
    if sec_filed:
        return f'Filed {_friendly_date(sec_filed)}'
    from app.services.event_availability import verified_insider_dates
    insider_dates = verified_insider_dates(event.event_type, payload)
    if insider_dates:
        traded, filed = insider_dates
        return f"Traded {_friendly_date(traded)}; filed {_friendly_date(filed)}"
    normalized_type = (event.event_type or "").strip().lower()
    if normalized_type.startswith("congress_trade"):
        date_keys = ("filing_date", "report_date", "filingDate", "reportDate")
    elif normalized_type.startswith("insider_trade"):
        date_keys = ("filing_date", "filingDate")
    elif normalized_type in GOVERNMENT_CONTRACT_ALERT_TYPES:
        date_keys = ("award_date", "awardDate")
    else:
        date_keys = ("report_date", "filing_date", "reportDate", "filingDate")
    for key in date_keys:
        raw_value = payload.get(key)
        if raw_value is None:
            continue
        try:
            return _friendly_date(date.fromisoformat(str(raw_value).strip()[:10]))
        except (TypeError, ValueError):
            continue
    return _format_date(event.event_date or event.ts)


def _is_internal_refresh_signal(item: dict[str, Any]) -> bool:
    text = " ".join(
        str(item.get(key) or "").lower()
        for key in ("why_notable", "alert_type", "source_type")
    )
    if "saved_screen" not in text and "screen" not in text:
        return False
    return any(token in text for token in SIGNAL_REFRESH_TOKENS)


def _signal_rank_key(item: dict[str, Any]) -> tuple[float, int, int, str]:
    score = float(_numeric_score(item.get("signal_score")) or -1)
    source = str(item.get("source_stack") or "").lower()
    cross_source_boost = 1 if any(token in source for token in ("multi", "cross", "+", "insiders", "volume")) else 0
    watchlist_boost = 1 if item.get("watchlist_boost") else 0
    return (score, watchlist_boost, cross_source_boost, str(item.get("sort_timestamp") or ""))


def _attach_company_names(db: Session, items: list[dict[str, Any]]) -> None:
    missing = sorted({str(item.get("ticker") or "") for item in items if item.get("ticker") and not item.get("company_name")})
    if not missing:
        return
    securities = db.execute(select(Security).where(func.upper(Security.symbol).in_(missing))).scalars().all()
    names = {security.symbol.upper(): security.name for security in securities if security.symbol and security.name}
    for item in items:
        ticker = str(item.get("ticker") or "").upper()
        item["company_name"] = item.get("company_name") or names.get(ticker)


def _attach_calendar_company_names(db: Session, items: list[dict[str, Any]]) -> None:
    missing = sorted(
        {
            str(item.get("symbol") or "").upper()
            for item in items
            if str(item.get("kind") or "").lower() == "ipo" and item.get("symbol") and not _clean_text(item.get("company"))
        }
    )
    if not missing:
        return
    securities = db.execute(select(Security).where(func.upper(Security.symbol).in_(missing))).scalars().all()
    names = {security.symbol.upper(): security.name for security in securities if security.symbol and security.name}
    for item in items:
        ticker = str(item.get("symbol") or "").upper()
        if str(item.get("kind") or "").lower() == "ipo" and ticker:
            item["company"] = item.get("company") or names.get(ticker)


def _qualify_monitoring_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    qualified: list[dict[str, Any]] = []
    for item in items:
        ticker = str(item.get("ticker") or "").strip().upper()
        title = _clean_text(item.get("title"))
        if not ticker or ticker == "UNKNOWN" or not title:
            continue
        if ticker == "UNRESOLVED SECURITY" and not _clean_text(item.get("reason")):
            continue
        qualified.append(item)
    return qualified


def _watchlist_items_text(items: list[dict[str, Any]], *, total_count: int | None = None) -> str:
    if not items:
        return "No new matching items."
    display_items = items[:WATCHLIST_DISPLAY_LIMIT]
    has_score = _has_any_score(display_items)
    suffix = _showing_summary_text(len(display_items), total_count if total_count is not None else len(items))
    lines = []
    for item in display_items:
        score = f" | score {_score_display(item.get('signal_score'), missing='--')}" if has_score else ""
        lines.append(
            f"- {item['ticker']} {item['event_type']} | {item['actor']} | {item['trade']} | {item['amount']} | {item['date']}{score}"
        )
    if suffix:
        lines.append(suffix)
    return "\n".join(lines)


def _watchlist_items_html(items: list[dict[str, Any]], *, total_count: int | None = None) -> str:
    if not items:
        return _empty_state_card("No watchlist activity in this window.")
    display_items = items[:WATCHLIST_DISPLAY_LIMIT]
    has_score = _has_any_score(display_items)
    headers = ["Ticker", "Event", "Actor", "Amount"]
    if has_score:
        headers.append("Score")
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['event_type']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['actor']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['amount']))}</td>"
        + (
            f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{_score_display(item.get('signal_score'), missing='&mdash;')}</td>"
            if has_score
            else ""
        )
        + "</tr>"
        for item in display_items
    )
    summary = _showing_summary_html(len(display_items), total_count if total_count is not None else len(items))
    return _table(headers, rows) + summary


def _watchlist_market_news_text(items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    lines = ["Watchlist news and press releases"]
    for item in items[:WATCHLIST_MARKET_NEWS_DISPLAY_LIMIT]:
        lines.append(
            f"- {item['ticker']} {item['label']}: {item['title']} | {item['site']} | {item['published_at']} | {item['url']}"
        )
    return "\n".join(lines)


def _watchlist_market_news_html(items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    article_cards = "".join(_market_news_article_card(item) for item in items if item.get("kind") == "news_article")
    release_rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;white-space:nowrap;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\"><a href=\"{html_escape(str(item['url']), quote=True)}\" style=\"color:#0f766e;font-weight:700;text-decoration:none;\">{html_escape(str(item['title']))}</a></td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#64748b;white-space:nowrap;\">{html_escape(str(item['published_at']))}</td>"
        "</tr>"
        for item in items
        if item.get("kind") == "press_release"
    )
    article_section = (
        "<div style=\"margin-top:22px;font-family:Arial,Helvetica,sans-serif;\">"
        "<h3 style=\"margin:0 0 10px 0;font-size:16px;line-height:22px;color:#0f172a;\">Watchlist news articles</h3>"
        f"{article_cards}"
        "</div>"
        if article_cards
        else ""
    )
    release_section = (
        "<div style=\"margin-top:22px;font-family:Arial,Helvetica,sans-serif;\">"
        "<h3 style=\"margin:0 0 10px 0;font-size:16px;line-height:22px;color:#0f172a;\">Watchlist press releases</h3>"
        f"{_table(['Ticker', 'Release', 'Published'], release_rows)}"
        "</div>"
        if release_rows
        else ""
    )
    return article_section + release_section


def _market_news_article_card(item: dict[str, Any]) -> str:
    image_url = _clean_text(item.get("image_url"))
    image_cell = (
        "<td width=\"118\" valign=\"top\" style=\"padding-right:12px;\">"
        f"<img src=\"{html_escape(image_url, quote=True)}\" width=\"118\" height=\"72\" alt=\"\" "
        "style=\"display:block;width:118px;height:72px;object-fit:cover;border-radius:6px;border:1px solid #dbe6ea;\" />"
        "</td>"
        if image_url
        else ""
    )
    summary = _clean_text(item.get("summary"))
    summary_html = (
        f"<div style=\"margin-top:5px;font-size:13px;line-height:19px;color:#475569;\">{html_escape(summary)}</div>"
        if summary
        else ""
    )
    return (
        "<table role=\"presentation\" width=\"100%\" cellspacing=\"0\" cellpadding=\"0\" "
        "style=\"margin:10px 0 0 0;border-collapse:separate;border:1px solid #dbe6ea;border-radius:7px;background:#ffffff;\">"
        "<tr>"
        f"<td style=\"padding:12px;\">"
        "<table role=\"presentation\" width=\"100%\" cellspacing=\"0\" cellpadding=\"0\"><tr>"
        f"{image_cell}"
        "<td valign=\"top\">"
        f"<div style=\"font-size:12px;line-height:16px;color:#64748b;font-weight:700;\">{html_escape(str(item['ticker']))} - {html_escape(str(item['site']))} - {html_escape(str(item['published_at']))}</div>"
        f"<a href=\"{html_escape(str(item['url']), quote=True)}\" style=\"display:block;margin-top:4px;color:#0f766e;font-size:15px;line-height:21px;font-weight:700;text-decoration:none;\">{html_escape(str(item['title']))}</a>"
        f"{summary_html}"
        "</td></tr></table>"
        "</td>"
        "</tr></table>"
    )


def _monitoring_items_text(items: list[dict[str, Any]]) -> str:
    if not items:
        return "No monitoring changes."
    return "\n".join(
        f"- {item['ticker']}: {item['title']} | score {item['score_change']} | direction {item['direction_change']} | {item['reason']} | monitored through {item.get('monitored_through', '--')} | {item['timestamp']}"
        for item in items
    )


def _monitoring_items_html(items: list[dict[str, Any]]) -> str:
    if not items:
        return _empty_state_card("No monitoring changes in this window.")
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['title']))}"
        + (f"<br><span style=\"color:#64748b;font-size:11px;\">{html_escape(str(item['date_context']))}</span>"
           if item.get('date_context') else "") + "</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['score_change']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['direction_change']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item.get('monitored_through', '--')))}<br><span style=\"color:#64748b;font-size:11px;\">{html_escape(str(item.get('alert_type', ''))).replace('_', ' ')}</span></td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;white-space:nowrap;\">{html_escape(str(item['timestamp']))}</td>"
        "</tr>"
        for item in items
    )
    return _table(["Ticker", "What changed", "Score", "Direction", "Monitored through", "Time"], rows)


def _signal_items_text(items: list[dict[str, Any]]) -> str:
    if not items:
        return "No qualified monitoring candidates in this window."
    return "\n".join(
        f"- {item['ticker']}: score {_score_display(item.get('signal_score'))} | {item['direction']} | {item['why_notable']} | {item['source_stack']} | {item['date']} | {item['href']}"
        for item in items
        if item
    )


def _signal_items_html(items: list[dict[str, Any]]) -> str:
    if not items:
        return _empty_state_card("No qualified monitoring candidates in this window.")
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{_score_display(item.get('signal_score'))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['direction']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['why_notable']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['source_stack']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\"><a href=\"{html_escape(str(item['href']))}\" style=\"color:#0f766e;font-weight:700;text-decoration:none;\">View</a></td>"
        "</tr>"
        for item in items
        if item
    )
    return _table(["Ticker", "Score", "Direction", "Why", "Source", "Link"], rows)


def _signal_lead_text(item: dict[str, Any]) -> str:
    if not item:
        return ""
    return (
        f"Top scored candidate: {item['ticker']} | score {_score_display(item.get('signal_score'))} | "
        f"{item['direction']} | {item['why_notable']} | {item['source_stack']}"
    )


def _signal_lead_html(item: dict[str, Any]) -> str:
    if not item:
        return ""
    return walnut_metric_card(
        [
            ("Ticker", html_escape(str(item["ticker"]))),
            ("Signal score", html_escape(_score_display(item.get("signal_score")))),
            ("Direction", html_escape(str(item["direction"]))),
            ("Why notable", html_escape(str(item["why_notable"]))),
            ("Source stack", html_escape(str(item["source_stack"]))),
        ]
    )


def _signal_content_title(item: dict[str, Any]) -> str:
    title = str(item.get("why_notable") or "").strip()
    ticker = str(item.get("ticker") or "").strip()
    label = "News" if _signal_item_category(item) == "news" else "Press release"
    prefix = f"{ticker} - {label} - "
    return title[len(prefix):].strip() if title.lower().startswith(prefix.lower()) else title


def _signal_content_items_text(title: str, items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    return "\n".join(
        [title]
        + [
            f"- {item['ticker']} | {_signal_content_title(item)} | {item['source_stack']} | {item['date']} | {item['href']}"
            for item in items
        ]
    )


def _signal_content_items_html(title: str, items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(_signal_content_title(item))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['source_stack']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#64748b;white-space:nowrap;\">{html_escape(str(item['date']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;\"><a href=\"{html_escape(str(item['href']), quote=True)}\" style=\"color:#0f766e;font-weight:700;text-decoration:none;\">View</a></td>"
        "</tr>"
        for item in items
    )
    return (
        "<div style=\"margin-top:22px;font-family:Arial,Helvetica,sans-serif;\">"
        f"<h3 style=\"margin:0 0 10px 0;font-size:16px;line-height:22px;color:#0f172a;\">{html_escape(title)}</h3>"
        f"{_table(['Ticker', 'Headline', 'Source', 'Date' if any(i.get('date_kind') == 'sec_filing' for i in items) else 'Published', 'Link'], rows)}"
        "</div>"
    )


def _activity_items_text(title: str, items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    lines = [title]
    for item in items[:SIGNAL_ACTIVITY_SECTION_LIMIT]:
        price = f" | trade price {item['trade_price']}" if item.get("trade_price") and item.get("trade_price") != "--" else ""
        lines.append(
            f"- {item['date']} | {item['name']} | {item['ticker']} | {item['action']} | {item['value']}{price}"
        )
    return "\n".join(lines)


def _activity_items_html(title: str, items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;white-space:nowrap;\">{html_escape(str(item['date']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['name']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item['ticker']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item['action']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;white-space:nowrap;\">{html_escape(str(item['value']))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;white-space:nowrap;\">{html_escape(str(item['trade_price']))}</td>"
        "</tr>"
        for item in items[:SIGNAL_ACTIVITY_SECTION_LIMIT]
    )
    return (
        "<div style=\"margin-top:22px;font-family:Arial,Helvetica,sans-serif;\">"
        f"<h3 style=\"margin:0 0 10px 0;font-size:16px;line-height:22px;color:#0f172a;\">{html_escape(title)}</h3>"
        f"{_table(['Date', 'Name', 'Ticker', 'Action', 'Value', 'Trade price'], rows)}"
        "</div>"
    )


def _calendar_items_text(items: list[dict[str, Any]], *, coverage_message: str | None = None) -> str:
    if coverage_message == "":
        return ""
    if not items:
        return coverage_message or "No upcoming watchlist calendar dates in the next week."
    lines = [coverage_message, "Upcoming calendar dates"] if coverage_message else ["Upcoming calendar dates"]
    for item in items[:12]:
        symbol = str(item.get("symbol") or item.get("country") or "Market")
        title = str(item.get("title") or item.get("kind") or "Calendar event")
        subtitle = _calendar_detail(item)
        suffix = f" | {subtitle}" if subtitle else ""
        lines.append(f"- {item.get('date')}: {symbol} | {title}{suffix}")
    return "\n".join(lines)


def _calendar_items_html(items: list[dict[str, Any]], *, coverage_message: str | None = None) -> str:
    if coverage_message == "":
        return ""
    if not items:
        return _empty_state_card(coverage_message or "No upcoming watchlist calendar dates in the next week.")
    rows = "".join(
        "<tr>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;white-space:nowrap;\">{html_escape(str(item.get('date') or ''))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#0f172a;\">{html_escape(str(item.get('symbol') or item.get('country') or 'Market'))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(str(item.get('title') or item.get('kind') or 'Calendar event'))}</td>"
        f"<td style=\"padding:10px;border-bottom:1px solid #e2e8f0;color:#334155;\">{html_escape(_calendar_detail(item))}</td>"
        "</tr>"
        for item in items[:12]
    )
    notice = _empty_state_card(coverage_message) if coverage_message else ""
    return notice + _table(["Date", "Ticker", "Event", "Detail"], rows)


def _calendar_detail(item: dict[str, Any]) -> str:
    if item.get("kind") == "ipo" and item.get("date_basis") == "provider_ipo_status_date":
        return _clean_text(item.get("subtitle")) or "First trading date not confirmed"
    if str(item.get("kind") or "").lower() == "ipo":
        return _clean_text(item.get("company")) or _clean_text((item.get("payload") or {}).get("companyName") if isinstance(item.get("payload"), dict) else None) or _clean_text(item.get("subtitle")) or ""
    return _clean_text(item.get("subtitle")) or ""


def _table(headers: list[str], rows: str) -> str:
    head = "".join(
        f"<th align=\"left\" style=\"padding:10px;background:#ecfeff;color:#0f766e;font-family:Arial,Helvetica,sans-serif;font-size:12px;line-height:16px;\">{html_escape(label)}</th>"
        for label in headers
    )
    return f"<table role=\"presentation\" width=\"100%\" cellspacing=\"0\" cellpadding=\"0\" style=\"margin:18px 0 0 0;border-collapse:collapse;border:1px solid #dbe6ea;border-radius:6px;overflow:hidden;\"><thead><tr>{head}</tr></thead><tbody>{rows}</tbody></table>"


def _empty_state_card(message: str) -> str:
    return (
        "<table role=\"presentation\" width=\"100%\" cellspacing=\"0\" cellpadding=\"0\" "
        "style=\"margin:18px 0 0 0;border-collapse:separate;background:#f8fafc;border:1px solid #d8e6ea;border-radius:7px;\">"
        "<tr><td style=\"padding:16px;border-left:4px solid #14d6a3;font-family:Arial,Helvetica,sans-serif;font-size:14px;line-height:22px;color:#334155;\">"
        f"{html_escape(message)}"
        "</td></tr></table>"
    )


def _mark_subscription_delivered(db: Session, subscription: NotificationSubscription | None, result: dict[str, Any]) -> None:
    if subscription is None or result.get("status") not in {"sent", "log_only"}:
        return
    subscription.last_delivered_at = datetime.now(timezone.utc)
    subscription.updated_at = subscription.last_delivered_at
    db.commit()


def _provider_name() -> str:
    return os.getenv("EMAIL_PROVIDER", "resend").strip().lower() or "resend"


def _digest_key(template_key: str, user_id: int, watchlist_id: int | None, start: datetime, end: datetime) -> str:
    watchlist_part = f":watchlist:{watchlist_id}" if watchlist_id is not None else ""
    if template_key == "alerts.signal_alert":
        report_date = _coerce_aware(end).astimezone(ZoneInfo(DEFAULT_DIGEST_TIMEZONE)).date()
        return f"digest:v2:{template_key}:user:{user_id}{watchlist_part}:report:{report_date}"
    start_key, end_key = _window_key(start, end)
    return f"digest:{template_key}:user:{user_id}{watchlist_part}:window:{start_key}:{end_key}"


def _window_key(start: datetime, end: datetime) -> tuple[str, str]:
    start_utc = start.astimezone(timezone.utc) if start.tzinfo else start.replace(tzinfo=timezone.utc)
    end_utc = end.astimezone(timezone.utc) if end.tzinfo else end.replace(tzinfo=timezone.utc)
    if end_utc - start_utc >= timedelta(hours=12):
        return start_utc.date().isoformat(), end_utc.date().isoformat()
    return start_utc.strftime("%Y-%m-%dT%H:%MZ"), end_utc.strftime("%Y-%m-%dT%H:%MZ")


def _frontend_base_url() -> str:
    return (
        os.getenv("FRONTEND_BASE_URL")
        or os.getenv("APP_BASE_URL")
        or os.getenv("NEXT_PUBLIC_APP_BASE_URL")
        or "https://app.walnutmarkets.com"
    ).rstrip("/")


def _signal_url(ticker: str) -> str:
    if ticker and ticker != "Daily signal alerts":
        return f"{_frontend_base_url()}/ticker/{ticker}"
    return f"{_frontend_base_url()}/signals"


def _first_name(user: UserAccount) -> str:
    return (user.first_name or user.name or "there").strip().split(" ", 1)[0] or "there"


def _loads_dict(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    try:
        parsed = json.loads(value)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _loads_list(value: str | None) -> list[str]:
    if not value:
        return []
    try:
        parsed = json.loads(value)
    except Exception:
        return []
    return [str(item) for item in parsed] if isinstance(parsed, list) else []


def _amount(min_value: int | None, max_value: int | None) -> str:
    if min_value is None and max_value is None:
        return "Unavailable"
    if min_value is not None and max_value is not None:
        return f"${min_value:,.0f} - ${max_value:,.0f}"
    value = max_value if max_value is not None else min_value
    return f"${value:,.0f}"


def _money(cents: int | None, currency: str) -> str:
    if cents is None:
        return "0.00"
    return f"{(int(cents) / 100):,.2f}"


def _format_date(value: datetime | date | None) -> str:
    if value is None:
        return "Unavailable"
    if isinstance(value, datetime):
        value = _coerce_aware(value).astimezone(ZoneInfo(DEFAULT_DIGEST_TIMEZONE)).date()
    return _friendly_date(value)


def _format_datetime(value: datetime | None) -> str:
    if value is None:
        return "Unavailable"
    local = _coerce_aware(value).astimezone(ZoneInfo(DEFAULT_DIGEST_TIMEZONE))
    hour = local.hour % 12 or 12
    minute = f"{local.minute:02d}"
    am_pm = "AM" if local.hour < 12 else "PM"
    return f"{_friendly_date(local.date())}, {hour}:{minute} {am_pm} PT"


def _format_window_label(start: datetime, end: datetime) -> str:
    tz = ZoneInfo(DEFAULT_DIGEST_TIMEZONE)
    local_start = _coerce_aware(start).astimezone(tz)
    local_end = _coerce_aware(end).astimezone(tz)
    display_end_date = local_end.date()
    if local_end.time().replace(tzinfo=None) == time.min and local_end.date() > local_start.date():
        display_end_date = local_end.date() - timedelta(days=1)
    if local_start.date() == display_end_date:
        return f"{_friendly_date(display_end_date)} window"
    return f"{_friendly_date(local_start.date())} - {_friendly_date(display_end_date)} window"


def _format_daily_digest_date(end: datetime) -> str:
    local_end = _coerce_aware(end).astimezone(ZoneInfo(DEFAULT_DIGEST_TIMEZONE))
    return _friendly_date(local_end.date())


def _friendly_date(value: date) -> str:
    return f"{value.strftime('%b')} {value.day}, {value.year}"


def _score_change(before: int | None, after: int | None) -> str:
    if before is None:
        return f"new to {after or 0}"
    return f"{before} -> {after or 0}"


def _direction_change(before: str | None, after: str | None) -> str:
    if not before:
        return after or "neutral"
    if before == after:
        return after or "neutral"
    return f"{before} -> {after or 'neutral'}"


def _direction_from_trade(value: str | None) -> str:
    normalized = (value or "").lower()
    if "purchase" in normalized or "buy" in normalized or normalized == "p":
        return "bullish"
    if "sale" in normalized or "sell" in normalized or normalized == "s":
        return "bearish"
    return "mixed"


def _normalize_ticker(value: Any) -> str:
    text = str(value or "").strip().upper()
    return text or "UNKNOWN"


def _normalize_direction(value: Any) -> str | None:
    text = str(value or "").strip().lower()
    return text if text in SIGNAL_ALLOWED_DIRECTIONS else None


def _clean_text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def _numeric_score(value: Any) -> int | float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return value if value == value else None
    try:
        number = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return int(number) if number.is_integer() else round(number, 1)


def _has_any_score(items: list[dict[str, Any]]) -> bool:
    return any(_numeric_score(item.get("signal_score")) is not None for item in items)


def _score_display(value: Any, *, missing: str = "--") -> str:
    score = _numeric_score(value)
    if score is None:
        return missing
    return str(score)


def _showing_summary_text(display_count: int, total_count: int) -> str:
    if total_count <= display_count:
        return ""
    return f"Showing {display_count} of {total_count} items. Review the full activity in Walnut Market Terminal."


def _showing_summary_html(display_count: int, total_count: int) -> str:
    text = _showing_summary_text(display_count, total_count)
    if not text:
        return ""
    return (
        "<div style=\"margin-top:10px;font-family:Arial,Helvetica,sans-serif;font-size:13px;line-height:20px;color:#475569;\">"
        f"{html_escape(text)}"
        "</div>"
    )


def _count_summary(count: int, singular: str, plural: str) -> str:
    if count == 0:
        return f"No {plural} in this window."
    if count == 1:
        return f"1 {singular} in this window."
    return f"{count} {plural} in this window."


def _coerce_window_start(value: datetime | date) -> datetime:
    if isinstance(value, datetime):
        return _coerce_aware(value)
    return datetime.combine(value, time.min, tzinfo=timezone.utc)


def _coerce_window_end(value: datetime | date) -> datetime:
    if isinstance(value, datetime):
        return _coerce_aware(value)
    return datetime.combine(value, time.min, tzinfo=timezone.utc)


def _coerce_aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _int_value(value: str | None) -> int | None:
    try:
        return int(str(value))
    except Exception:
        return None
