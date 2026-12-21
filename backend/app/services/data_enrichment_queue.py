from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from sqlalchemy import case, func, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from app.db import SessionLocal
from app.models import DataEnrichmentJob, Event, PageViewEvent, Security, Watchlist, WatchlistItem
from app.request_priority import reset_request_context, set_request_context
from app.services.provider_usage import enrichment_usage_scope
from app.utils.symbols import normalize_symbol

logger = logging.getLogger(__name__)

ACTIVE_STATUSES = {"queued", "running"}
DEFAULT_PREWARM_SYMBOLS = (
    "MSTR",
    "NBIS",
    "BMNR",
    "IBIT",
    "AAPL",
    "MSFT",
    "NVDA",
    "TSLA",
    "TSM",
    "PLTR",
    "LMT",
)
DONE_JOB_COOLDOWN_SECONDS = 60 * 60
MASSIVE_QUOTE_DONE_COOLDOWN_SECONDS = 60
DEFAULT_ACTIVE_SYMBOL_LOOKBACK_DAYS = 7
SYMBOL_REQUIRED_JOB_TYPES = {
    "analyst_recommendations",
    "quote",
    "price_eod",
    "pnl_refresh",
    "price_series",
    "fundamentals",
    "news_stock",
    "press_releases",
    "sec_filings",
    "ticker_financials",
    "ticker_meta",
    "technical_indicators",
    "profile",
    "ticker_context_bundle",
}
COMPLETE_PREWARM_JOB_TYPES = (
    "analyst_recommendations",
    "quote",
    "ticker_meta",
    "fundamentals",
    "ticker_financials",
    "news_stock",
    "press_releases",
    "sec_filings",
    "price_series",
    "technical_indicators",
    "ticker_context_bundle",
)
CORE_PREWARM_JOB_TYPES = (
    "quote",
    "ticker_meta",
    "fundamentals",
    "price_series",
    "technical_indicators",
    "ticker_context_bundle",
)
PREWARM_MODE_JOB_TYPES = {
    "complete": COMPLETE_PREWARM_JOB_TYPES,
    "core": CORE_PREWARM_JOB_TYPES,
}


class RetryableProviderTimeout(RuntimeError):
    def __init__(self, message: str = "provider_timeout") -> None:
        super().__init__(message)
        self.reason_code = "provider_timeout"
        self.retryable = True


class ReplacementRefreshUnavailable(RuntimeError):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason_code = reason
        self.retryable = True


def is_valid_enrichment_symbol(symbol: str | None) -> bool:
    normalized = normalize_symbol(symbol)
    return bool(normalized)


def _normalized_prewarm_symbol(raw: str | None, *, source: str) -> str | None:
    symbol = normalize_symbol(raw)
    if symbol and is_valid_enrichment_symbol(symbol):
        return symbol
    logger.info(
        "prewarm_ticker_invalid_symbol_skipped source=%s symbol=%s",
        source,
        "" if raw is None else str(raw).strip(),
    )
    return None


def _job_requires_symbol(job_type: str | None) -> bool:
    return (job_type or "").strip().lower() in SYMBOL_REQUIRED_JOB_TYPES


def _priority_ticker_prewarm_mode(mode: str | None = None) -> str:
    raw = (mode or os.getenv("PRIORITY_TICKER_PREWARM_MODE") or "complete").strip().lower()
    return raw if raw in PREWARM_MODE_JOB_TYPES else "complete"


def _priority_ticker_prewarm_job_types(mode: str | None = None) -> set[str]:
    return set(PREWARM_MODE_JOB_TYPES[_priority_ticker_prewarm_mode(mode)])


def build_dedupe_key(
    *,
    job_type: str,
    symbol: str | None = None,
    date_key: str | None = None,
    window_key: str | None = None,
) -> str:
    normalized_symbol = normalize_symbol(symbol) if symbol else ""
    return "|".join(
        [
            (job_type or "").strip().lower(),
            normalized_symbol or "",
            (date_key or "").strip(),
            (window_key or "").strip(),
        ]
    )


def is_withdrawn_event_job(job: DataEnrichmentJob) -> bool:
    """A source-repair tombstone must survive later cache-miss requests."""
    return job.reason == "source_event_withdrawn_duplicate"


def _disabled_fmp_content_job(job_type: str) -> bool:
    from app.services.provider_usage import fmp_provider_disabled
    from app.services.finnhub_research import selected_news_provider
    if job_type == 'press_releases' and fmp_provider_disabled():
        from app.services.sec_press_releases import selected_press_provider
        return selected_press_provider() != 'sec_edgar'
    return (job_type in {'news_general', 'news_stock'} and fmp_provider_disabled()
            and selected_news_provider() != 'finnhub')


def enqueue_data_enrichment_job(
    *,
    job_type: str,
    symbol: str | None = None,
    date_key: str | None = None,
    window_key: str | None = None,
    source: str = "page_load",
    reason: str = "cache_miss",
    priority: int = 100,
    payload: dict[str, Any] | None = None,
    max_attempts: int = 5,
) -> bool:
    if job_type == 'analyst_recommendations':
        from app.services.replacement_analysts import selected
        if not selected() or not os.getenv('FINNHUB_API_KEY', '').strip():
            return False
    if job_type == 'free_calendar':
        from app.services.free_calendar import selected
        if not selected():
            return False
    if _disabled_fmp_content_job(job_type):
        return False
    if symbol is not None and not is_valid_enrichment_symbol(symbol):
        logger.info(
            "data_enrichment_job_rejected reason=invalid_symbol job_type=%s symbol=%s",
            job_type,
            symbol,
        )
        return False
    if symbol is None and _job_requires_symbol(job_type):
        logger.info(
            "data_enrichment_job_rejected reason=invalid_symbol job_type=%s symbol=%s",
            job_type,
            symbol,
        )
        return False

    dedupe_key = build_dedupe_key(
        job_type=job_type,
        symbol=symbol,
        date_key=date_key,
        window_key=window_key,
    )
    if not job_type or not dedupe_key.strip("|"):
        return False
    normalized_symbol = normalize_symbol(symbol) if symbol else None
    payload_json = json.dumps(payload, sort_keys=True) if payload else None
    now = datetime.now(timezone.utc)
    db = SessionLocal()
    try:
        existing = db.execute(
            select(DataEnrichmentJob).where(DataEnrichmentJob.dedupe_key == dedupe_key)
            .with_for_update().execution_options(populate_existing=True)
        ).scalar_one_or_none()
        if existing is not None:
            if is_withdrawn_event_job(existing):
                return False
            if existing.status in ACTIVE_STATUSES:
                return False
            if existing.status == "done" and _job_completed_recently(existing, now):
                return False
            # Repeated prewarm/page demand must not override a failed bundle's
            # existing bounded backoff. Keep the lifetime attempt audit intact.
            if existing.job_type == "ticker_context_bundle" and existing.status == "failed":
                due = existing.next_run_at
                if due is not None:
                    due = due.replace(tzinfo=timezone.utc) if due.tzinfo is None else due
                    if due > now:
                        return False
            existing.status = "queued"
            existing.reason = reason
            existing.source = source
            existing.priority = min(int(existing.priority or priority), int(priority))
            existing.error = None
            existing.next_run_at = now
            existing.updated_at = now
            if payload_json:
                existing.payload_json = payload_json
            db.commit()
            return True

        db.add(
            DataEnrichmentJob(
                job_type=job_type,
                symbol=normalized_symbol,
                date_key=date_key,
                window_key=window_key,
                dedupe_key=dedupe_key,
                priority=int(priority),
                status="queued",
                attempts=0,
                max_attempts=int(max_attempts),
                source=source,
                reason=reason,
                payload_json=payload_json,
                next_run_at=now,
            )
        )
        db.commit()
        return True
    except IntegrityError:
        db.rollback()
        return False
    except OperationalError as exc:
        db.rollback()
        logger.info("data_enrichment_enqueue_skipped reason=db_busy job_type=%s symbol=%s error=%s", job_type, symbol, exc.__class__.__name__)
        return False
    except Exception:
        db.rollback()
        logger.exception("data_enrichment_enqueue_failed job_type=%s symbol=%s", job_type, symbol)
        return False
    finally:
        db.close()


def skip_invalid_symbol_jobs(db: Session) -> int:
    rows = db.execute(
        select(DataEnrichmentJob)
        .where(DataEnrichmentJob.status.in_(sorted(ACTIVE_STATUSES)))
        .where(DataEnrichmentJob.job_type.in_(sorted(SYMBOL_REQUIRED_JOB_TYPES)))
    ).scalars().all()
    skipped = 0
    now = datetime.now(timezone.utc)
    for row in rows:
        if is_valid_enrichment_symbol(row.symbol):
            continue
        row.status = "skipped"
        row.reason = "invalid_symbol"
        row.error = "invalid_symbol"
        row.updated_at = now
        skipped += 1
    if skipped:
        db.commit()
    return skipped


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off", ""}


def _env_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
    try:
        value = int(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def recover_stale_running_enrichment_jobs(
    db: Session,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    if not _env_bool("DATA_ENRICHMENT_QUEUE_RECOVER_STALE_RUNNING_ENABLED", True):
        return {"recovered": 0, "requeued": 0, "failed": 0}

    current_time = now or datetime.now(timezone.utc)
    stale_minutes = _env_int(
        "DATA_ENRICHMENT_QUEUE_STALE_RUNNING_MINUTES",
        120,
        minimum=5,
        maximum=24 * 60,
    )
    recovery_limit = _env_int(
        "DATA_ENRICHMENT_QUEUE_STALE_RUNNING_RECOVERY_LIMIT",
        1000,
        minimum=1,
        maximum=5000,
    )
    cutoff = current_time - timedelta(minutes=stale_minutes)
    stale_jobs = db.execute(
        select(DataEnrichmentJob)
        .where(DataEnrichmentJob.status == "running")
        .where(DataEnrichmentJob.updated_at < cutoff)
        .order_by(DataEnrichmentJob.updated_at.asc(), DataEnrichmentJob.id.asc())
        .limit(recovery_limit)
    ).scalars().all()

    requeued = 0
    failed = 0
    for job in stale_jobs:
        attempts = int(job.attempts or 0) + 1
        max_attempts = int(job.max_attempts or 5)
        exhausted = attempts >= max_attempts
        job.attempts = attempts
        job.status = "failed" if exhausted else "queued"
        job.reason = "stale_running_exhausted" if exhausted else "stale_running_recovered"
        job.error = job.reason
        job.next_run_at = current_time
        job.updated_at = current_time
        if exhausted:
            failed += 1
        else:
            requeued += 1

    if stale_jobs:
        db.commit()
        logger.warning(
            "data_enrichment_stale_running_recovered recovered=%s requeued=%s failed=%s cutoff=%s",
            len(stale_jobs),
            requeued,
            failed,
            cutoff.isoformat(),
        )

    return {"recovered": len(stale_jobs), "requeued": requeued, "failed": failed}


def _job_completed_recently(job: DataEnrichmentJob, now: datetime) -> bool:
    updated_at = job.updated_at or job.created_at
    if updated_at is None:
        return False
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    cooldown = DONE_JOB_COOLDOWN_SECONDS
    if job.job_type == "quote":
        from app.clients.massive_stocks import selected

        # Delayed snapshots need another refresh on the next queue run. The
        # general enrichment cooldown otherwise suppresses them for an hour.
        # Keep active-job coalescing, worker limits and other feeds unchanged.
        if selected():
            cooldown = MASSIVE_QUOTE_DONE_COOLDOWN_SECONDS
    return (now - updated_at).total_seconds() < cooldown


def enrichment_queue_summary(db: Session, *, limit: int = 20) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    status_rows = db.execute(
        select(DataEnrichmentJob.job_type, DataEnrichmentJob.status, func.count(DataEnrichmentJob.id))
        .group_by(DataEnrichmentJob.job_type, DataEnrichmentJob.status)
        .order_by(DataEnrichmentJob.job_type.asc(), DataEnrichmentJob.status.asc())
    ).all()
    total_queued = int(
        db.execute(
            select(func.count(DataEnrichmentJob.id)).where(DataEnrichmentJob.status == "queued")
        ).scalar_one()
        or 0
    )
    eligible_queued = int(
        db.execute(
            select(func.count(DataEnrichmentJob.id))
            .where(DataEnrichmentJob.status == "queued")
            .where(DataEnrichmentJob.next_run_at <= now)
        ).scalar_one()
        or 0
    )
    delayed_queued = int(
        db.execute(
            select(func.count(DataEnrichmentJob.id))
            .where(DataEnrichmentJob.status == "queued")
            .where(DataEnrichmentJob.next_run_at > now)
        ).scalar_one()
        or 0
    )
    failed_rows = db.execute(
        select(DataEnrichmentJob.job_type, DataEnrichmentJob.reason, DataEnrichmentJob.error, func.count(DataEnrichmentJob.id))
        .where(DataEnrichmentJob.status == "failed")
        .group_by(DataEnrichmentJob.job_type, DataEnrichmentJob.reason, DataEnrichmentJob.error)
        .order_by(func.count(DataEnrichmentJob.id).desc())
        .limit(limit)
    ).all()
    recent = db.execute(
        select(DataEnrichmentJob)
        .order_by(DataEnrichmentJob.updated_at.desc(), DataEnrichmentJob.id.desc())
        .limit(limit)
    ).scalars().all()
    oldest_pending = db.execute(
        select(DataEnrichmentJob)
        .where(DataEnrichmentJob.status == "queued")
        .order_by(DataEnrichmentJob.created_at.asc(), DataEnrichmentJob.id.asc())
        .limit(1)
    ).scalar_one_or_none()
    oldest_eligible = db.execute(
        select(DataEnrichmentJob)
        .where(DataEnrichmentJob.status == "queued")
        .where(DataEnrichmentJob.next_run_at <= now)
        .order_by(DataEnrichmentJob.created_at.asc(), DataEnrichmentJob.id.asc())
        .limit(1)
    ).scalar_one_or_none()
    recent_success_rows = db.execute(
        select(DataEnrichmentJob.job_type, func.count(DataEnrichmentJob.id))
        .where(DataEnrichmentJob.status == "done")
        .where(DataEnrichmentJob.updated_at >= datetime.now(timezone.utc) - timedelta(hours=24))
        .group_by(DataEnrichmentJob.job_type)
        .order_by(func.count(DataEnrichmentJob.id).desc())
    ).all()
    return {
        "by_type_status": [
            {"job_type": job_type, "status": status, "count": int(count or 0)}
            for job_type, status, count in status_rows
        ],
        "failed_by_reason": [
            {
                "job_type": job_type,
                "reason": reason,
                "error": error,
                "count": int(count or 0),
            }
            for job_type, reason, error, count in failed_rows
        ],
        "recent": [
            {
                "id": row.id,
                "job_type": row.job_type,
                "symbol": row.symbol,
                "date_key": row.date_key,
                "window_key": row.window_key,
                "status": row.status,
                "attempts": row.attempts,
                "max_attempts": row.max_attempts,
                "source": row.source,
                "reason": row.reason,
                "error": row.error,
                "next_run_at": row.next_run_at.isoformat() if row.next_run_at else None,
                "updated_at": row.updated_at.isoformat() if row.updated_at else None,
            }
            for row in recent
        ],
        "total_queued_count": total_queued,
        "eligible_queued_count": eligible_queued,
        "delayed_queued_count": delayed_queued,
        "oldest_pending_job": _job_summary(oldest_pending) if oldest_pending is not None else None,
        "oldest_eligible_job": _job_summary(oldest_eligible) if oldest_eligible is not None else None,
        "recent_successes_by_type": [
            {"job_type": job_type, "count": int(count or 0)}
            for job_type, count in recent_success_rows
        ],
    }


def _job_summary(row: DataEnrichmentJob) -> dict[str, Any]:
    return {
        "id": row.id,
        "job_type": row.job_type,
        "symbol": row.symbol,
        "date_key": row.date_key,
        "window_key": row.window_key,
        "status": row.status,
        "source": row.source,
        "reason": row.reason,
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
    }


def _ticker_symbol_from_page_path(path: str | None) -> str | None:
    clean_path = str(path or "").split("?", 1)[0].strip()
    if not clean_path or "[" in clean_path or "]" in clean_path:
        return None
    if not clean_path.startswith("/ticker/"):
        return None

    raw = clean_path.removeprefix("/ticker/").strip()
    if not raw or raw.startswith(":") or "[" in raw or "]" in raw:
        return None
    return raw


def _recently_viewed_ticker_symbols(db: Session, *, limit: int) -> list[str]:
    rows = db.execute(
        select(PageViewEvent.path, PageViewEvent.normalized_path)
        .where(
            (PageViewEvent.normalized_path.like("/ticker/%"))
            | (PageViewEvent.path.like("/ticker/%"))
        )
        .where(PageViewEvent.created_at >= datetime.now(timezone.utc) - timedelta(days=7))
        .order_by(
            case(((PageViewEvent.user_id.is_not(None)) & (PageViewEvent.is_authenticated.is_(True)), 0), else_=1),
            PageViewEvent.created_at.desc(),
        )
        .limit(max(1, limit * 4))
    ).all()
    symbols: list[str] = []
    seen: set[str] = set()
    for path, _normalized_path in rows:
        raw = _ticker_symbol_from_page_path(path)
        if not raw:
            continue
        symbol = _normalized_prewarm_symbol(raw, source="recently_viewed")
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        symbols.append(symbol)
        if len(symbols) >= limit:
            break
    return symbols


def _active_event_symbols(db: Session, *, limit: int, lookback_days: int = DEFAULT_ACTIVE_SYMBOL_LOOKBACK_DAYS) -> list[str]:
    rows = db.execute(
        select(func.upper(Event.symbol), func.max(Event.ts), func.count(Event.id))
        .where(Event.symbol.is_not(None))
        .where(func.length(func.trim(Event.symbol)) > 0)
        .where(Event.ts >= datetime.now(timezone.utc) - timedelta(days=max(1, int(lookback_days or 1))))
        .where(Event.event_type.in_(["congress_trade", "insider_trade", "government_contract"]))
        .group_by(func.upper(Event.symbol))
        .order_by(func.max(Event.ts).desc(), func.count(Event.id).desc(), func.upper(Event.symbol))
        .limit(max(1, limit * 4))
    ).all()
    symbols: list[str] = []
    seen: set[str] = set()
    for raw, _latest_ts, _count in rows:
        symbol = _normalized_prewarm_symbol(raw, source="active_events")
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        symbols.append(symbol)
        if len(symbols) >= limit:
            break
    return symbols


def enqueue_priority_ticker_prewarm_jobs(
    db: Session,
    *,
    symbol_limit: int = 25,
    popular_limit: int = 0,
    per_user_limit: int = 5,
    source: str = "priority_ticker_prewarm",
    mode: str | None = None,
) -> dict[str, Any]:
    normalized_limit = max(1, min(int(symbol_limit or 25), 100))
    normalized_popular_limit = max(0, min(int(popular_limit or 0), normalized_limit))
    normalized_per_user_limit = max(1, min(int(per_user_limit or 5), normalized_limit))
    prewarm_mode = _priority_ticker_prewarm_mode(mode)
    prewarm_job_types = _priority_ticker_prewarm_job_types(prewarm_mode)
    active_limit = max(1, min(normalized_limit, int(os.getenv("PRIORITY_TICKER_PREWARM_ACTIVE_LIMIT", str(normalized_limit)) or normalized_limit)))
    active_lookback_days = max(
        1,
        int(os.getenv("PRIORITY_TICKER_PREWARM_ACTIVE_LOOKBACK_DAYS", str(DEFAULT_ACTIVE_SYMBOL_LOOKBACK_DAYS)) or DEFAULT_ACTIVE_SYMBOL_LOOKBACK_DAYS),
    )
    watchlist_rows = db.execute(
        select(Watchlist.owner_user_id, func.upper(Security.symbol), func.count(WatchlistItem.id))
        .select_from(WatchlistItem)
        .join(Watchlist, Watchlist.id == WatchlistItem.watchlist_id)
        .join(Security, Security.id == WatchlistItem.security_id)
        .where(Watchlist.owner_user_id.is_not(None))
        .where(Security.symbol.is_not(None))
        .where(func.length(func.trim(Security.symbol)) > 0)
        .group_by(Watchlist.owner_user_id, func.upper(Security.symbol))
        .order_by(func.count(WatchlistItem.id).desc(), Watchlist.owner_user_id.asc(), func.upper(Security.symbol))
        .limit(max(1, normalized_limit * 10))
    ).all()
    watchlist_symbols: list[str] = []
    watchlist_seen: set[str] = set()
    per_user_counts: dict[int, int] = {}
    for owner_user_id, raw, _count in watchlist_rows:
        if owner_user_id is None:
            continue
        owner_id = int(owner_user_id)
        if per_user_counts.get(owner_id, 0) >= normalized_per_user_limit:
            continue
        symbol = _normalized_prewarm_symbol(raw, source="watchlist")
        if not symbol or symbol in watchlist_seen:
            continue
        per_user_counts[owner_id] = per_user_counts.get(owner_id, 0) + 1
        watchlist_seen.add(symbol)
        watchlist_symbols.append(symbol)
        if len(watchlist_symbols) >= normalized_limit:
            break
    raw_popular_symbols = db.execute(
        select(func.upper(Event.symbol))
        .where(Event.symbol.is_not(None))
        .where(func.length(func.trim(Event.symbol)) > 0)
        .where(Event.event_type.in_(["congress_trade", "insider_trade", "government_contract"]))
        .group_by(func.upper(Event.symbol))
        .order_by(func.count(Event.id).desc(), func.upper(Event.symbol))
        .limit(normalized_popular_limit)
    ).scalars().all()
    popular_symbols = [
        symbol
        for raw in raw_popular_symbols
        if (symbol := _normalized_prewarm_symbol(raw, source="popular"))
    ]
    recently_viewed_symbols = _recently_viewed_ticker_symbols(db, limit=active_limit)
    active_event_symbols = _active_event_symbols(db, limit=active_limit, lookback_days=active_lookback_days)
    landing_symbols = [
        symbol
        for raw in os.getenv("PRIORITY_TICKER_PREWARM_LANDING_SYMBOLS", "").replace("|", ",").split(",")
        if raw.strip()
        if (symbol := _normalized_prewarm_symbol(raw, source="landing"))
    ]
    symbols: list[str] = []
    seen: set[str] = set()
    # Share the existing bounded selection between recent demand and watched
    # companies. A full recent-view list must not permanently exclude watchlists.
    demand_sources = []
    for index in range(max(len(recently_viewed_symbols), len(watchlist_symbols))):
        if index < len(recently_viewed_symbols):
            demand_sources.append((recently_viewed_symbols[index], "recently_viewed"))
        if index < len(watchlist_symbols):
            demand_sources.append((watchlist_symbols[index], "watchlist"))
    ordered_sources = [
        *demand_sources,
        *[(raw, "active_events") for raw in active_event_symbols],
        *[(raw, "popular") for raw in popular_symbols],
        *[(raw, "landing") for raw in landing_symbols],
    ]
    for raw, raw_source in ordered_sources:
        symbol = _normalized_prewarm_symbol(raw, source=raw_source)
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        symbols.append(symbol)
        if len(symbols) >= normalized_limit:
            break

    today = datetime.now(timezone.utc).date()
    windows = {
        "30d": ((today - timedelta(days=29)).isoformat(), today.isoformat(), 25),
        "365d": ((today - timedelta(days=364)).isoformat(), today.isoformat(), 55),
    }
    enqueued = 0
    attempted = 0
    enqueued_by_type: dict[str, int] = {}
    attempted_by_type: dict[str, int] = {}
    skip_reasons: dict[str, int] = {}
    skip_reasons_by_type: dict[str, dict[str, int]] = {}

    def _enqueue(**kwargs) -> None:
        nonlocal attempted, enqueued
        job_type = str(kwargs.get("job_type") or "")
        attempted += 1
        attempted_by_type[job_type] = attempted_by_type.get(job_type, 0) + 1
        if enqueue_data_enrichment_job(**kwargs):
            enqueued += 1
            enqueued_by_type[job_type] = enqueued_by_type.get(job_type, 0) + 1
            return
        reason = _enqueue_skip_reason(
            job_type=job_type,
            symbol=kwargs.get("symbol"),
            date_key=kwargs.get("date_key"),
            window_key=kwargs.get("window_key"),
        )
        skip_reasons[reason] = skip_reasons.get(reason, 0) + 1
        by_type = skip_reasons_by_type.setdefault(job_type, {})
        by_type[reason] = by_type.get(reason, 0) + 1

    for symbol in symbols:
        for job_type, priority, payload in (
            ("quote", 20, None),
            ("ticker_meta", 25, None),
            ("fundamentals", 55, None),
            ("ticker_financials", 60, None),
            ("news_stock", 75, {"page": 0, "limit": 20}),
            ("press_releases", 80, {"page": 0, "limit": 20}),
            ("sec_filings", 85, {"page": 0, "limit": 50}),
            ("ticker_context_bundle", 90, {"side": "all", "limit": 3, "lookback_days": 365}),
        ):
            if job_type not in prewarm_job_types:
                continue
            _enqueue(
                job_type=job_type,
                symbol=symbol,
                source=source,
                reason="enqueued_missing_profile" if job_type == "ticker_meta" else "priority_ticker_prewarm",
                priority=priority,
                payload=payload,
                max_attempts=3,
            )
        if "price_series" in prewarm_job_types:
            for label, (start_key, end_key, priority) in windows.items():
                _enqueue(
                    job_type="price_series",
                    symbol=symbol,
                    window_key=f"{start_key}:{end_key}",
                    source=source,
                    reason="enqueued_missing_price_volume",
                    priority=priority,
                    max_attempts=3,
                )
        if "technical_indicators" in prewarm_job_types:
            _enqueue(
                job_type="technical_indicators",
                symbol=symbol,
                window_key="technical:90d",
                source=source,
                reason="enqueued_missing_price_volume",
                priority=60,
                max_attempts=3,
            )

    return {
        "symbols": symbols,
        "symbol_count": len(symbols),
        "prewarm_mode": prewarm_mode,
        "prewarm_job_types": sorted(prewarm_job_types),
        "attempted": attempted,
        "enqueued": enqueued,
        "attempted_by_type": attempted_by_type,
        "enqueued_by_type": enqueued_by_type,
        "skip_reasons": skip_reasons,
        "skip_reasons_by_type": skip_reasons_by_type,
        "watchlist_symbol_count": len(watchlist_symbols),
        "recently_viewed_symbol_count": len(recently_viewed_symbols),
        "active_event_symbol_count": len(active_event_symbols),
        "popular_symbol_count": len(popular_symbols),
        "landing_symbol_count": len(landing_symbols),
        "per_user_limit": normalized_per_user_limit,
        "active_limit": active_limit,
        "active_lookback_days": active_lookback_days,
        "skipped_budget": 0,
        "skipped_fresh": skip_reasons.get("skipped_fresh", 0),
        "skipped_existing_pending": skip_reasons.get("skipped_existing_pending", 0),
    }


def _enqueue_skip_reason(
    *,
    job_type: str,
    symbol: object = None,
    date_key: object = None,
    window_key: object = None,
) -> str:
    dedupe_key = build_dedupe_key(
        job_type=job_type,
        symbol=str(symbol) if symbol is not None else None,
        date_key=str(date_key) if date_key is not None else None,
        window_key=str(window_key) if window_key is not None else None,
    )
    if not dedupe_key.strip("|"):
        return "skipped_invalid"
    now = datetime.now(timezone.utc)
    db = SessionLocal()
    try:
        existing = db.execute(
            select(DataEnrichmentJob).where(DataEnrichmentJob.dedupe_key == dedupe_key)
        ).scalar_one_or_none()
    except Exception:
        return "skipped_enqueue_failed"
    finally:
        db.close()
    if existing is None:
        return "skipped_enqueue_failed"
    if existing.status in ACTIVE_STATUSES:
        return "skipped_existing_pending"
    if existing.status == "done" and _job_completed_recently(existing, now):
        return "skipped_fresh"
    return "skipped_enqueue_failed"


def _enrichment_queue_pressure_guard_enabled() -> bool:
    return os.getenv("DATA_ENRICHMENT_QUEUE_PER_JOB_GUARD_ENABLED", "true").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def _check_enrichment_queue_pressure(db: Session) -> Any:
    from app.background_job_guard import check_background_job_guard

    return check_background_job_guard("enrichment-queue", db=db)


def _select_enrichment_jobs(
    db: Session, *, now: datetime, limit: int,
    job_type: str | None = None, reason: str | None = None,
    symbols: list[str] | None = None,
) -> list[Any]:
    """Keep priority capacity while making bounded progress across overdue types."""
    batch_size = max(1, int(limit))
    filters = [DataEnrichmentJob.status == "queued", DataEnrichmentJob.next_run_at <= now]
    if job_type:
        filters.append(DataEnrichmentJob.job_type == job_type)
    if reason:
        filters.append(DataEnrichmentJob.reason == reason)
    if symbols:
        normalized = sorted({symbol for raw in symbols if (symbol := normalize_symbol(raw))})
        if normalized:
            filters.append(DataEnrichmentJob.symbol.in_(normalized))
    columns = (
        DataEnrichmentJob.id, DataEnrichmentJob.job_type,
        DataEnrichmentJob.symbol, DataEnrichmentJob.source,
    )
    # next_run_at measures this enqueue/retry, unlike the original creation date
    # retained when a completed deduplicated job is queued again.
    from app.clients.massive_stocks import selected as massive_prices_selected

    demand_order = []
    if massive_prices_selected():
        # Page-requested snapshots expire while waiting behind bulk metadata.
        # Reserve no extra slots: use the existing priority stream and retain
        # the interleaved overdue stream, limits and per-job pressure guards.
        demand_order = [case((
            (DataEnrichmentJob.job_type == "quote")
            & (DataEnrichmentJob.reason == "massive_quote_stale_or_missing"), 0,
        ), else_=1)]
    priority = db.execute(select(*columns).where(*filters).order_by(
        *demand_order,
        DataEnrichmentJob.priority.asc(), DataEnrichmentJob.next_run_at.asc(),
        DataEnrichmentJob.id.asc(),
    ).limit(batch_size)).mappings().all()
    fair_slots = batch_size // 5
    if not fair_slots or len(priority) < batch_size:
        return priority
    overdue = select(
        *columns, DataEnrichmentJob.next_run_at,
        func.row_number().over(
            partition_by=DataEnrichmentJob.job_type,
            order_by=(DataEnrichmentJob.next_run_at.asc(), DataEnrichmentJob.id.asc()),
        ).label("type_position"),
    ).where(*filters, DataEnrichmentJob.next_run_at <= now - timedelta(minutes=30)).subquery()
    fair = db.execute(select(overdue).order_by(
        overdue.c.type_position.asc(),
        # Serve one overdue customer-facing bundle early in each fair round.
        # Keep the existing 20% fair share and one-per-type round, so metadata
        # and other overdue sources still advance within the same batch cap.
        case((overdue.c.job_type == "ticker_context_bundle", 0), else_=1),
        overdue.c.next_run_at.asc(), overdue.c.id.asc(),
    ).limit(fair_slots)).mappings().all()
    # Interleave rather than append: a deadline or pressure yield must not
    # consistently discard all overdue work at the end of the batch.
    streams = (iter(priority), iter(fair))
    selected: list[Any] = []
    seen: set[int] = set()
    def take(stream: Any) -> Any:
        for row in stream:
            if row["id"] not in seen:
                seen.add(row["id"])
                return row
        return None
    for slot in range(batch_size):
        preferred = 1 if slot % 5 == 4 else 0
        row = take(streams[preferred])
        if row is None:
            row = take(streams[1 - preferred])
        if row is None:
            break
        selected.append(row)
    return selected


def process_data_enrichment_jobs(
    *,
    limit: int = 25,
    max_seconds: int | None = None,
    job_type: str | None = None,
    reason: str | None = None,
    symbols: list[str] | None = None,
) -> dict[str, Any]:
    if os.getenv("ENRICHMENT_QUEUE_ENABLED", "false").strip().lower() in {"0", "false", "no", "off", ""}:
        logger.info("data_enrichment_queue_skipped reason=enrichment_queue_disabled")
        return {"processed": 0, "succeeded": 0, "failed": 0, "skipped": 1}

    if os.getenv("FMP_BACKGROUND_REFRESH_ENABLED", "true").strip().lower() in {"0", "false", "no", "off"}:
        logger.info("data_enrichment_queue_skipped reason=background_refresh_disabled")
        return {"processed": 0, "succeeded": 0, "failed": 0, "skipped": 1}

    db = SessionLocal()
    processed = 0
    succeeded = 0
    failed = 0
    skipped = 0
    deadline = time.monotonic() + max_seconds if max_seconds and max_seconds > 0 else None
    try:
        now = datetime.now(timezone.utc)
        recover_stale_running_enrichment_jobs(db, now=now)
        # Keep queue selection data independent from the Session identity map. Each
        # job is committed independently, and guard checks may also touch the
        # Session. Holding ORM instances across either boundary can detach or expire
        # them before their status transition is persisted.
        jobs = _select_enrichment_jobs(
            db, now=now, limit=limit, job_type=job_type, reason=reason, symbols=symbols,
        )
        for index, job_snapshot in enumerate(jobs):
            if deadline is not None and time.monotonic() >= deadline:
                skipped += len(jobs) - index
                logger.info(
                    "data_enrichment_queue_time_limit_reached processed=%s skipped=%s max_seconds=%s",
                    processed,
                    skipped,
                    max_seconds,
                )
                break
            if _enrichment_queue_pressure_guard_enabled():
                guard = _check_enrichment_queue_pressure(db)
                if not guard.proceed:
                    skipped += len(jobs) - index
                    logger.info(
                        "data_enrichment_queue_pressure_yield reason=%s processed=%s skipped=%s guard=%s",
                        guard.reason,
                        processed,
                        len(jobs) - index,
                        guard.to_dict(),
                    )
                    break
            job_id = int(job_snapshot["id"])
            job_type_value = str(job_snapshot["job_type"])
            job_symbol = job_snapshot["symbol"]
            job_source = job_snapshot["source"]
            # Re-read and lock at claim time. A queued row may have been
            # retired since the initial snapshot; never revive a stale copy.
            job = db.scalar(select(DataEnrichmentJob).where(
                DataEnrichmentJob.id == job_id, DataEnrichmentJob.status == 'queued'
            ).with_for_update(skip_locked=True).execution_options(populate_existing=True))
            if job is None or job.status != "queued":
                skipped += 1
                logger.info("data_enrichment_job_skipped id=%s reason=no_longer_queued", job_id)
                continue
            processed += 1
            if _disabled_fmp_content_job(job_type_value):
                skipped += 1
                job.status = 'skipped'
                job.reason = job.error = 'provider_disabled'
                job.updated_at = datetime.now(timezone.utc)
                db.commit()
                continue
            if _job_requires_symbol(job_type_value) and not is_valid_enrichment_symbol(job_symbol):
                skipped += 1
                job.status = "skipped"
                job.reason = "invalid_symbol"
                job.error = "invalid_symbol"
                job.updated_at = datetime.now(timezone.utc)
                db.commit()
                logger.info(
                    "data_enrichment_job_rejected reason=invalid_symbol id=%s job_type=%s symbol=%s",
                    job_id,
                    job_type_value,
                    job_symbol,
                )
                continue
            job.status = "running"
            job.updated_at = datetime.now(timezone.utc)
            db.commit()
            try:
                job = db.get(DataEnrichmentJob, job_id)
                if job is None:
                    raise RuntimeError("enrichment_job_missing_after_claim")
                token = set_request_context(
                    {
                        "path": "background",
                        "priority": "background",
                        "job_type": job_type_value,
                        "source": job_source,
                    }
                )
                try:
                    with enrichment_usage_scope():
                        _process_one(db, job)
                finally:
                    reset_request_context(token)
            except Exception as exc:
                db.rollback()
                failed += 1
                job = db.get(DataEnrichmentJob, job_id)
                if job is None:
                    logger.warning(
                        "data_enrichment_job_failed id=%s type=%s symbol=%s reason=job_missing_after_failure",
                        job_id,
                        job_type_value,
                        job_symbol,
                    )
                    continue
                attempts = int(job.attempts or 0) + 1
                max_attempts = int(job.max_attempts or 5)
                reason_code = getattr(exc, "reason_code", None) or ("provider_timeout" if isinstance(exc, requests.Timeout) else None)
                job.attempts = attempts
                job.status = "failed" if attempts >= max_attempts else "queued"
                job.reason = str(reason_code or job.reason or "job_failed")[:100]
                job.error = str(exc)[:500] if isinstance(exc, TickerBundlePreparationError) else str(reason_code or exc)[:500]
                job.next_run_at = datetime.now(timezone.utc) + timedelta(minutes=min(60, 2 ** min(attempts, 6)))
                job.updated_at = datetime.now(timezone.utc)
                db.commit()
                logger.warning(
                    "data_enrichment_job_failed id=%s type=%s symbol=%s attempts=%s reason=%s retryable=%s",
                    job_id,
                    job_type_value,
                    job_symbol,
                    attempts,
                    reason_code or "job_failed",
                    bool(getattr(exc, "retryable", False) or reason_code == "provider_timeout"),
                )
                continue
            succeeded += 1
            job = db.get(DataEnrichmentJob, job_id)
            if job is None:
                failed += 1
                succeeded -= 1
                logger.warning(
                    "data_enrichment_job_failed id=%s type=%s symbol=%s reason=job_missing_before_completion",
                    job_id,
                    job_type_value,
                    job_symbol,
                )
                continue
            job.status = "done"
            job.error = None
            job.updated_at = datetime.now(timezone.utc)
            db.commit()
    finally:
        db.close()
    return {"processed": processed, "succeeded": succeeded, "failed": failed, "skipped": skipped}


class TickerBundlePreparationError(RuntimeError):
    reason_code = "ticker_bundle_not_prepared"
    retryable = True


def _require_prepared_ticker_bundle(db: Session, *, symbol: str, limit: int) -> None:
    """A successful builder call is not proof that its output was persisted.

    The builder can suppress cache-write errors for interactive readers.
    Background preparation must observe a newly prepared, complete dated output.
    A stale market quote remains explicitly stale; it is not a failed research
    preparation and must not trigger repeated builds during market closures.
    """
    from app.models import TickerContextBundleCache
    from app.main import (_ticker_context_bundle_cache_key,
                          _ticker_context_bundle_cache_payload_is_complete,
                          CONFIRMATION_SIGNAL_WINDOW_DAYS)
    key = _ticker_context_bundle_cache_key(normalize_symbol(symbol),
        user_segment="canonical", side="all", limit=limit,
        lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS)
    row = db.scalar(select(TickerContextBundleCache).where(
        TickerContextBundleCache.cache_key == key).execution_options(populate_existing=True))
    now = datetime.now(timezone.utc)
    if row is None:
        raise TickerBundlePreparationError("ticker_bundle_output_missing")
    for timestamp in (row.stale_after, row.expires_at):
        if timestamp is None or (timestamp.replace(tzinfo=timezone.utc)
                if timestamp.tzinfo is None else timestamp) <= now:
            raise TickerBundlePreparationError("ticker_bundle_output_stale")
    try:
        payload = json.loads(row.payload_json)
    except (TypeError, ValueError):
        raise TickerBundlePreparationError("ticker_bundle_output_invalid") from None
    from app.services.public_ticker_snapshot import prepared_snapshot
    if prepared_snapshot(row, symbol=normalize_symbol(symbol), now=now) is None:
        raise TickerBundlePreparationError("ticker_bundle_output_identity_or_date_invalid")
    if not _ticker_context_bundle_cache_payload_is_complete(payload, allow_stale_quote=True):
        raise TickerBundlePreparationError("ticker_bundle_output_incomplete")


def _process_one(db: Session, job: DataEnrichmentJob) -> None:
    if job.job_type == "quote":
        from app.services.quote_lookup import get_current_prices_meta_db

        get_current_prices_meta_db(db, [job.symbol or ""], allow_cache_write=True, stale_while_revalidate=False)
        return
    if job.job_type == "price_eod":
        from app.services.price_lookup import get_eod_close_with_meta

        get_eod_close_with_meta(db, job.symbol or "", job.date_key or "", allow_cache_write=True)
        return
    if job.job_type == "price_series":
        from app.services.price_lookup import get_daily_close_series_with_fallback

        start_key, end_key = _window_bounds(job.window_key)
        get_daily_close_series_with_fallback(db, job.symbol or "", start_key, end_key)
        return
    if job.job_type == "fundamentals":
        from app.services.fundamentals_cache import fetch_fundamentals_for_symbol, upsert_fundamentals_cache

        result = fetch_fundamentals_for_symbol(job.symbol or "")
        if result.status != "ok":
            raise RuntimeError(result.error or result.status)
        upsert_fundamentals_cache(db, result.values)
        return
    if job.job_type == "fundamentals_universe":
        from app.services.fundamentals_cache import fetch_screener_universe_fundamentals, upsert_fundamentals_cache

        limit = _payload_limit(job.payload_json) or _window_limit(job.window_key) or 500
        for result in fetch_screener_universe_fundamentals(limit=limit):
            if result.status == "ok":
                upsert_fundamentals_cache(db, result.values)
        return
    if job.job_type == "news_general":
        from app.services.fmp_news import get_general_news, get_insights_category_news
        from app.services.finnhub_research import selected_news_provider

        payload = _payload_dict(job.payload_json)
        if selected_news_provider() == "finnhub":
            category = str(payload.get("category") or "general")
            result = (get_general_news if category == "general" else lambda **kwargs: get_insights_category_news(category, **kwargs))(
                page=_payload_int(payload, "page", 0), limit=_payload_int(payload, "limit", 20))
            _raise_for_retryable_provider_result(result)
            return
        get_general_news(page=_payload_int(payload, "page", 0), limit=_payload_int(payload, "limit", 20))
        return
    if job.job_type == "news_stock":
        from app.services.fmp_news import get_stock_news

        payload = _payload_dict(job.payload_json)
        result = get_stock_news(symbol=job.symbol or "", page=_payload_int(payload, "page", 0), limit=_payload_int(payload, "limit", 20))
        _raise_for_retryable_provider_result(result)
        return
    if job.job_type == "press_releases":
        from app.services.fmp_news import get_press_releases

        payload = _payload_dict(job.payload_json)
        result = get_press_releases(symbol=job.symbol or "", page=_payload_int(payload, "page", 0), limit=_payload_int(payload, "limit", 20))
        _raise_for_retryable_provider_result(result)
        return
    if job.job_type == "sec_filings":
        from app.services.fmp_news import get_sec_filings

        payload = _payload_dict(job.payload_json)
        result = get_sec_filings(
            symbol=job.symbol or "",
            from_date=_payload_str(payload, "from_date"),
            to_date=_payload_str(payload, "to_date"),
            page=_payload_int(payload, "page", 0),
            limit=_payload_int(payload, "limit", 100),
        )
        _raise_for_retryable_provider_result(result)
        return
    if job.job_type == "analyst_recommendations":
        from app.services.replacement_analysts import refresh
        refresh(db, job.symbol or '')
        return
    if job.job_type == "free_calendar":
        from app.services.free_calendar import refresh
        payload = _payload_dict(job.payload_json)
        refresh(db, payload.get('dataset', ''), payload.get('month', ''))
        return
    if job.job_type == "macro_snapshot":
        from app.services.insights_snapshots import refresh_insights_snapshot

        refresh_insights_snapshot(db)
        return
    if job.job_type == "insights_refresh":
        from app.services.insights_snapshots import refresh_insights_snapshot

        refresh_insights_snapshot(db)
        return
    if job.job_type in {"official_congress_ingest", "official_house_discovery", "official_senate_discovery", "sec_form4_ingest"}:
        _process_admin_data_source_shadow_job(db, job)
        return
    if job.job_type == "ticker_financials":
        from app.services.ticker_financials import get_ticker_financials

        result = get_ticker_financials(job.symbol or "")
        _raise_for_retryable_provider_result(result)
        return
    if job.job_type == "ticker_meta":
        from app.services.ticker_meta import get_ticker_meta

        get_ticker_meta(db, [job.symbol or ""], allow_refresh=True)
        return
    if job.job_type == "technical_indicators":
        from app.services.technical_indicators import build_ticker_technical_indicators

        build_ticker_technical_indicators(
            db,
            job.symbol or "",
            lookback_days=90,
            release_connection_before_provider=True,
            hydrate_provider=True,
        )
        return
    if job.job_type == "ticker_context_bundle":
        from starlette.requests import Request

        from app.main import _build_ticker_context_bundle

        payload = _payload_dict(job.payload_json)
        raw_headers = [
            (b"x-walnut-request-source", b"cron"),
            (b"x-walnut-route-family", b"ticker"),
            (b"x-walnut-component", b"ticker-context-bundle-prewarm"),
        ]
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "scheme": "https",
                "server": ("app.walnutmarkets.com", 443),
                "path": f"/api/tickers/{job.symbol or ''}/context-bundle",
                "query_string": b"",
                "headers": raw_headers,
            }
        )
        _build_ticker_context_bundle(
            request=request,
            symbol=job.symbol or "",
            side=_payload_str(payload, "side") or "all",
            limit=max(1, min(_payload_int(payload, "limit", 3), 3)),
            lookback_days=max(1, min(_payload_int(payload, "lookback_days", 365), 365)),
            db=db,
        )
        _require_prepared_ticker_bundle(db, symbol=job.symbol or "",
            limit=max(1, min(_payload_int(payload, "limit", 3), 3)))
        return
    if job.job_type == "cik_meta":
        from app.services.ticker_meta import get_cik_meta

        get_cik_meta(db, [job.window_key or job.symbol or ""], allow_refresh=True)
        return
    if job.job_type == "trade_outcomes":
        from app.compute_trade_outcomes import run_compute

        payload = _payload_dict(job.payload_json)
        event_type = _payload_str(payload, "event_type") or "all"
        lookback_days = _payload_int(payload, "lookback_days", 30)
        limit = _payload_int(payload, "limit", 100)
        retry_statuses = _payload_str(payload, "retry_failed_statuses")
        run_compute(
            replace=False,
            limit=max(1, min(limit, 500)),
            member_id=None,
            event_type=event_type,
            benchmark_symbol=_payload_str(payload, "benchmark_symbol") or "SPY",
            lookback_days=max(1, min(lookback_days, 1095)),
            trade_date_after=None,
            only_missing=True,
            retry_failed_status=None,
            retry_failed_statuses=retry_statuses,
        )
        return
    if job.job_type == "pnl_refresh":
        from app.services.feed_pnl_enrichment import process_feed_pnl_refresh_job

        payload = _payload_dict(job.payload_json)
        event_id = _payload_int(payload, "event_id", 0)
        if not event_id and isinstance(job.window_key, str) and job.window_key.startswith("event:"):
            try:
                event_id = int(job.window_key.split(":", 1)[1])
            except (IndexError, ValueError):
                event_id = 0
        if not event_id:
            raise RuntimeError("pnl_refresh_missing_event_id")
        process_feed_pnl_refresh_job(db, event_id=event_id)
        return
    if job.job_type == "priority_ticker_prewarm":
        payload = _payload_dict(job.payload_json)
        enqueue_priority_ticker_prewarm_jobs(
            db,
            symbol_limit=_payload_int(payload, "symbol_limit", 40),
            popular_limit=_payload_int(payload, "popular_limit", 15),
            source="priority_ticker_prewarm",
        )
        return
    if job.job_type == "profile":
        from app.main import _company_profile_snapshot_from_fmp

        _company_profile_snapshot_from_fmp(job.symbol or "")
        return
    raise RuntimeError(f"unsupported_job_type:{job.job_type}")


def _process_admin_data_source_shadow_job(db: Session, job: DataEnrichmentJob) -> None:
    payload = _payload_dict(job.payload_json)
    result = {
        **payload,
        "status": "dry_run_complete",
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "message": "Official-source shadow job acknowledged; no public feed promotion performed.",
    }
    job.payload_json = json.dumps(result, sort_keys=True)
    db.flush()


def _raise_for_retryable_provider_result(result: Any) -> None:
    if not isinstance(result, dict):
        return
    reason = str(result.get("reason") or "")
    if reason == "provider_timeout":
        raise RetryableProviderTimeout()
    if result.get('source') == 'finnhub' and (
        result.get('status') in {'unavailable', 'warming'} or result.get('stale')
    ):
        raise ReplacementRefreshUnavailable(reason or 'replacement_cache_stale')
    subsections = result.get("subsections")
    if isinstance(subsections, dict):
        reasons = {
            str(detail.get("reason_code") or "")
            for detail in subsections.values()
            if isinstance(detail, dict)
        }
        if reasons == {"provider_timeout"}:
            raise RetryableProviderTimeout()


def _window_bounds(window_key: str | None) -> tuple[str, str]:
    today = datetime.now(timezone.utc).date()
    if isinstance(window_key, str) and ":" in window_key and not window_key.startswith("technical:"):
        start_key, end_key = window_key.split(":", 1)
        if len(start_key) >= 10 and len(end_key) >= 10:
            return start_key[:10], end_key[:10]
    if isinstance(window_key, str) and window_key.startswith("technical:"):
        try:
            days = int(window_key.split(":", 1)[1].removesuffix("d"))
        except (IndexError, ValueError):
            days = 120
        return (today - timedelta(days=max(days - 1, 0))).isoformat(), today.isoformat()
    return (today - timedelta(days=119)).isoformat(), today.isoformat()


def _window_limit(window_key: str | None) -> int | None:
    if not isinstance(window_key, str) or not window_key.startswith("limit:"):
        return None
    try:
        return max(1, int(window_key.split(":", 1)[1]))
    except (IndexError, ValueError):
        return None


def _payload_limit(payload_json: str | None) -> int | None:
    if not payload_json:
        return None
    try:
        payload = json.loads(payload_json)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    raw = payload.get("limit")
    try:
        return max(1, int(raw))
    except (TypeError, ValueError):
        return None


def _payload_dict(payload_json: str | None) -> dict[str, Any]:
    if not payload_json:
        return {}
    try:
        payload = json.loads(payload_json)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _payload_int(payload: dict[str, Any], key: str, default: int) -> int:
    try:
        return int(payload.get(key, default))
    except (TypeError, ValueError):
        return default


def _payload_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    text = str(value).strip()
    return text or None
