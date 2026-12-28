from __future__ import annotations

import asyncio
import logging
import copy
import hashlib
import json
import math
import os
import random
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from statistics import mean, median
from time import perf_counter

from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from app.request_admission import acquire_without_blocking
from app.public_preview import public_preview
from app.services.response_memory_cache import ResponseMemoryCache

from fastapi import FastAPI, Depends, Query, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy import select, func, and_, or_, text, bindparam, String, Float, Integer, case, literal, inspect
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError, TimeoutError as SATimeoutError
from pydantic import BaseModel
import requests

from app.db import (
    Base,
    DATABASE_URL,
    SessionLocal,
    engine,
    ensure_ai_marketing_schema,
    ensure_analyst_consensus_schema,
    ensure_data_enrichment_jobs_schema,
    ensure_email_notification_schema,
    ensure_event_columns,
    ensure_fundamentals_cache_schema,
    ensure_fundamentals_snapshot_schema,
    ensure_house_annual_disclosure_schema,
    ensure_index_membership_metadata_schema,
    ensure_institutional_activity_schema,
    ensure_leaderboard_snapshot_schema,
    ensure_macro_positioning_schema,
    ensure_market_pressure_snapshot_schema,
    ensure_monitoring_alert_columns,
    ensure_outcome_ledger_schema,
    ensure_page_analytics_schema,
    ensure_provider_control_schema,
    ensure_provider_usage_schema,
    ensure_price_cache_volume_columns,
    ensure_quote_cache_market_cap_schema,
    ensure_reddit_ads_assistant_schema,
    ensure_research_claim_matching_schema,
    ensure_research_evidence_schema,
    ensure_research_memory_schema,
    ensure_search_and_insights_schema,
    ensure_search_entities_schema,
    ensure_strategy_storage_schema,
    ensure_ticker_meta_identity_schema,
    ensure_ticker_content_cache_schema,
    ensure_ticker_financials_cache_schema,
    ensure_trade_outcomes_amount_bigint,
    ensure_user_account_billing_schema,
    ensure_watchlist_item_target_schema,
    ensure_watchlist_delivery_indexes,
    get_db,
    is_database_locked_error,
)
from app.ingest.government_contracts import ensure_government_contracts_schema
from app.auth import SESSION_COOKIE_NAME, current_user, require_admin_user
from app.entitlements import (
    ENTITLEMENTS,
    current_entitlements,
    enforce_limit,
    entitlements_for_user,
    entitlement_payload,
    require_monitored_watchlist_source,
    require_feature,
    required_tier_for_feature,
    monitored_source_ids,
    seed_plan_config,
)
from app.rate_limit import rate_limit_notification_mutation, rate_limit_provider_backed
from app.request_priority import (
    RoutePriority,
    classify_request,
    get_request_context,
    reset_request_context,
    retry_after_for_priority,
    set_request_context,
)
from app.request_guards import (
    api_prefetch_response as _shared_api_prefetch_response,
    classify_user_agent as _shared_classify_user_agent,
    is_explicit_prefetch_request as _shared_is_explicit_prefetch_request,
    is_inactive_logged_out_api_request as _shared_is_inactive_logged_out_api_request,
    is_inactive_logged_out_ssr_request as _shared_is_inactive_logged_out_ssr_request,
    is_logged_out_direct_api_request as _shared_is_logged_out_direct_api_request,
    is_logged_out_bot_or_crawler_request as _shared_is_logged_out_bot_or_crawler_request,
    request_auth_state as _shared_request_auth_state,
    request_source as _shared_request_source,
    sanitize_referer as _shared_sanitize_referer,
)
from app.security.startup_checks import (
    DEFAULT_LOCAL_FRONTEND_ORIGINS as _DEFAULT_LOCAL_FRONTEND_ORIGINS,
    DEFAULT_PRODUCTION_FRONTEND_ORIGINS as _DEFAULT_PRODUCTION_FRONTEND_ORIGINS,
    cors_allowed_origins,
    is_production,
    runtime_environment,
    split_origins,
    validate_startup_security_config,
)
from app.services.email_templates import seed_default_email_templates
from app.models import (
    AppSetting,
    CongressMemberAlias,
    ConfirmationMonitoringEvent,
    ConfirmationMonitoringSnapshot,
    ConfirmationMethodologyVersion,
    ConfirmationScoreSnapshot,
    Event,
    Filing,
    FundamentalsCache,
    HouseAnnualDisclosureDocument,
    HouseAnnualDisclosureHolding,
    Member,
    MonitoringAlert,
    MonitoringSourcePreference,
    NotificationSubscription,
    PriceCache,
    QuoteCache,
    ReplicatedPortfolioRun,
    SavedScreen,
    Security,
    StrategyDefinition,
    StrategySubscription,
    DataEnrichmentJob,
    TickerContentCache,
    TickerContextBundleCache,
    TickerFinancialsCache,
    TickerMeta,
    TradeOutcome,
    Transaction,
    UserAccount,
    Watchlist,
    WatchlistItem,
    WatchlistViewState,
)
from app.ingest_congress_recent import CONGRESS_RECENT_STATUS_KEY
from app.routers.accounts import router as accounts_router
from app.routers.analyst_consensus import router as analyst_consensus_router
from app.routers.backtests import router as backtests_router
from app.routers.contact import router as contact_router
from app.routers.custom_alert_rules import router as custom_alert_rules_router
from app.routers.debug import router as debug_router
from app.routers.event_calendar import router as event_calendar_router
from app.routers.institutional import router as institutional_router
from app.routers.options_calculator import router as options_calculator_router
from app.routers.institutional_ingest_admin import router as institutional_ingest_admin_router
from app.routers.market_pressure import router as market_pressure_router
from app.routers.notifications import router as notifications_router
from app.routers.ai_marketing import router as ai_marketing_router
from app.routers.growth_video import router as growth_video_router
from app.routers.research_briefs import router as research_briefs_router
from app.routers.research_claim_matching import router as research_claim_matching_router
from app.routers.research_evidence import router as research_evidence_router
from app.routers.research_memory import router as research_memory_router
from app.routers.operational_intelligence import router as operational_intelligence_router
from app.routers.reddit_ads_assistant import router as reddit_ads_assistant_router
from app.routers.saved_screens import router as saved_screens_router
from app.routers.screener import router as screener_router
from app.routers.top_stocks import router as top_stocks_router
from app.routers.leaderboards import router as leaderboard_snapshots_router
from app.services.leaderboard_snapshots import CONGRESS_LEADERBOARD_KEY, read_leaderboard_snapshot
from app.routers.strategies import router as strategies_router
from app.routers.events import (
    _cap_feed_quote_symbols,
    _enrich_payload_company_name as _enrich_event_payload_company_name,
    _event_cik as _event_payload_cik,
    _event_symbol as _event_payload_symbol,
    _insider_filing_date,
    _insider_trade_row,
    _load_insider_events_for_cik,
    _ticker_meta_with_security_names,
    router as events_router,
)
from app.routers.signals import (
    CONGRESS_SIGNAL_DEFAULTS,
    INSIDER_DEFAULTS,
    _query_unified_signals,
    router as signals_router,
)
from app.clients.fmp import FMP_BASE_URL
from app.services.price_lookup import (
    ensure_fresh_price_history,
    get_expected_latest_market_date,
    get_close_for_date_or_prior,
    get_daily_close_series_with_fallback,
    get_daily_volume_series_from_provider,
    get_eod_close,
    get_eod_close_series,
    get_intraday_chart_series_with_fallback,
    is_price_history_stale,
)
from app.services.quote_lookup import get_current_prices, get_current_prices_db, get_current_prices_meta_db, persisted_quote_metadata, public_quote_metadata
from app.clients.massive_stocks import selected as massive_stocks_selected
from app.services.custom_alert_rules import ensure_default_intraday_price_move_alert
from app.services.notifications import upsert_subscription
from app.services.watchlist_delivery import WATCHLIST_ALERT_CATEGORIES
from app.services.data_enrichment_queue import enqueue_data_enrichment_job
from app.services.government_contracts import get_government_contracts_for_symbol
from app.services.government_contracts import get_government_contracts_summary
from app.services.government_departments import canonical_department_name, get_department_profile, list_departments
from app.services.profile_overviews import (
    SummaryBatch,
    congress_overview as build_congress_overview,
    departments_overview as build_departments_overview,
    insiders_overview as build_insiders_overview,
    institutions_overview as build_institutions_overview,
    profiles_summary as build_profiles_summary,
    with_institutional_card,
)
from app.services.congress_metadata import get_congress_metadata_resolver
from app.services.congress_assets import (
    CONGRESS_DISCLOSURE_EVENT_TYPES,
    CONGRESS_NON_EQUITY_EVENT_TYPES,
    canonical_asset_class_value,
    classify_congress_disclosure_asset,
)
from app.services.returns import signed_return_pct
from app.services.trade_outcomes import (
    count_member_trade_outcomes,
    dedupe_member_trade_outcomes,
    get_member_trade_outcomes,
    rank_extreme_trade_outcomes,
)
from app.services.trade_outcome_display import (
    normalize_trade_side,
    trade_outcome_display_row,
    trade_outcome_display_metrics,
    trade_outcome_logical_key,
)
from app.services.congress_outcome_eligibility import congress_equity_outcome_eligibility
from app.services.foreign_trade_normalization import normalize_insider_price
from app.services.profile_performance_curve import build_normalized_profile_curve, build_timeline_dates, load_profile_price_close_maps
from app.services.replicated_portfolios import PORTFOLIO_METHODOLOGY_VERSION, latest_replicated_portfolio_payload
from app.services.signal_score import calculate_smart_score
from app.services.analyst_consensus import compare_consensus_payload
from app.services.confirmation_metrics import get_confirmation_metrics_for_symbols
from app.services.event_activity_filters import insider_visibility_clause
from app.services.confirmation_score import (
    confirmation_score_bundle_from_source_contexts,
    confirmation_score_bundle_from_source_payloads,
    inactive_confirmation_score_bundle,
    redact_confirmation_bundle_sources,
    slim_confirmation_score_bundle,
    with_confirmation_score_history,
)
from app.services.ticker_decision_layer import build_ticker_decision_layer
from app.services.cross_source_divergence import (
    build_cross_source_divergence,
    cross_source_divergence_enabled,
    public_cross_source_divergence,
)
from app.services.historical_similarity import (
    build_similar_historical_setups,
    public_similar_historical_setups,
    similar_historical_setups_enabled,
)
from app.services.options_flow import unavailable_options_flow_summary
from app.services.confirmation_context import build_confirmation_score_context, build_ticker_confirmation_context
from app.services.macro_positioning import (
    get_macro_positioning_feed,
    get_insights_macro_positioning,
    get_macro_positioning_summary,
    locked_macro_positioning_feed_payload,
    locked_insights_macro_positioning_payload,
    locked_macro_positioning_summary,
    unavailable_macro_positioning_summary,
)
from app.services.signal_freshness import build_signal_freshness_bundle
from app.services.technical_indicators import _ema as _technical_ema
from app.services.technical_indicators import _rsi as _technical_rsi
from app.services.technical_indicators import build_ticker_technical_indicators
from app.services.ticker_events import (
    GOVERNMENT_CONTRACT_EVENT_TYPES,
    select_visible_ticker_events,
    ticker_event_date_key,
)
from app.services.ticker_identity import resolve_ticker_identity, safe_company_identity_candidate
from app.services.confirmation_monitoring import (
    event_to_dict as confirmation_monitoring_event_to_dict,
    refresh_watchlist_confirmation_monitoring,
)
from app.services.outcome_ledger import (
    OUTCOME_HORIZONS,
    capture_live_confirmation_score_snapshot,
    cached_public_outcome_ledger_payload,
    get_outcome_snapshot_detail,
    list_outcome_snapshots,
    outcome_ledger_enabled,
    outcome_ledger_summary,
    outcome_ledger_status,
    public_outcome_ledger_cache_key,
    store_public_outcome_ledger_payload,
)
from app.services.outcome_integrity import canonical_price_path
from app.services.monitoring_alerts import (
    alert_to_dict as monitoring_alert_to_dict,
    ensure_alerts_for_saved_screen_events,
    event_matches_watchlist,
    mark_alert_read,
    dismiss_alerts,
    mark_alerts_read,
    mark_alerts_unread,
    mark_alert_unread,
    mark_source_read,
    mark_source_unread,
    mark_watchlist_source_read,
    mark_watchlist_source_unread,
    recent_alerts,
    refresh_watchlist_alerts,
    unread_count,
    unread_count_by_source,
    watchlist_unread_count,
    watchlist_unread_counts,
    watchlist_unread_summary,
    watchlist_matching_event_ids_for_target,
)
from app.services.why_now import build_why_now_bundle
from app.services.ticker_meta import get_cik_meta, get_ticker_meta, normalize_cik
from app.services.insights_snapshots import get_insights_headlines, get_insights_snapshot, refresh_insights_snapshot
from app.services.insights_quote_overview import get_insights_quote_overview
from app.services.fmp_news import get_insights_category_news, get_press_releases, get_sec_filings, get_stock_news
from app.services.fundamentals_cache import (
    selected_fundamentals_provider,
    fetch_fundamentals_for_symbol,
    fundamentals_source_diagnostics,
    fundamentals_summary_from_cache_row,
    unavailable_fundamentals_summary,
    upsert_fundamentals_cache,
)
from app.services.ticker_financials import get_ticker_financials
from app.services.ticker_valuation import get_ticker_valuation
from app.services.ticker_hydration import request_ticker_hydration, ticker_hydration_status
from app.services.ticker_content_cache import db_ticker_content_cache_get, ticker_content_cache_summary
from app.services.public_ticker_snapshot import AmbiguousPublicInstrument, PublicTickerLookup
from app.services.seo_snapshots import get_seo_snapshot, list_indexable_seo_snapshots
from app.services.provider_usage import (
    ProviderUnavailable,
    ensure_fmp_live_allowed,
    reason_from_exception,
    record_cache_hit,
    record_cache_miss,
    record_fallback,
    record_provider_response,
)
from app.services.provider_settings import cleanup_invalid_provider_settings, seed_default_provider_settings
from app.utils.symbols import normalize_symbol
from app.services.feed_cache_epoch import current_feed_events_epoch

logger = logging.getLogger(__name__)

_CONGRESS_IDENTITY_CACHE: dict[tuple, dict] = {}
_TICKER_QUOTE_SNAPSHOT_CACHE: dict[str, tuple[float, dict]] = {}
_TICKER_INTRADAY_PRICE_VOLUME_CACHE: dict[str, tuple[float, dict]] = {}
_TICKER_RATIOS_TTM_CACHE: dict[str, tuple[float, dict]] = {}
_TICKER_PROFILE_SNAPSHOT_CACHE: dict[str, tuple[float, dict]] = {}
_TICKER_MARKET_CAP_SNAPSHOT_CACHE: dict[str, tuple[float, dict]] = {}
_TICKER_BENCHMARK_SYMBOL = "SPY"
_TICKER_BENCHMARK_LABEL = "S&P 500 (SPY)"
CONFIRMATION_SIGNAL_WINDOW_DAYS = 30
_TICKER_IDENTITY_MANUAL_ALIASES = {
    "INFQ": "Infleqtion Inc.",
    "NBIS": "Nebius Group N.V.",
}
BAD_EVENT_IDENTITY_LABELS = {
    "congress_trade",
    "congress_treasury_trade",
    "congress_crypto_trade",
    "insider_trade",
    "institutional_buy",
    "institutional_accumulation",
    "institutional_distribution",
    "new_institutional_position",
    "major_holder_reduction",
    "major_holder_exit",
    "cluster_accumulation",
    "cluster_distribution",
    "smart_money_confirmation",
    "crowded_long",
    "contrarian_accumulation",
    "government_contract",
    "event",
    "security",
}


class _LeaderboardPerfTracker:
    """Lightweight per-request perf tracker for leaderboard stages."""

    def __init__(self, *, mode: str, lookback_days: int, min_trades: int, limit: int):
        self.mode = mode
        self.lookback_days = lookback_days
        self.min_trades = min_trades
        self.limit = limit
        self._t0 = perf_counter()
        self._stage_start = self._t0
        self._stages: list[dict] = []

    def stage(self, name: str, rows: int | None = None) -> None:
        now = perf_counter()
        elapsed_ms = round((now - self._stage_start) * 1000, 2)
        entry = {"stage": name, "elapsed_ms": elapsed_ms}
        if rows is not None:
            entry["rows"] = rows
        self._stages.append(entry)
        logger.info(
            "leaderboard_stage mode=%s lookback_days=%s min_trades=%s limit=%s stage=%s rows=%s elapsed_ms=%.2f",
            self.mode,
            self.lookback_days,
            self.min_trades,
            self.limit,
            name,
            rows if rows is not None else "na",
            elapsed_ms,
        )
        self._stage_start = now

    def finish(self, *, result_rows: int) -> None:
        total_elapsed_ms = round((perf_counter() - self._t0) * 1000, 2)
        logger.info(
            "leaderboard_perf mode=%s lookback_days=%s min_trades=%s limit=%s result_rows=%s total_elapsed_ms=%.2f stages=%s",
            self.mode,
            self.lookback_days,
            self.min_trades,
            self.limit,
            result_rows,
            total_elapsed_ms,
            self._stages,
        )

def _cap_symbols(symbols: set[str]) -> list[str]:
    try:
        limit = int(os.getenv("MAX_SYMBOLS_PER_REQUEST", "25"))
    except ValueError:
        limit = 25
    return sorted(symbols)[: max(limit, 1)]


def _parse_numeric(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        parsed = float(value)
        return parsed if parsed == parsed else None
    if isinstance(value, str):
        cleaned = value.replace("$", "").replace(",", "").strip()
        if not cleaned:
            return None
        try:
            return float(cleaned)
        except Exception:
            return None
    return None


def _estimated_trade_value(amount_min: object, amount_max: object) -> float | None:
    min_value = _parse_numeric(amount_min)
    max_value = _parse_numeric(amount_max)
    if min_value is not None and max_value is not None:
        return (min_value + max_value) / 2
    return max_value if max_value is not None else min_value


def _estimated_shares(amount_min: object, amount_max: object, estimated_price: object) -> float | None:
    price = _parse_numeric(estimated_price)
    trade_value = _estimated_trade_value(amount_min, amount_max)
    if price is None or price <= 0 or trade_value is None or trade_value <= 0:
        return None
    return trade_value / price


def _congress_baseline_map_for_symbols(
    db: Session,
    symbols: list[str],
    *,
    baseline_days: int = 365,
    min_baseline_count: int = 3,
) -> dict[str, tuple[float, int]]:
    normalized_symbols = sorted({normalized for symbol in symbols if (normalized := normalize_symbol(symbol))})
    if not normalized_symbols:
        return {}

    baseline_since = datetime.now(timezone.utc) - timedelta(days=baseline_days)
    baseline_sq = text(
        """
        SELECT symbol,
               AVG(amount_max) AS median_amount_max,
               COUNT(*) AS baseline_count
        FROM events
        WHERE event_type='congress_trade'
          AND amount_max IS NOT NULL
          AND symbol IS NOT NULL
          AND ts >= :baseline_since
        GROUP BY symbol
        """
    ).bindparams(bindparam("baseline_since", baseline_since)).columns(
        symbol=String,
        median_amount_max=Float,
        baseline_count=Integer,
    ).subquery()

    rows = db.execute(
        select(
            baseline_sq.c.symbol,
            baseline_sq.c.median_amount_max,
            baseline_sq.c.baseline_count,
        ).where(baseline_sq.c.symbol.in_(normalized_symbols))
    ).all()

    return {
        row.symbol: (float(row.median_amount_max), int(row.baseline_count))
        for row in rows
        if row.symbol and row.median_amount_max and int(row.baseline_count or 0) >= min_baseline_count
    }


def _feed_entry_price_for_event(
    db: Session,
    event: Event,
    payload: dict,
    price_memo: dict[tuple[str, str], float | None],
) -> tuple[str, float | None, float | None]:
    if event.event_type in CONGRESS_NON_EQUITY_EVENT_TYPES:
        return "", None, None
    sym = (event.symbol or payload.get("symbol") or "").strip().upper()
    if event.event_type == "congress_trade":
        trade_date = payload.get("trade_date") or payload.get("transaction_date")
        eligibility = congress_equity_outcome_eligibility(
            event_type=event.event_type,
            symbol=sym,
            payload=payload,
            trade_date=trade_date,
            side=event.trade_type or event.transaction_type,
            amount_min=event.amount_min,
            amount_max=event.amount_max,
        )
        if eligibility.eligible and sym and trade_date:
            key = (sym, trade_date)
            if key not in price_memo:
                price_memo[key] = get_eod_close(db, sym, trade_date)
            entry_price = price_memo[key]
        else:
            entry_price = None
        return sym, entry_price, entry_price

    if event.event_type == "insider_trade":
        trade_date = payload.get("transaction_date") or payload.get("trade_date")
        normalized = normalize_insider_price(symbol=sym, payload=payload, trade_date=trade_date)
        if normalized.is_comparable:
            return sym, normalized.display_price, None

        if sym and trade_date:
            key = (sym, trade_date)
            if key not in price_memo:
                price_memo[key] = get_eod_close(db, sym, trade_date)
            entry_price = price_memo[key]
            if entry_price is not None and entry_price > 0:
                return sym, entry_price, None

    return sym, None, None

def _extract_district(member: Member) -> str | None:
    if (member.chamber or "").lower() != "house":
        return None
    bioguide = (member.bioguide_id or "").upper()
    if not bioguide.startswith("FMP_HOUSE_"):
        return None
    suffix = bioguide[len("FMP_HOUSE_"):]
    if len(suffix) < 4:
        return None
    state = suffix[:2]
    district = suffix[2:]
    if not state.isalpha() or not district.isdigit():
        return None
    return district


def _member_payload(member: Member) -> dict:
    return {
        "bioguide_id": member.bioguide_id,
        "member_id": member.id,
        "name": f"{member.first_name or ''} {member.last_name or ''}".strip(),
        "party": member.party,
        "state": member.state,
        "district": _extract_district(member),
        "chamber": member.chamber,
    }

def _top_member_payload(member: Member) -> dict:
    member_identifier = (member.bioguide_id or "").strip()
    payload = {
        "member_id": member_identifier,
        "name": f"{member.first_name or ''} {member.last_name or ''}".strip(),
        "party": member.party,
        "state": member.state,
        "district": _extract_district(member),
        "chamber": member.chamber,
    }
    if member_identifier and not member_identifier.upper().startswith("FMP_"):
        payload["bioguide_id"] = member_identifier
    return payload


def _member_full_name(member: Member) -> str:
    return f"{member.first_name or ''} {member.last_name or ''}".strip()


def _normalize_name(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9 ]+", " ", value.upper())
    return re.sub(r"\s+", " ", cleaned).strip()


def _clean_metadata_value(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _normalize_party(value: str | None) -> str | None:
    cleaned = _clean_metadata_value(value)
    if not cleaned:
        return None

    normalized = re.sub(r"[^A-Za-z]", "", cleaned).upper()
    if normalized in {"D", "DEM", "DEMOCRAT", "DEMOCRATIC"}:
        return "DEMOCRAT"
    if normalized in {"R", "REP", "REPUBLICAN"}:
        return "REPUBLICAN"
    if normalized in {"I", "IND", "INDEPENDENT", "INDEPENDENCE"}:
        return "INDEPENDENT"
    return cleaned.upper()


def _merge_member_metadata(
    target: dict,
    chamber: str | None,
    party: str | None,
    state: str | None = None,
) -> None:
    resolved_chamber = _clean_metadata_value(chamber)
    resolved_party = _normalize_party(party)
    resolved_state = _clean_metadata_value(state)

    if not target.get("chamber") and resolved_chamber:
        target["chamber"] = resolved_chamber
    if not target.get("party") and resolved_party:
        target["party"] = resolved_party
    if not target.get("state") and resolved_state:
        target["state"] = resolved_state


def _slug_to_name(slug: str) -> str:
    return _normalize_name(slug.replace("_", " "))


def _legacy_member_identity_parts(member_id: str) -> dict[str, str | None]:
    raw = (member_id or "").strip()
    upper = raw.upper()
    if not upper.startswith("FMP_"):
        return {
            "chamber": None,
            "state": None,
            "house_district": None,
            "full_name": None,
            "first_name": None,
            "last_name": None,
        }

    chunks = [chunk for chunk in upper.split("_") if chunk]
    chamber = chunks[1].lower() if len(chunks) > 1 else None
    state = chunks[2] if len(chunks) > 2 else None
    house_district = None
    first_name = None
    last_name = None
    full_name = None

    if chamber == "house" and state and len(state) >= 4 and state[:2].isalpha() and state[2:].isdigit():
        house_district = state
        state = state[:2]
    elif chamber == "house" and state and len(chunks) > 3 and chunks[3].isdigit():
        house_district = f"{state}{chunks[3]}"

    name_start = 3
    if len(chunks) > 4 and chunks[3].isdigit():
        name_start = 4
    name_tokens = chunks[name_start:]
    if name_tokens:
        titled = [token.title() for token in name_tokens]
        first_name = titled[0]
        last_name = titled[-1] if len(titled) > 1 else titled[0]
        full_name = " ".join(titled)

    return {
        "chamber": chamber,
        "state": state,
        "house_district": house_district,
        "full_name": full_name,
        "first_name": first_name,
        "last_name": last_name,
    }


def _resolve_member_legacy_compat(db: Session, requested_member_id: str) -> Member | None:
    member_id = (requested_member_id or "").strip()
    if not member_id:
        return None

    direct = db.execute(select(Member).where(Member.bioguide_id == member_id)).scalar_one_or_none()
    if direct:
        return direct

    case_insensitive = db.execute(
        select(Member).where(func.lower(Member.bioguide_id) == member_id.lower())
    ).scalar_one_or_none()
    if case_insensitive:
        logger.info(
            "member_profile legacy fallback hit: id_casefold requested=%s resolved=%s",
            member_id,
            case_insensitive.bioguide_id,
        )
        return case_insensitive

    legacy_parts = _legacy_member_identity_parts(member_id)
    if member_id.upper().startswith("FMP_"):
        try:
            metadata = get_congress_metadata_resolver()
            resolved = metadata.resolve(
                bioguide_id=member_id,
                first_name=legacy_parts["first_name"],
                last_name=legacy_parts["last_name"],
                full_name=legacy_parts["full_name"],
                chamber=legacy_parts["chamber"],
                state=legacy_parts["state"],
                house_district=legacy_parts["house_district"],
            )
            if resolved and resolved.bioguide_id:
                canonical = db.execute(
                    select(Member).where(Member.bioguide_id == resolved.bioguide_id)
                ).scalar_one_or_none()
                if canonical:
                    logger.info(
                        "member_profile legacy fallback hit: metadata requested=%s resolved=%s",
                        member_id,
                        canonical.bioguide_id,
                    )
                    return canonical
        except Exception:
            logger.warning(
                "member_profile legacy fallback metadata lookup failed for requested=%s",
                member_id,
                exc_info=True,
            )

    event_hint = db.execute(
        select(Event.member_name, Event.chamber, Event.party)
        .where(Event.member_bioguide_id == member_id)
        .order_by(Event.id.desc())
        .limit(1)
    ).first()
    outcome_hint = db.execute(
        select(TradeOutcome.member_name)
        .where(TradeOutcome.member_id == member_id)
        .order_by(TradeOutcome.id.desc())
        .limit(1)
    ).first()
    hinted_name = (event_hint.member_name if event_hint else None) or (outcome_hint.member_name if outcome_hint else None)
    normalized_name = _normalize_name(hinted_name or "")
    if normalized_name:
        members = db.execute(select(Member)).scalars().all()
        matched = [member for member in members if _normalize_name(_member_full_name(member)) == normalized_name]
        if event_hint and event_hint.chamber:
            narrowed = [m for m in matched if (m.chamber or "").lower() == (event_hint.chamber or "").lower()]
            if narrowed:
                matched = narrowed
        if matched:
            logger.info(
                "member_profile legacy fallback hit: event/outcome hint requested=%s resolved=%s",
                member_id,
                matched[0].bioguide_id,
            )
            return matched[0]

    return None



def _resolve_member_analytics_aliases(db: Session, requested_member_id: str) -> tuple[Member | None, list[str]]:
    requested = (requested_member_id or "").strip()
    if not requested:
        return None, []

    aliases: set[str] = {requested}
    resolved_member = _resolve_member_legacy_compat(db, requested)
    if resolved_member and resolved_member.bioguide_id:
        aliases.add(resolved_member.bioguide_id)

    full_name = _member_full_name(resolved_member) if resolved_member else None
    if full_name:
        lower_name = full_name.lower()

        outcome_alias_rows = db.execute(
            select(TradeOutcome.member_id)
            .where(TradeOutcome.member_id.is_not(None))
            .where(func.lower(TradeOutcome.member_name) == lower_name)
            .group_by(TradeOutcome.member_id)
        ).all()
        for (candidate_id,) in outcome_alias_rows:
            if candidate_id:
                aliases.add(candidate_id)

        event_alias_query = (
            select(Event.member_bioguide_id)
            .where(Event.member_bioguide_id.is_not(None))
            .where(func.lower(Event.member_name) == lower_name)
        )
        if resolved_member and resolved_member.chamber:
            event_alias_query = event_alias_query.where(func.lower(Event.chamber) == (resolved_member.chamber or "").lower())
        event_alias_rows = db.execute(event_alias_query.group_by(Event.member_bioguide_id)).all()
        for (candidate_id,) in event_alias_rows:
            if candidate_id:
                aliases.add(candidate_id)

    alias_list = sorted(aliases)
    if len(alias_list) > 1 or (resolved_member and requested != (resolved_member.bioguide_id or requested)):
        logger.info(
            "member_analytics alias resolution hit: requested=%s canonical=%s aliases=%s",
            requested,
            resolved_member.bioguide_id if resolved_member else None,
            alias_list,
        )

    return resolved_member, alias_list


def _congress_identity_cache_key(db: Session, normalized_chamber: str) -> tuple:
    members_q = select(func.max(Member.id), func.count(Member.id)).where(Member.bioguide_id.is_not(None))
    if normalized_chamber in {"house", "senate"}:
        members_q = members_q.where(func.lower(Member.chamber) == normalized_chamber)
    members_max_id, members_count = db.execute(members_q).one()
    events_max_id = db.execute(
        select(func.max(Event.id)).where(Event.event_type == "congress_trade")
    ).scalar_one()
    outcomes_max_id = db.execute(select(func.max(TradeOutcome.id))).scalar_one()
    return (
        normalized_chamber,
        int(members_count or 0),
        int(members_max_id or 0),
        int(events_max_id or 0),
        int(outcomes_max_id or 0),
    )


def _build_congress_identity_snapshot(db: Session, normalized_chamber: str) -> dict:
    members_q = select(Member).where(Member.bioguide_id.is_not(None))
    if normalized_chamber in {"house", "senate"}:
        members_q = members_q.where(func.lower(Member.chamber) == normalized_chamber)
    members = db.execute(members_q).scalars().all()

    logical_member_aliases: dict[str, set[str]] = {}
    logical_member_profiles: dict[str, Member] = {}
    all_aliases: set[str] = set()
    for member in members:
        resolved_member, aliases = _resolve_member_analytics_aliases(db, member.bioguide_id)
        logical_member_id = (
            resolved_member.bioguide_id
            if resolved_member and resolved_member.bioguide_id
            else member.bioguide_id
        )
        if not logical_member_id:
            continue

        member_choice = _prefer_member_identity(resolved_member, member)
        logical_member_profiles[logical_member_id] = _prefer_member_identity(
            member_choice,
            logical_member_profiles.get(logical_member_id),
        ) or member
        logical_aliases = logical_member_aliases.setdefault(logical_member_id, set())
        if member.bioguide_id:
            logical_aliases.add(member.bioguide_id)
        if resolved_member and resolved_member.bioguide_id:
            logical_aliases.add(resolved_member.bioguide_id)
        logical_aliases.update(aliases or [member.bioguide_id])
        all_aliases.update(logical_aliases)

    merged_logical_aliases: dict[str, set[str]] = {}
    merged_logical_profiles: dict[str, Member] = {}
    alias_to_group_key: dict[str, str] = {}

    for logical_member_id, aliases_set in logical_member_aliases.items():
        aliases = {alias for alias in aliases_set if alias}
        if logical_member_id:
            aliases.add(logical_member_id)
        if not aliases:
            continue

        group_keys = {alias_to_group_key[alias] for alias in aliases if alias in alias_to_group_key}
        if logical_member_id in merged_logical_aliases:
            group_keys.add(logical_member_id)

        if group_keys:
            target_group_key = sorted(
                group_keys,
                key=lambda value: (_is_legacy_fmp_member_id(value), value),
            )[0]
        else:
            target_group_key = logical_member_id

        target_aliases = merged_logical_aliases.setdefault(target_group_key, set())
        target_aliases.update(aliases)

        chosen_profile = _prefer_member_identity(
            logical_member_profiles.get(logical_member_id),
            merged_logical_profiles.get(target_group_key),
        )
        if chosen_profile is not None:
            merged_logical_profiles[target_group_key] = chosen_profile

        for group_key in sorted(group_keys):
            if group_key == target_group_key:
                continue
            existing_aliases = merged_logical_aliases.pop(group_key, set())
            target_aliases.update(existing_aliases)
            existing_profile = merged_logical_profiles.pop(group_key, None)
            preferred_profile = _prefer_member_identity(existing_profile, merged_logical_profiles.get(target_group_key))
            if preferred_profile is not None:
                merged_logical_profiles[target_group_key] = preferred_profile

        for alias in target_aliases:
            alias_to_group_key[alias] = target_group_key

    profile_rows: dict[str, dict[str, str | None]] = {}
    for group_key, member in merged_logical_profiles.items():
        profile_rows[group_key] = {
            "member_name": _member_full_name(member) or group_key,
            "member_slug": group_key,
            "chamber": _clean_metadata_value(member.chamber),
            "party": _normalize_party(member.party),
            "state": _clean_metadata_value(member.state),
        }

    return {
        "candidate_member_count": len(members),
        "logical_member_count": len(logical_member_aliases),
        "merged_group_count": len(merged_logical_aliases),
        "all_aliases": sorted(alias for alias in all_aliases if alias),
        "alias_to_group_key": alias_to_group_key,
        "merged_aliases": {
            key: tuple(sorted(alias for alias in aliases if alias))
            for key, aliases in merged_logical_aliases.items()
        },
        "profiles": profile_rows,
    }


def _get_congress_identity_snapshot(db: Session, normalized_chamber: str) -> tuple[dict, bool]:
    cache_key = _congress_identity_cache_key(db, normalized_chamber)
    cached = _CONGRESS_IDENTITY_CACHE.get(cache_key)
    if cached is not None:
        return cached, True

    snapshot = _build_congress_identity_snapshot(db, normalized_chamber)
    _CONGRESS_IDENTITY_CACHE.clear()
    _CONGRESS_IDENTITY_CACHE[cache_key] = snapshot
    return snapshot, False


def _is_legacy_fmp_member_id(member_id: str | None) -> bool:
    normalized = (member_id or "").strip().upper()
    return normalized.startswith("FMP_")


_ORPHANED_FMP_COMMA_FRAGMENT_MEMBER_IDS = {
    "FMP_SENATE_XX_JUSTICE_II",
    "__JAMES_CONLEY_(SENATOR)",
    "FMP_SENATE_XX_MORENO",
    "_BERNARDO_(SENATOR)",
}


def _is_orphaned_fmp_comma_fragment_member_id(member_id: str | None) -> bool:
    return (member_id or "").strip().upper() in _ORPHANED_FMP_COMMA_FRAGMENT_MEMBER_IDS


def _prefer_member_identity(candidate: Member | None, current: Member | None) -> Member | None:
    if candidate is None:
        return current
    if current is None:
        return candidate

    candidate_is_canonical = not _is_legacy_fmp_member_id(candidate.bioguide_id)
    current_is_canonical = not _is_legacy_fmp_member_id(current.bioguide_id)
    if candidate_is_canonical and not current_is_canonical:
        return candidate
    if current_is_canonical and not candidate_is_canonical:
        return current

    return candidate


def _normalized_trade_side_sql(trade_type_column):
    normalized = func.lower(func.trim(func.coalesce(trade_type_column, "")))
    return case(
        (normalized.in_(["sale", "s-sale", "sell", "s"]), literal("sale")),
        (normalized.in_(["purchase", "p-purchase", "buy", "p"]), literal("purchase")),
        else_=normalized,
    )


def _leaderboard_sort_value_sql(columns, normalized_sort: str):
    if normalized_sort == "trade_count":
        return columns.trade_count_total
    if normalized_sort == "avg_return":
        return func.coalesce(columns.avg_return, float("-inf"))
    if normalized_sort == "win_rate":
        return func.coalesce(columns.win_rate, float("-inf"))
    return func.coalesce(columns.avg_alpha, float("-inf"))


PUBLIC_LEADERBOARD_MAX_ABS_OUTCOME_PCT = 1000.0


def _public_leaderboard_scored_outcome_condition_sql(columns):
    return and_(
        columns.scoring_status == "ok",
        columns.return_pct.is_not(None),
        func.abs(columns.return_pct) <= PUBLIC_LEADERBOARD_MAX_ABS_OUTCOME_PCT,
        or_(
            columns.alpha_pct.is_(None),
            func.abs(columns.alpha_pct) <= PUBLIC_LEADERBOARD_MAX_ABS_OUTCOME_PCT,
        ),
    )


def _is_public_leaderboard_trade_outcome(row: TradeOutcome) -> bool:
    if row.scoring_status != "ok":
        return False
    display_metrics = trade_outcome_display_metrics(row)
    values = [display_metrics.return_pct]
    if display_metrics.alpha_pct is not None:
        values.append(display_metrics.alpha_pct)
    for value in values:
        if value is None:
            return False
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(numeric) or abs(numeric) > PUBLIC_LEADERBOARD_MAX_ABS_OUTCOME_PCT:
            return False
    return True


def _normalize_portfolio_leaderboard_sort(sort: str | None) -> str:
    normalized = (sort or "alpha_pct").strip().lower()
    aliases = {
        "total_return": "total_return_pct",
        "return": "total_return_pct",
        "alpha": "alpha_pct",
        "cagr": "cagr_pct",
        "sharpe": "sharpe_ratio",
        "max_drawdown": "max_drawdown_pct",
        "drawdown": "max_drawdown_pct",
        "win_rate": "win_rate_pct",
        "positions": "positions_count",
        "trade_count": "positions_count",
        "skipped_events": "skipped_events_count",
        "skipped": "skipped_events_count",
    }
    normalized = aliases.get(normalized, normalized)
    valid_sorts = {
        "total_return_pct",
        "alpha_pct",
        "cagr_pct",
        "sharpe_ratio",
        "max_drawdown_pct",
        "win_rate_pct",
        "positions_count",
        "skipped_events_count",
    }
    return normalized if normalized in valid_sorts else "alpha_pct"


def _portfolio_sort_lower_is_better(normalized_sort: str) -> bool:
    return normalized_sort in {"max_drawdown_pct", "skipped_events_count"}


def _portfolio_run_curve_quality_status(run: ReplicatedPortfolioRun) -> str:
    if run.status_message:
        try:
            parsed = json.loads(run.status_message)
            diagnostics = parsed.get("curve_diagnostics") if isinstance(parsed, dict) else None
            status = diagnostics.get("curve_quality_status") if isinstance(diagnostics, dict) else None
            normalized = str(status or "").strip().lower()
            if normalized in {"good", "warning", "poor"}:
                return normalized
        except Exception:
            pass
    return "good"


def _portfolio_run_status_payload(run: ReplicatedPortfolioRun) -> dict:
    if not run.status_message:
        return {}
    try:
        parsed = json.loads(run.status_message)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _is_finite_portfolio_number(value: object) -> bool:
    try:
        numeric = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    return math.isfinite(numeric)


def _is_positive_portfolio_number(value: object) -> bool:
    try:
        numeric = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    return math.isfinite(numeric) and numeric > 0


def _portfolio_run_public_safety_flags(run: ReplicatedPortfolioRun) -> list[str]:
    flags: list[str] = []
    payload = _portfolio_run_status_payload(run)
    diagnostics = payload.get("curve_diagnostics") if isinstance(payload, dict) else {}
    warmup = payload.get("warmup_diagnostics") if isinstance(payload, dict) else {}
    effective_window = payload.get("effective_window") if isinstance(payload, dict) else {}
    diagnostics = diagnostics if isinstance(diagnostics, dict) else {}
    warmup = warmup if isinstance(warmup, dict) else {}
    effective_window = effective_window if isinstance(effective_window, dict) else {}

    positions_count = int(run.positions_count or 0)
    starting_value = run.starting_value
    ending_value = run.ending_value
    benchmark_ending_value = run.benchmark_ending_value
    max_single_day_jump = abs(float(diagnostics.get("max_single_day_return_jump_pct") or 0.0))

    if run.status != "ok":
        flags.append("run_status_not_ok")
    if run.methodology_version != PORTFOLIO_METHODOLOGY_VERSION:
        flags.append("stale_methodology")
    if int(run.points_count or 0) <= 0:
        flags.append("no_chart_points")
    if not all(
        _is_finite_portfolio_number(value)
        for value in (run.total_return_pct, run.cagr_pct, run.alpha_pct, run.benchmark_return_pct)
    ):
        flags.append("missing_return_fields")
    if not all(
        _is_positive_portfolio_number(value)
        for value in (starting_value, ending_value, benchmark_ending_value)
    ):
        flags.append("invalid_portfolio_value")
    if bool(effective_window.get("no_active_holdings")) and positions_count > 0:
        flags.append("positions_without_active_curve")
    if max_single_day_jump > 250.0:
        flags.append("single_day_return_jump_outlier")

    return flags


def _portfolio_payload_public_safety_flags(payload: dict) -> list[str]:
    flags: list[str] = []
    summary = payload.get("summary") if isinstance(payload, dict) else {}
    summary = summary if isinstance(summary, dict) else {}
    warmup = payload.get("warmup_diagnostics") if isinstance(payload, dict) else {}
    warmup = warmup if isinstance(warmup, dict) else {}

    points = payload.get("points") if isinstance(payload, dict) else []
    points = points if isinstance(points, list) else []
    positions_count = int(summary.get("positions_count") or len(payload.get("positions") or []))
    starting_value = summary.get("starting_value") or payload.get("starting_value")
    ending_value = summary.get("ending_value") or payload.get("ending_value")
    benchmark_ending_value = summary.get("benchmark_ending_value") or payload.get("benchmark_ending_value")
    max_single_day_jump = abs(float(payload.get("max_single_day_return_jump_pct") or 0.0))

    if payload.get("status") != "ok":
        flags.append("run_status_not_ok")
    if payload.get("methodology_current") is False or payload.get("stale_methodology") is True:
        flags.append("stale_methodology")
    if len(points) <= 0 or int(summary.get("points_count") or 0) <= 0:
        flags.append("no_chart_points")
    if not all(
        _is_finite_portfolio_number(value)
        for value in (
            summary.get("total_return_pct"),
            summary.get("cagr_pct"),
            summary.get("alpha_pct"),
            summary.get("benchmark_return_pct"),
        )
    ):
        flags.append("missing_return_fields")
    if not all(
        _is_positive_portfolio_number(value)
        for value in (starting_value, ending_value, benchmark_ending_value)
    ):
        flags.append("invalid_portfolio_value")
    for point in points:
        if not isinstance(point, dict):
            flags.append("invalid_portfolio_value")
            break
        if not _is_positive_portfolio_number(point.get("strategy_value")):
            flags.append("invalid_portfolio_value")
            break
    if bool(payload.get("no_active_holdings")) and positions_count > 0:
        flags.append("positions_without_active_curve")
    if max_single_day_jump > 250.0:
        flags.append("single_day_return_jump_outlier")

    return flags


def _unavailable_portfolio_payload(payload: dict, flags: list[str]) -> dict:
    safe_payload = dict(payload)
    safe_payload.update(
        {
            "status": "unavailable",
            "summary": None,
            "points": [],
            "positions": [],
            "public_safety_flags": flags,
            "message": "Portfolio simulation is temporarily unavailable while this run is revalidated.",
        }
    )
    return safe_payload


def _load_congress_portfolio_identity_rows(
    db: Session,
    *,
    normalized_chamber: str,
) -> tuple[dict[str, dict], int]:
    alias_metadata: dict[str, dict] = {}
    expected_logical_members = 0

    alias_query = select(CongressMemberAlias)
    if normalized_chamber in {"house", "senate"}:
        alias_query = alias_query.where(func.lower(CongressMemberAlias.chamber) == normalized_chamber)
    alias_rows = db.execute(alias_query).scalars().all()
    if alias_rows:
        expected_logical_members = len({row.group_key for row in alias_rows if row.group_key})
        for row in alias_rows:
            alias_member_id = (row.alias_member_id or "").strip()
            if not alias_member_id:
                continue
            authoritative_member_id = (row.authoritative_member_id or row.group_key or alias_member_id).strip()
            alias_metadata[alias_member_id] = {
                "group_key": row.group_key or authoritative_member_id,
                "member_id": authoritative_member_id,
                "bioguide_id": authoritative_member_id if not _is_legacy_fmp_member_id(authoritative_member_id) else None,
                "member_name": row.member_name or authoritative_member_id,
                "member_slug": row.member_slug or authoritative_member_id,
                "chamber": row.chamber,
                "party": row.party,
                "state": row.state,
            }

    if not alias_metadata:
        identity_snapshot, _ = _get_congress_identity_snapshot(db, normalized_chamber)
        expected_logical_members = int(identity_snapshot.get("logical_member_count", 0) or 0)
        for group_key, aliases in identity_snapshot.get("merged_aliases", {}).items():
            profile = identity_snapshot.get("profiles", {}).get(group_key, {})
            authoritative_member_id = sorted(
                [alias for alias in aliases if alias],
                key=lambda value: (_is_legacy_fmp_member_id(value), value),
            )[0] if aliases else group_key
            for alias in aliases:
                alias_metadata[alias] = {
                    "group_key": group_key,
                    "member_id": authoritative_member_id,
                    "bioguide_id": authoritative_member_id if not _is_legacy_fmp_member_id(authoritative_member_id) else None,
                    "member_name": profile.get("member_name") or authoritative_member_id,
                    "member_slug": profile.get("member_slug") or authoritative_member_id,
                    "chamber": profile.get("chamber"),
                    "party": profile.get("party"),
                    "state": profile.get("state"),
                }

    member_query = select(Member).where(Member.bioguide_id.is_not(None))
    if normalized_chamber in {"house", "senate"}:
        member_query = member_query.where(func.lower(Member.chamber) == normalized_chamber)
    members = db.execute(member_query).scalars().all()
    if not expected_logical_members:
        expected_logical_members = len(members)
    for member in members:
        member_id = (member.bioguide_id or "").strip()
        if not member_id or member_id in alias_metadata:
            continue
        alias_metadata[member_id] = {
            "group_key": member_id,
            "member_id": member_id,
            "bioguide_id": member_id if not _is_legacy_fmp_member_id(member_id) else None,
            "member_name": _member_full_name(member) or member_id,
            "member_slug": member_id,
            "chamber": _clean_metadata_value(member.chamber),
            "party": _normalize_party(member.party),
            "state": _clean_metadata_value(member.state),
        }

    return alias_metadata, expected_logical_members


def _load_congress_portfolio_leaderboard_rows(
    db: Session,
    *,
    normalized_chamber: str,
    benchmark_symbol: str,
    lookback_days: int,
    mode: str,
    limit: int,
    normalized_sort: str,
    include_poor_quality: bool = False,
) -> tuple[list[dict], int, int, list[str]]:
    alias_metadata, expected_logical_members = _load_congress_portfolio_identity_rows(
        db,
        normalized_chamber=normalized_chamber,
    )
    included_quality_statuses = ["good", "warning", "poor"]

    run_rows = db.execute(
        select(ReplicatedPortfolioRun)
        .where(ReplicatedPortfolioRun.entity_type == "congress_member")
        .where(ReplicatedPortfolioRun.lookback_days == lookback_days)
        .where(ReplicatedPortfolioRun.mode == mode)
        .where(ReplicatedPortfolioRun.benchmark_symbol == benchmark_symbol)
        .where(ReplicatedPortfolioRun.methodology_version == PORTFOLIO_METHODOLOGY_VERSION)
        .order_by(ReplicatedPortfolioRun.computed_at.desc(), ReplicatedPortfolioRun.id.desc())
    ).scalars().all()

    latest_by_entity_id: dict[str, ReplicatedPortfolioRun] = {}
    for run in run_rows:
        entity_id = (run.entity_id or "").strip()
        if _is_legacy_fmp_member_id(entity_id):
            continue
        if entity_id and entity_id not in latest_by_entity_id:
            latest_by_entity_id[entity_id] = run

    runs_by_group_key: dict[str, list[ReplicatedPortfolioRun]] = {}
    for entity_id, run in latest_by_entity_id.items():
        metadata = alias_metadata.get(entity_id)
        group_key = (metadata or {}).get("group_key") or entity_id
        runs_by_group_key.setdefault(group_key, []).append(run)

    rows: list[dict] = []
    excluded_poor_quality_count = 0
    for group_key, group_runs in runs_by_group_key.items():
        group_runs = sorted(
            group_runs,
            key=lambda run: (
                _is_legacy_fmp_member_id(run.entity_id),
                -(run.computed_at.timestamp() if run.computed_at else 0),
                -int(run.id or 0),
            ),
        )
        run = group_runs[0]
        curve_quality_status = _portfolio_run_curve_quality_status(run)
        public_safety_flags = _portfolio_run_public_safety_flags(run)
        if not include_poor_quality and public_safety_flags:
            excluded_poor_quality_count += 1
            continue

        entity_id = (run.entity_id or "").strip()
        metadata = alias_metadata.get(entity_id)
        if metadata is None and _is_orphaned_fmp_comma_fragment_member_id(entity_id):
            continue
        if metadata is None:
            metadata = {
                "group_key": group_key,
                "member_id": entity_id,
                "bioguide_id": entity_id if not _is_legacy_fmp_member_id(entity_id) else None,
                "member_name": entity_id,
                "member_slug": entity_id,
                "chamber": None,
                "party": None,
                "state": None,
            }
        if normalized_chamber in {"house", "senate"} and (metadata.get("chamber") or "").strip().lower() != normalized_chamber:
            continue

        rows.append(
            {
                "member_id": metadata.get("member_id") or entity_id,
                "bioguide_id": metadata.get("bioguide_id"),
                "portfolio_entity_id": entity_id,
                "member_name": metadata.get("member_name") or entity_id,
                "member_slug": metadata.get("member_slug") or metadata.get("member_id") or entity_id,
                "chamber": metadata.get("chamber"),
                "party": metadata.get("party"),
                "state": metadata.get("state"),
                "portfolio_run_id": run.id,
                "lookback_days": run.lookback_days,
                "mode": run.mode,
                "benchmark_symbol": run.benchmark_symbol,
                "starting_value": run.starting_value,
                "ending_value": run.ending_value,
                "benchmark_ending_value": run.benchmark_ending_value,
                "total_return_pct": run.total_return_pct,
                "benchmark_return_pct": run.benchmark_return_pct,
                "alpha_pct": run.alpha_pct,
                "cagr_pct": run.cagr_pct,
                "max_drawdown_pct": run.max_drawdown_pct,
                "volatility_pct": run.volatility_pct,
                "sharpe_ratio": run.sharpe_ratio,
                "win_rate_pct": run.win_rate_pct,
                "average_exposure_pct": run.average_exposure_pct,
                "positions_count": int(run.positions_count or 0),
                "skipped_events_count": int(run.skipped_events_count or 0),
                "points_count": int(run.points_count or 0),
                "status": run.status,
                "status_message": run.status_message,
                "curve_quality_status": curve_quality_status,
                "public_safety_flags": public_safety_flags,
                "data_coverage": {
                    "status": run.status,
                    "curve_quality_status": curve_quality_status,
                    "public_safety_flags": public_safety_flags,
                    "points_count": int(run.points_count or 0),
                    "positions_count": int(run.positions_count or 0),
                    "skipped_events_count": int(run.skipped_events_count or 0),
                },
                "run_created_at": run.created_at.isoformat() if run.created_at else None,
                "last_computed_at": run.computed_at.isoformat() if run.computed_at else None,
                "methodology_version": run.methodology_version,
            }
        )

    def sort_key(row: dict):
        raw_value = row.get(normalized_sort)
        value = float(raw_value) if raw_value is not None else None
        if _portfolio_sort_lower_is_better(normalized_sort):
            return (
                value is None,
                value if value is not None else float("inf"),
                -int(row.get("positions_count") or 0),
                str(row.get("member_id") or ""),
            )
        return (
            value is None,
            -(value if value is not None else float("-inf")),
            -int(row.get("positions_count") or 0),
            str(row.get("member_id") or ""),
        )

    groups_with_returned_runs = len(rows)
    rows = sorted(rows, key=sort_key)[:limit]
    for idx, row in enumerate(rows, start=1):
        row["rank"] = idx

    missing_portfolio_runs_count = max(0, int(expected_logical_members or 0) - groups_with_returned_runs)
    return rows, missing_portfolio_runs_count, excluded_poor_quality_count, included_quality_statuses


def _attach_row_medians(rows: list[dict], values_by_key: dict[str, dict[str, list[float]]], *, key_field: str) -> None:
    for row in rows:
        row_values = values_by_key.get(str(row.get(key_field) or ""), {})
        return_values = row_values.get("return_values", [])
        alpha_values = row_values.get("alpha_values", [])
        row["median_return"] = median(return_values) if return_values else None
        row["median_alpha"] = median(alpha_values) if alpha_values else None


def build_congress_member_alias_rows(
    db: Session,
    normalized_chamber: str = "all",
) -> list[dict[str, str | None]]:
    members_q = select(Member).where(Member.bioguide_id.is_not(None))
    if normalized_chamber in {"house", "senate"}:
        members_q = members_q.where(func.lower(Member.chamber) == normalized_chamber)
    members = db.execute(members_q).scalars().all()
    if not members:
        return []

    outcome_alias_rows = db.execute(
        select(
            func.lower(TradeOutcome.member_name).label("normalized_name"),
            TradeOutcome.member_id,
        )
        .where(TradeOutcome.member_id.is_not(None))
        .where(TradeOutcome.member_name.is_not(None))
        .group_by(func.lower(TradeOutcome.member_name), TradeOutcome.member_id)
    ).all()
    outcome_aliases_by_name: dict[str, set[str]] = {}
    for normalized_name, member_id in outcome_alias_rows:
        if normalized_name and member_id:
            outcome_aliases_by_name.setdefault(str(normalized_name), set()).add(str(member_id))

    event_alias_rows = db.execute(
        select(
            func.lower(Event.member_name).label("normalized_name"),
            func.lower(func.coalesce(Event.chamber, "")).label("normalized_chamber"),
            Event.member_bioguide_id,
        )
        .where(Event.event_type == "congress_trade")
        .where(Event.member_bioguide_id.is_not(None))
        .where(Event.member_name.is_not(None))
        .group_by(
            func.lower(Event.member_name),
            func.lower(func.coalesce(Event.chamber, "")),
            Event.member_bioguide_id,
        )
    ).all()
    event_aliases_by_name_chamber: dict[tuple[str, str], set[str]] = {}
    for normalized_name, member_chamber, member_id in event_alias_rows:
        if normalized_name and member_id:
            event_aliases_by_name_chamber.setdefault(
                (str(normalized_name), str(member_chamber or "")),
                set(),
            ).add(str(member_id))

    logical_member_aliases: dict[str, set[str]] = {}
    logical_member_profiles: dict[str, Member] = {}
    for member in members:
        member_id = (member.bioguide_id or "").strip()
        if not member_id:
            continue
        full_name = _member_full_name(member)
        normalized_name = full_name.lower()
        aliases = {member_id}
        if normalized_name:
            aliases.update(outcome_aliases_by_name.get(normalized_name, set()))
            aliases.update(
                event_aliases_by_name_chamber.get(
                    (normalized_name, (member.chamber or "").strip().lower()),
                    set(),
                )
            )
        logical_member_aliases[member_id] = {alias for alias in aliases if alias}
        logical_member_profiles[member_id] = member

    merged_logical_aliases: dict[str, set[str]] = {}
    merged_logical_profiles: dict[str, Member] = {}
    alias_to_group_key: dict[str, str] = {}

    for logical_member_id, aliases_set in logical_member_aliases.items():
        aliases = {alias for alias in aliases_set if alias}
        aliases.add(logical_member_id)
        group_keys = {alias_to_group_key[alias] for alias in aliases if alias in alias_to_group_key}
        if logical_member_id in merged_logical_aliases:
            group_keys.add(logical_member_id)

        target_group_key = (
            sorted(group_keys, key=lambda value: (_is_legacy_fmp_member_id(value), value))[0]
            if group_keys
            else logical_member_id
        )

        target_aliases = merged_logical_aliases.setdefault(target_group_key, set())
        target_aliases.update(aliases)

        chosen_profile = _prefer_member_identity(
            logical_member_profiles.get(logical_member_id),
            merged_logical_profiles.get(target_group_key),
        )
        if chosen_profile is not None:
            merged_logical_profiles[target_group_key] = chosen_profile

        for group_key in sorted(group_keys):
            if group_key == target_group_key:
                continue
            existing_aliases = merged_logical_aliases.pop(group_key, set())
            target_aliases.update(existing_aliases)
            existing_profile = merged_logical_profiles.pop(group_key, None)
            preferred_profile = _prefer_member_identity(existing_profile, merged_logical_profiles.get(target_group_key))
            if preferred_profile is not None:
                merged_logical_profiles[target_group_key] = preferred_profile

        for alias in target_aliases:
            alias_to_group_key[alias] = target_group_key

    rows: list[dict[str, str | None]] = []
    for group_key, aliases in merged_logical_aliases.items():
        member = merged_logical_profiles.get(group_key)
        if member is None:
            continue
        authoritative_member_id = sorted(
            [alias for alias in aliases if alias],
            key=lambda value: (_is_legacy_fmp_member_id(value), value),
        )[0]
        member_name = _member_full_name(member) or authoritative_member_id
        member_slug = group_key
        chamber = _clean_metadata_value(member.chamber)
        party = _normalize_party(member.party)
        state = _clean_metadata_value(member.state)
        for alias in sorted(alias for alias in aliases if alias):
            rows.append(
                {
                    "alias_member_id": alias,
                    "group_key": group_key,
                    "authoritative_member_id": authoritative_member_id,
                    "member_name": member_name,
                    "member_slug": member_slug,
                    "chamber": chamber,
                    "party": party,
                    "state": state,
                }
            )
    return rows


def _has_persisted_congress_member_aliases(db: Session, normalized_chamber: str) -> bool:
    query = select(CongressMemberAlias.alias_member_id)
    if normalized_chamber in {"house", "senate"}:
        query = query.where(func.lower(CongressMemberAlias.chamber) == normalized_chamber)
    return db.execute(query.limit(1)).scalar_one_or_none() is not None


def _load_congress_leaderboard_rows_from_snapshot(
    db: Session,
    *,
    normalized_chamber: str,
    benchmark_symbol: str,
    cutoff_date: date,
    min_trades: int,
    limit: int,
    normalized_sort: str,
) -> list[dict]:
    filters = [
        TradeOutcome.benchmark_symbol == benchmark_symbol,
        TradeOutcome.trade_date.is_not(None),
        TradeOutcome.trade_date >= cutoff_date,
    ]
    if normalized_chamber in {"house", "senate"}:
        filters.append(func.lower(CongressMemberAlias.chamber) == normalized_chamber)

    filtered = (
        select(
            CongressMemberAlias.group_key,
            CongressMemberAlias.authoritative_member_id.label("member_id"),
            CongressMemberAlias.member_name,
            CongressMemberAlias.member_slug,
            CongressMemberAlias.chamber,
            CongressMemberAlias.party,
            CongressMemberAlias.state,
            TradeOutcome.event_id,
            TradeOutcome.symbol,
            TradeOutcome.trade_type,
            TradeOutcome.trade_date,
            TradeOutcome.amount_min,
            TradeOutcome.amount_max,
            TradeOutcome.benchmark_symbol,
            TradeOutcome.scoring_status,
            TradeOutcome.return_pct,
            TradeOutcome.alpha_pct,
            TradeOutcome.computed_at,
        )
        .select_from(TradeOutcome)
        .join(CongressMemberAlias, CongressMemberAlias.alias_member_id == TradeOutcome.member_id)
        .where(*filters)
    ).cte("congress_filtered_outcomes")

    partition_key = (
        filtered.c.group_key,
        func.upper(func.trim(func.coalesce(filtered.c.symbol, ""))),
        filtered.c.trade_date,
        _normalized_trade_side_sql(filtered.c.trade_type),
        filtered.c.amount_min,
        filtered.c.amount_max,
        filtered.c.benchmark_symbol,
    )
    order_key = (filtered.c.computed_at.desc(), filtered.c.event_id.desc())

    total_deduped = (
        select(
            filtered,
            func.row_number().over(partition_by=partition_key, order_by=order_key).label("row_rank"),
        )
    ).cte("congress_total_deduped")

    scored_deduped = (
        select(
            filtered,
            func.row_number().over(partition_by=partition_key, order_by=order_key).label("row_rank"),
        )
        .where(_public_leaderboard_scored_outcome_condition_sql(filtered.c))
    ).cte("congress_scored_deduped")

    total_counts = (
        select(
            total_deduped.c.group_key,
            func.count().label("trade_count_total"),
        )
        .where(total_deduped.c.row_rank == 1)
        .group_by(total_deduped.c.group_key)
    ).cte("congress_total_counts")

    win_rate = func.avg(
        case(
            (scored_deduped.c.return_pct.is_(None), None),
            (scored_deduped.c.return_pct > 0, 1.0),
            else_=0.0,
        )
    ).label("win_rate")

    ranked = (
        select(
            scored_deduped.c.group_key,
            func.max(scored_deduped.c.member_id).label("member_id"),
            func.max(scored_deduped.c.member_name).label("member_name"),
            func.max(scored_deduped.c.member_slug).label("member_slug"),
            func.max(scored_deduped.c.chamber).label("chamber"),
            func.max(scored_deduped.c.party).label("party"),
            func.max(scored_deduped.c.state).label("state"),
            total_counts.c.trade_count_total,
            func.count().label("trade_count_scored"),
            func.avg(scored_deduped.c.return_pct).label("avg_return"),
            func.avg(scored_deduped.c.alpha_pct).label("avg_alpha"),
            win_rate,
        )
        .select_from(scored_deduped)
        .join(total_counts, total_counts.c.group_key == scored_deduped.c.group_key)
        .where(scored_deduped.c.row_rank == 1)
        .group_by(scored_deduped.c.group_key, total_counts.c.trade_count_total)
        .having(func.count() >= min_trades)
    ).cte("congress_ranked_rows")

    sort_value = _leaderboard_sort_value_sql(ranked.c, normalized_sort)
    ranked_rows = db.execute(
        select(ranked)
        .order_by(
            sort_value.desc(),
            ranked.c.trade_count_total.desc(),
            ranked.c.trade_count_scored.desc(),
            ranked.c.member_id.asc(),
        )
        .limit(limit)
    ).all()

    result_rows = [
        {
            "group_key": row.group_key,
            "member_id": row.member_id,
            "bioguide_id": row.member_id if not _is_legacy_fmp_member_id(row.member_id) else None,
            "member_name": row.member_name,
            "member_slug": row.member_slug,
            "chamber": row.chamber,
            "party": row.party,
            "state": row.state,
            "trade_count_total": int(row.trade_count_total or 0),
            "trade_count_scored": int(row.trade_count_scored or 0),
            "avg_return": float(row.avg_return) if row.avg_return is not None else None,
            "median_return": None,
            "win_rate": float(row.win_rate) if row.win_rate is not None else None,
            "avg_alpha": float(row.avg_alpha) if row.avg_alpha is not None else None,
            "median_alpha": None,
            "benchmark_symbol": benchmark_symbol,
            "pnl_status": "ok",
        }
        for row in ranked_rows
    ]
    if not result_rows:
        return result_rows

    group_keys = [row["group_key"] for row in result_rows if row.get("group_key")]
    median_rows = db.execute(
        select(
            scored_deduped.c.group_key,
            scored_deduped.c.return_pct,
            scored_deduped.c.alpha_pct,
        )
        .where(scored_deduped.c.row_rank == 1)
        .where(scored_deduped.c.group_key.in_(group_keys))
    ).all()
    values_by_key: dict[str, dict[str, list[float]]] = {}
    for group_key, return_pct, alpha_pct in median_rows:
        bucket = values_by_key.setdefault(str(group_key), {"return_values": [], "alpha_values": []})
        if return_pct is not None:
            bucket["return_values"].append(float(return_pct))
        if alpha_pct is not None:
            bucket["alpha_values"].append(float(alpha_pct))
    _attach_row_medians(result_rows, values_by_key, key_field="group_key")
    for row in result_rows:
        row.pop("group_key", None)
    return result_rows


def _load_member_leaderboard_rows(
    db: Session,
    *,
    normalized_source_mode: str,
    normalized_chamber: str,
    insider_market_trade_types: set[str],
    benchmark_symbol: str,
    cutoff_date: date,
    min_trades: int,
    limit: int,
    normalized_sort: str,
) -> list[dict]:
    member_outcome_filters = [
        TradeOutcome.member_id.is_not(None),
        TradeOutcome.trade_date.is_not(None),
        TradeOutcome.trade_date >= cutoff_date,
        TradeOutcome.benchmark_symbol == benchmark_symbol,
    ]

    if normalized_source_mode == "insiders":
        member_outcome_filters.append(Event.event_type == "insider_trade")
        member_outcome_filters.append(func.lower(func.coalesce(Event.trade_type, "")).in_(insider_market_trade_types))
    else:
        member_outcome_filters.append(
            or_(
                Event.event_type == "congress_trade",
                and_(
                    Event.event_type == "insider_trade",
                    func.lower(func.coalesce(Event.trade_type, "")).in_(insider_market_trade_types),
                ),
            )
        )

    if normalized_chamber in {"house", "senate"}:
        member_outcome_filters.append(func.lower(Member.chamber) == normalized_chamber)

    public_scored_outcome = _public_leaderboard_scored_outcome_condition_sql(TradeOutcome)
    scored_count = func.sum(case((public_scored_outcome, 1), else_=0)).label("trade_count_scored")
    avg_return = func.avg(case((public_scored_outcome, TradeOutcome.return_pct), else_=None)).label("avg_return")
    avg_alpha = func.avg(case((public_scored_outcome, TradeOutcome.alpha_pct), else_=None)).label("avg_alpha")
    win_rate = func.avg(
        case(
            (~public_scored_outcome, None),
            (TradeOutcome.return_pct > 0, 1.0),
            else_=0.0,
        )
    ).label("win_rate")

    aggregated = (
        select(
            TradeOutcome.member_id.label("member_id"),
            func.max(TradeOutcome.member_name).label("outcome_member_name"),
            func.max(Member.first_name).label("first_name"),
            func.max(Member.last_name).label("last_name"),
            func.coalesce(func.max(Member.chamber), func.max(Event.chamber)).label("chamber"),
            func.coalesce(func.max(Member.party), func.max(Event.party)).label("party"),
            func.max(Member.state).label("state"),
            func.count().label("trade_count_total"),
            scored_count,
            avg_return,
            avg_alpha,
            win_rate,
        )
        .select_from(TradeOutcome)
        .join(Event, Event.id == TradeOutcome.event_id)
        .join(Member, Member.bioguide_id == TradeOutcome.member_id, isouter=True)
        .where(*member_outcome_filters)
        .group_by(TradeOutcome.member_id)
        .having(scored_count >= min_trades)
    ).cte("member_ranked_rows")

    sort_value = _leaderboard_sort_value_sql(aggregated.c, normalized_sort)
    ranked_rows = db.execute(
        select(aggregated)
        .order_by(
            sort_value.desc(),
            aggregated.c.trade_count_total.desc(),
            aggregated.c.trade_count_scored.desc(),
            aggregated.c.member_id.asc(),
        )
        .limit(limit)
    ).all()

    result_rows = []
    for row in ranked_rows:
        resolved_name = f"{row.first_name or ''} {row.last_name or ''}".strip() or (row.outcome_member_name or row.member_id)
        result_rows.append(
            {
                "member_id": row.member_id,
                "member_name": resolved_name,
                "member_slug": row.member_id,
                "chamber": row.chamber,
                "party": row.party,
                "state": row.state,
                "trade_count_total": int(row.trade_count_total or 0),
                "trade_count_scored": int(row.trade_count_scored or 0),
                "avg_return": float(row.avg_return) if row.avg_return is not None else None,
                "median_return": None,
                "win_rate": float(row.win_rate) if row.win_rate is not None else None,
                "avg_alpha": float(row.avg_alpha) if row.avg_alpha is not None else None,
                "median_alpha": None,
                "benchmark_symbol": benchmark_symbol,
                "pnl_status": "ok",
            }
        )

    if not result_rows:
        return result_rows

    top_member_ids = [row["member_id"] for row in result_rows if row.get("member_id")]
    median_rows = db.execute(
        select(
            TradeOutcome.member_id,
            TradeOutcome.return_pct,
            TradeOutcome.alpha_pct,
        )
        .select_from(TradeOutcome)
        .join(Event, Event.id == TradeOutcome.event_id)
        .join(Member, Member.bioguide_id == TradeOutcome.member_id, isouter=True)
        .where(*member_outcome_filters)
        .where(public_scored_outcome)
        .where(TradeOutcome.member_id.in_(top_member_ids))
    ).all()

    values_by_key: dict[str, dict[str, list[float]]] = {}
    for member_id, return_pct, alpha_pct in median_rows:
        key = str(member_id or "")
        bucket = values_by_key.setdefault(key, {"return_values": [], "alpha_values": []})
        if return_pct is not None:
            bucket["return_values"].append(float(return_pct))
        if alpha_pct is not None:
            bucket["alpha_values"].append(float(alpha_pct))
    _attach_row_medians(result_rows, values_by_key, key_field="member_id")
    return result_rows


def _payload_text(payload: dict, *keys: str) -> str | None:
    if not isinstance(payload, dict):
        return None
    candidates = [payload]
    nested = payload.get("payload")
    if isinstance(nested, dict):
        candidates.append(nested)
    raw = payload.get("raw")
    if isinstance(raw, dict):
        candidates.append(raw)
    for candidate in candidates:
        for key in keys:
            value = candidate.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None


def _safe_outcome_status(status: str | None) -> str | None:
    if not status:
        return None
    if status.startswith("provider_"):
        return "price_unavailable"
    return status


def _safe_identity_text(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str):
            text = value.strip()
            if text and text.lower() not in BAD_EVENT_IDENTITY_LABELS:
                return text
    return None


def _parse_payload_json(payload_json: str | None) -> dict:
    if not payload_json:
        return {}
    try:
        parsed = json.loads(payload_json)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _member_top_tickers(db: Session, member: Member, *, limit: int = 10) -> list[dict]:
    cache_key = _member_analytics_cache_key("top-tickers", member.bioguide_id or str(member.id), 0, "")
    cached_response = _member_analytics_cache_get(cache_key)
    if cached_response is not None:
        items = cached_response.get("items")
        if isinstance(items, list):
            return copy.deepcopy(items)[:limit]

    started = perf_counter()
    try:
        _, analytics_member_ids = _resolve_member_analytics_aliases(db, member.bioguide_id or "")
    except OperationalError:
        analytics_member_ids = [member.bioguide_id] if member.bioguide_id else []

    normalized_member_ids = [member_id for member_id in sorted(set(analytics_member_ids)) if member_id]
    if normalized_member_ids:
        try:
            outcome_rows = db.execute(
                select(TradeOutcome)
                .join(Event, Event.id == TradeOutcome.event_id, isouter=True)
                .where(TradeOutcome.member_id.in_(normalized_member_ids))
                .where(TradeOutcome.benchmark_symbol == "SPY")
                .where(or_(Event.id.is_(None), Event.event_type == "congress_trade"))
                .order_by(TradeOutcome.trade_date.asc(), TradeOutcome.event_id.asc())
            ).scalars().all()
        except (OperationalError, SATimeoutError) as exc:
            logger.warning(
                "member_analytics_panel panel=top-tickers member_id=%s rows=0 status=degraded cache=miss error=%s duration_ms=%.1f",
                member.bioguide_id or member.id,
                exc.__class__.__name__,
                (perf_counter() - started) * 1000,
            )
            outcome_rows = []

        counts: dict[str, dict] = {}
        if outcome_rows:
            for row in dedupe_member_trade_outcomes(outcome_rows):
                symbol = (row.symbol or "").strip().upper()
                if not symbol:
                    continue
                bucket = counts.setdefault(symbol, {"symbol": symbol, "trades": 0, "notional": 0.0})
                bucket["trades"] += 1
                amount = row.amount_max if row.amount_max is not None else row.amount_min
                if amount is not None:
                    bucket["notional"] += float(amount)
        if counts:
            items = [
                {"symbol": row["symbol"], "trades": row["trades"]}
                for row in sorted(counts.values(), key=lambda item: (item["trades"], item["notional"], item["symbol"]), reverse=True)[:limit]
            ]
            logger.info(
                "member_analytics_panel panel=top-tickers member_id=%s rows=%s cache=miss duration_ms=%.1f",
                member.bioguide_id or member.id,
                len(items),
                (perf_counter() - started) * 1000,
            )
            _member_analytics_cache_set(cache_key, {"items": items})
            return items

    try:
        tx_rows = db.execute(
            select(Security.symbol, func.count(Transaction.id).label("trade_count"))
            .select_from(Transaction)
            .join(Security, Transaction.security_id == Security.id)
            .where(Transaction.member_id == member.id)
            .where(Security.symbol.is_not(None))
            .group_by(Security.symbol)
            .order_by(func.count(Transaction.id).desc(), Security.symbol.asc())
            .limit(limit)
        ).all()
    except (OperationalError, SATimeoutError) as exc:
        logger.warning(
            "member_analytics_panel panel=top-tickers member_id=%s rows=0 status=degraded cache=miss error=%s duration_ms=%.1f",
            member.bioguide_id or member.id,
            exc.__class__.__name__,
            (perf_counter() - started) * 1000,
        )
        tx_rows = []
    items = [
        {"symbol": str(symbol).strip().upper(), "trades": int(trade_count)}
        for symbol, trade_count in tx_rows
        if symbol and str(symbol).strip()
    ]
    logger.info(
        "member_analytics_panel panel=top-tickers member_id=%s rows=%s cache=miss duration_ms=%.1f",
        member.bioguide_id or member.id,
        len(items),
        (perf_counter() - started) * 1000,
    )
    _member_analytics_cache_set(cache_key, {"items": items})
    return items


def _build_member_profile(db: Session, member: Member) -> dict:
    trades = _member_recent_trades(db, member.id, lookback_days=None, limit=200)

    return {
        "member": _member_payload(member),
        "top_tickers": _member_top_tickers(db, member),
        "trades": trades,
    }


_NON_SECTOR_MEMBER_TRADE_LABELS = {
    "crypto",
    "equity",
    "etf",
    "etf_fund",
    "fund",
    "mutual fund",
    "other",
    "security",
    "securities",
    "stock",
    "stocks",
    "treasury",
}


def _clean_member_trade_sector(value: object | None) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    normalized = cleaned.lower().replace("-", "_")
    if normalized in _NON_SECTOR_MEMBER_TRADE_LABELS:
        return None
    if normalized in {"n/a", "na", "none", "null", "unknown"}:
        return None
    return cleaned


def _member_trade_sector_map(db: Session, symbols: list[str]) -> dict[str, str]:
    normalized_symbols = sorted({symbol for raw in symbols for symbol in [normalize_symbol(raw)] if symbol})
    if not normalized_symbols:
        return {}

    sector_by_symbol: dict[str, str] = {}
    try:
        security_rows = db.execute(
            select(Security.symbol, Security.sector)
            .where(Security.symbol.in_(normalized_symbols))
        ).all()
        for symbol, sector in security_rows:
            normalized_symbol = normalize_symbol(symbol)
            cleaned_sector = _clean_member_trade_sector(sector)
            if normalized_symbol and cleaned_sector:
                sector_by_symbol[normalized_symbol] = cleaned_sector
    except OperationalError:
        pass

    missing_symbols = [symbol for symbol in normalized_symbols if symbol not in sector_by_symbol]
    if missing_symbols:
        try:
            metadata = get_ticker_meta(db, missing_symbols, allow_refresh=False, enqueue_refresh=True)
        except Exception:
            logger.exception("member_trades_sector_meta_lookup_failed symbols=%s", len(missing_symbols))
            metadata = {}
        for symbol in missing_symbols:
            cleaned_sector = _clean_member_trade_sector((metadata.get(symbol) or {}).get("sector"))
            if cleaned_sector:
                sector_by_symbol[symbol] = cleaned_sector

    missing_symbols = [symbol for symbol in normalized_symbols if symbol not in sector_by_symbol]
    if missing_symbols:
        try:
            fundamentals_rows = db.execute(
                select(FundamentalsCache.symbol, FundamentalsCache.sector)
                .where(FundamentalsCache.symbol.in_(missing_symbols))
                .where(FundamentalsCache.status == "ok")
                .order_by(FundamentalsCache.symbol, FundamentalsCache.fetched_at.desc())
            ).all()
        except OperationalError:
            fundamentals_rows = []
        for symbol, sector in fundamentals_rows:
            normalized_symbol = normalize_symbol(symbol)
            if not normalized_symbol or normalized_symbol in sector_by_symbol:
                continue
            cleaned_sector = _clean_member_trade_sector(sector)
            if cleaned_sector:
                sector_by_symbol[normalized_symbol] = cleaned_sector

    return sector_by_symbol


def _member_recent_trades(
    db: Session,
    member_pk: int,
    *,
    lookback_days: int | None,
    limit: int,
) -> list[dict]:
    cutoff: date | None = None
    if lookback_days is not None:
        cutoff = datetime.now(timezone.utc).date() - timedelta(days=max(lookback_days, 1))

    member_bioguide_id = db.execute(
        select(Member.bioguide_id).where(Member.id == member_pk).limit(1)
    ).scalar_one_or_none()
    try:
        _, analytics_member_ids = _resolve_member_analytics_aliases(db, member_bioguide_id or "")
    except OperationalError:
        analytics_member_ids = [member_bioguide_id] if member_bioguide_id else []

    event_member_ids = [member_id for member_id in sorted(set(analytics_member_ids)) if member_id]
    if event_member_ids:
        sort_ts = func.coalesce(Event.event_date, Event.ts)
        event_query = (
            select(Event)
            .where(Event.event_type.in_(CONGRESS_DISCLOSURE_EVENT_TYPES))
            .where(Event.member_bioguide_id.in_(event_member_ids))
            .order_by(sort_ts.desc(), Event.id.desc())
            .limit(limit)
        )
        if cutoff is not None:
            cutoff_dt = datetime.combine(cutoff, datetime.min.time(), tzinfo=timezone.utc)
            event_query = event_query.where(sort_ts >= cutoff_dt)

        try:
            events = db.execute(event_query).scalars().all()
        except OperationalError:
            events = []
        if events:
            event_ids = [event.id for event in events]
            outcomes = db.execute(
                select(TradeOutcome)
                .where(TradeOutcome.event_id.in_(event_ids))
                .where(TradeOutcome.benchmark_symbol == "SPY")
            ).scalars().all()
            outcome_by_event_id = {row.event_id: row for row in outcomes}
            event_symbols = [
                symbol
                for event in events
                for payload in [_parse_payload_json(event.payload_json)]
                for symbol in [normalize_symbol(event.symbol or payload.get("symbol") or payload.get("ticker"))]
                if symbol and symbol.lower() not in BAD_EVENT_IDENTITY_LABELS
            ]
            baseline_map = _congress_baseline_map_for_symbols(db, event_symbols) if event_symbols else {}
            confirmation_metrics_map = get_confirmation_metrics_for_symbols(db, event_symbols) if event_symbols else {}
            sector_map = _member_trade_sector_map(db, event_symbols)
            quote_symbols = _cap_feed_quote_symbols(event_symbols)
            try:
                current_quote_meta = (
                    get_current_prices_meta_db(
                        db,
                        quote_symbols,
                        allow_cache_write=True,
                        release_connection_before_fetch=True,
                        lane="feed_quote",
                        allow_live_user_fetch=True,
                        stale_while_revalidate=True,
                        # Ordinary profile loads reuse validated quotes and refresh stale prices.
                        force_quote_endpoint=False,
                    )
                    if quote_symbols
                    else {}
                )
            except Exception:
                logger.exception("member_trades_quote_lookup_failed member_pk=%s symbols=%s", member_pk, len(quote_symbols))
                current_quote_meta = {}
            current_price_memo = {
                symbol: float(meta["price"])
                for symbol, meta in current_quote_meta.items()
                if isinstance(meta, dict) and meta.get("price") is not None
            }
            trades = []
            for event in events:
                payload = _parse_payload_json(event.payload_json)
                display_metrics = trade_outcome_display_metrics(outcome_by_event_id.get(event.id))
                event_outcome = outcome_by_event_id.get(event.id)
                symbol = normalize_symbol(event.symbol or payload.get("symbol") or payload.get("ticker"))
                if symbol and symbol.lower() in BAD_EVENT_IDENTITY_LABELS:
                    symbol = None
                classification = None
                if event.event_type in CONGRESS_NON_EQUITY_EVENT_TYPES:
                    symbol = None
                elif not symbol:
                    classification = classify_congress_disclosure_asset(
                        security_description=_payload_text(payload, "security_description", "securityDescription", "description"),
                        asset_class=_payload_text(payload, "asset_class", "assetClass"),
                        raw_symbol=None,
                    )
                security_name = _safe_identity_text(
                    payload.get("company_name"),
                    payload.get("companyName"),
                    payload.get("issuer_name"),
                    payload.get("issuerName"),
                    payload.get("security_name"),
                    payload.get("securityName"),
                    payload.get("security_description"),
                    payload.get("securityDescription"),
                    payload.get("description"),
                ) or "Unresolved security"
                sector = (
                    _clean_member_trade_sector(_payload_text(payload, "sector", "gics_sector", "gicsSector"))
                    or (sector_map.get(symbol) if symbol else None)
                )
                asset_class = canonical_asset_class_value(
                    event_type=event.event_type,
                    asset_class=_payload_text(payload, "asset_class", "assetClass")
                    or (classification.asset_class if classification else None),
                    instrument_type=_payload_text(payload, "instrument_type", "instrumentType"),
                    symbol=symbol,
                    security_description=security_name,
                    company_name=_payload_text(payload, "company_name", "companyName"),
                )
                trade_date = _payload_text(payload, "trade_date", "transaction_date")
                report_date = _payload_text(payload, "report_date", "filing_date")
                if not report_date and (event.event_date or event.ts):
                    report_date = (event.event_date or event.ts).date().isoformat()
                smart_score = payload.get("smart_score")
                if not isinstance(smart_score, (int, float)):
                    smart_score = payload.get("smartScore")
                smart_band = payload.get("smart_band")
                if not isinstance(smart_band, str):
                    smart_band = payload.get("smartBand")
                if not isinstance(smart_score, (int, float)) or not isinstance(smart_band, str):
                    unusual_multiple = _parse_numeric(payload.get("unusual_multiple") or payload.get("unusualMultiple"))
                    if unusual_multiple is None and symbol:
                        baseline_stats = baseline_map.get(symbol)
                        amount_max = _parse_numeric(event.amount_max)
                        if baseline_stats and amount_max is not None and baseline_stats[0] > 0:
                            unusual_multiple = amount_max / baseline_stats[0]
                    event_ts = event.event_date or event.ts
                    if unusual_multiple is not None and event_ts is not None:
                        confirmation_summary = confirmation_metrics_map.get(symbol or "").as_dict() if symbol and symbol in confirmation_metrics_map else None
                        calc_score, calc_band = calculate_smart_score(
                            unusual_multiple=unusual_multiple,
                            amount_max=_parse_numeric(event.amount_max),
                            ts=event_ts,
                            confirmation_30d=confirmation_summary,
                        )
                        if not isinstance(smart_score, (int, float)):
                            smart_score = calc_score
                        if not isinstance(smart_band, str):
                            smart_band = calc_band
                trade_price = event_outcome.entry_price if event_outcome is not None else None
                fresh_current_price = current_price_memo.get(symbol) if symbol else None
                current_price = (
                    fresh_current_price
                    if fresh_current_price is not None
                    else display_metrics.current_or_horizon_price
                )
                pnl_pct = (
                    signed_return_pct(current_price, trade_price, event.transaction_type or event.trade_type)
                    if current_price is not None and trade_price is not None and trade_price > 0
                    else None
                )
                benchmark_return_pct = display_metrics.benchmark_return_pct
                alpha_pct = (
                    float(pnl_pct - benchmark_return_pct)
                    if pnl_pct is not None and benchmark_return_pct is not None
                    else None
                )
                outcome_status = _safe_outcome_status(event_outcome.scoring_status) if event_outcome is not None else "pending"
                trades.append({
                    "estimated_trade_value": _estimated_trade_value(event.amount_min, event.amount_max),
                    "estimated_shares": _estimated_shares(
                        event.amount_min,
                        event.amount_max,
                        trade_price,
                    ),
                    "id": event.id,
                    "event_id": event.id,
                    "symbol": symbol,
                    "security_name": security_name,
                    "sector": sector,
                    "asset_class": asset_class,
                    "instrument_type": _payload_text(payload, "instrument_type", "instrumentType"),
                    "maturity_date": _payload_text(payload, "maturity_date", "maturityDate"),
                    "duration_days": _parse_numeric(payload.get("duration_days") or payload.get("durationDays")),
                    "duration_label": _payload_text(payload, "duration_label", "durationLabel"),
                    "coupon_rate": _parse_numeric(payload.get("coupon_rate") or payload.get("couponRate")),
                    "cusip": _payload_text(payload, "cusip"),
                    "transaction_type": event.transaction_type or _payload_text(payload, "transaction_type", "trade_type") or "",
                    "trade_date": trade_date,
                    "report_date": report_date,
                    "amount_range_min": event.amount_min,
                    "amount_range_max": event.amount_max,
                    "price": trade_price,
                    "trade_price": trade_price,
                    "estimated_price": trade_price,
                    "current_price": current_price,
                    "current_price_as_of": (current_quote_meta.get(symbol) or {}).get("asof_ts") if fresh_current_price is not None else None,
                    "current_price_is_stale": (current_quote_meta.get(symbol) or {}).get("is_stale") if fresh_current_price is not None else None,
                    "current_price_source": (current_quote_meta.get(symbol) or {}).get("source") if fresh_current_price is not None else display_metrics.pnl_source,
                    "pnl_pct": pnl_pct,
                    "return_pct": pnl_pct,
                    "alpha_pct": alpha_pct,
                    "benchmark_return_pct": benchmark_return_pct,
                    "holding_period_days": display_metrics.holding_period_days,
                    "outcome_horizon": display_metrics.outcome_horizon if pnl_pct is not None else None,
                    "return_label": display_metrics.outcome_horizon if pnl_pct is not None else None,
                    "pnl_source": (
                        "quote_cache"
                        if pnl_pct is not None and fresh_current_price is not None
                        else (display_metrics.pnl_source if pnl_pct is not None else "none")
                    ),
                    "outcome_status": outcome_status,
                    "outcome_skip_reason": (
                        outcome_status
                        if event_outcome is not None and pnl_pct is None
                        else ("no_trade_outcomes_row" if event_outcome is None else None)
                    ),
                    "outcome_methodology": event_outcome.methodology_version if event_outcome is not None else None,
                    "outcome_error": event_outcome.scoring_error if event_outcome is not None else None,
                    "price_basis": "EOD" if event_outcome is not None and event_outcome.entry_price is not None else None,
                    "smart_score": smart_score if isinstance(smart_score, (int, float)) else None,
                    "smart_band": smart_band if isinstance(smart_band, str) else None,
                })
            return trades

    q = (
        select(Transaction, Security)
        .outerjoin(Security, Transaction.security_id == Security.id)
        .where(Transaction.member_id == member_pk)
        .order_by(
            Transaction.trade_date.desc(),
            Transaction.report_date.desc(),
            Transaction.id.desc(),
        )
    )
    if cutoff is not None:
        q = q.where(Transaction.trade_date.is_not(None)).where(Transaction.trade_date >= cutoff)
    q = q.limit(limit)

    rows = db.execute(q).all()

    try:
        _, analytics_member_ids = _resolve_member_analytics_aliases(db, member_bioguide_id or "")
    except OperationalError:
        analytics_member_ids = [member_bioguide_id] if member_bioguide_id else []

    outcome_by_logical_key: dict[tuple, TradeOutcome] = {}
    outcome_by_weak_key: dict[tuple, TradeOutcome] = {}
    event_context_by_id: dict[int, dict] = {}
    outcome_symbols: set[str] = set()
    if analytics_member_ids:
        outcome_query = (
            select(
                TradeOutcome,
                Event.payload_json,
                Event.symbol,
                Event.amount_max,
                Event.ts,
            )
            .join(Event, Event.id == TradeOutcome.event_id)
            .where(TradeOutcome.member_id.in_(analytics_member_ids))
            .where(TradeOutcome.benchmark_symbol == "SPY")
            .where(Event.event_type == "congress_trade")
            .order_by(TradeOutcome.trade_date.desc(), TradeOutcome.id.desc())
        )
        if cutoff is not None:
            outcome_query = outcome_query.where(TradeOutcome.trade_date.is_not(None)).where(TradeOutcome.trade_date >= cutoff)

        try:
            outcome_rows = db.execute(outcome_query).all()
        except OperationalError:
            outcome_rows = []
        deduped_outcomes = dedupe_member_trade_outcomes([row for row, *_ in outcome_rows])
        deduped_outcome_ids = {row.id for row in deduped_outcomes}
        for outcome, payload_json, event_symbol, event_amount_max, event_ts in outcome_rows:
            if outcome.id not in deduped_outcome_ids:
                continue
            logical_key = trade_outcome_logical_key(
                symbol=outcome.symbol,
                trade_side=outcome.trade_type,
                trade_date=outcome.trade_date,
                amount_min=outcome.amount_min,
                amount_max=outcome.amount_max,
            )
            if logical_key not in outcome_by_logical_key:
                outcome_by_logical_key[logical_key] = outcome
                payload = _parse_payload_json(payload_json)
                normalized_symbol = (event_symbol or outcome.symbol or "").strip().upper()
                if normalized_symbol:
                    outcome_symbols.add(normalized_symbol)
                event_context_by_id[outcome.event_id] = {
                    "payload": payload,
                    "symbol": normalized_symbol,
                    "amount_max": event_amount_max if event_amount_max is not None else outcome.amount_max,
                    "ts": event_ts,
                }
            weak_key = (
                (outcome.trade_type or "").strip().lower(),
                outcome.trade_date.isoformat() if outcome.trade_date else "",
                outcome.amount_min,
                outcome.amount_max,
            )
            outcome_by_weak_key.setdefault(weak_key, outcome)

    baseline_map = _congress_baseline_map_for_symbols(db, list(outcome_symbols)) if outcome_symbols else {}
    confirmation_metrics_map = (
        get_confirmation_metrics_for_symbols(db, list(outcome_symbols)) if outcome_symbols else {}
    )

    trades = []
    seen_keys: set[tuple] = set()
    tx_symbols = [
        normalize_symbol(s.symbol)
        for _, s in rows
        if s is not None and normalize_symbol(s.symbol)
    ]
    tx_sector_map = _member_trade_sector_map(db, tx_symbols)

    for tx, s in rows:
        # Keep a defensive trade-date gate in Python so this section always
        # respects lookback by trade date even if backend SQL behavior varies.
        if cutoff is not None and (tx.trade_date is None or tx.trade_date < cutoff):
            continue

        symbol = s.symbol if s else None
        dedupe_key = (
            symbol or "",
            (tx.transaction_type or "").strip().lower(),
            tx.trade_date.isoformat() if tx.trade_date else "",
            tx.report_date.isoformat() if tx.report_date else "",
            tx.amount_range_min,
            tx.amount_range_max,
        )
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)

        logical_outcome_key = trade_outcome_logical_key(
            symbol=symbol,
            trade_side=tx.transaction_type,
            trade_date=tx.trade_date,
            amount_min=tx.amount_range_min,
            amount_max=tx.amount_range_max,
        )
        matched_outcome = outcome_by_logical_key.get(logical_outcome_key)
        if matched_outcome is None and not symbol:
            weak_key = (
                (tx.transaction_type or "").strip().lower(),
                tx.trade_date.isoformat() if tx.trade_date else "",
                tx.amount_range_min,
                tx.amount_range_max,
            )
            matched_outcome = outcome_by_weak_key.get(weak_key)
        event_context = event_context_by_id.get(matched_outcome.event_id, {}) if matched_outcome else {}
        outcome_payload = event_context.get("payload", {})
        display_symbol = (
            (symbol or "").strip().upper()
            or str(event_context.get("symbol") or "").strip().upper()
            or ((matched_outcome.symbol or "").strip().upper() if matched_outcome else "")
            or None
        )
        classification = None
        if s is None:
            classification = classify_congress_disclosure_asset(
                security_description=tx.description,
                asset_class=None,
                raw_symbol=display_symbol,
            )
        security_name = (
            (s.name if s and s.name else None)
            or (classification.security_description if classification else None)
            or tx.description
            or _payload_text(
                outcome_payload,
                "security_name",
                "securityName",
                "asset_description",
                "assetDescription",
                "description",
                "ticker_name",
                "tickerName",
            )
            or display_symbol
            or "Security"
        )
        sector = (
            _clean_member_trade_sector(s.sector if s is not None else None)
            or _clean_member_trade_sector(_payload_text(outcome_payload, "sector", "gics_sector", "gicsSector"))
            or (tx_sector_map.get(display_symbol) if display_symbol else None)
        )
        smart_score = outcome_payload.get("smart_score")
        if not isinstance(smart_score, (int, float)):
            smart_score = outcome_payload.get("smartScore")

        smart_band = outcome_payload.get("smart_band")
        if not isinstance(smart_band, str):
            smart_band = outcome_payload.get("smartBand")

        if matched_outcome and (not isinstance(smart_score, (int, float)) or not isinstance(smart_band, str)):
            symbol = event_context.get("symbol") or (matched_outcome.symbol or "").strip().upper()
            unusual_multiple = _parse_numeric(
                outcome_payload.get("unusual_multiple") if isinstance(outcome_payload, dict) else None
            )
            if unusual_multiple is None:
                unusual_multiple = _parse_numeric(
                    outcome_payload.get("unusualMultiple") if isinstance(outcome_payload, dict) else None
                )
            if unusual_multiple is None and symbol:
                baseline_stats = baseline_map.get(symbol)
                amount_max = _parse_numeric(event_context.get("amount_max"))
                if baseline_stats and amount_max is not None and baseline_stats[0] > 0:
                    unusual_multiple = amount_max / baseline_stats[0]

            event_ts = event_context.get("ts")
            if unusual_multiple is not None and isinstance(event_ts, datetime):
                confirmation_summary = None
                if symbol and symbol in confirmation_metrics_map:
                    confirmation_summary = confirmation_metrics_map[symbol].as_dict()

                calc_score, calc_band = calculate_smart_score(
                    unusual_multiple=unusual_multiple,
                    amount_max=_parse_numeric(event_context.get("amount_max")),
                    ts=event_ts,
                    confirmation_30d=confirmation_summary,
                )
                if not isinstance(smart_score, (int, float)):
                    smart_score = calc_score
                if not isinstance(smart_band, str):
                    smart_band = calc_band

        display_metrics = trade_outcome_display_metrics(matched_outcome)

        trades.append({
            "estimated_trade_value": _estimated_trade_value(tx.amount_range_min, tx.amount_range_max),
            "estimated_shares": _estimated_shares(
                tx.amount_range_min,
                tx.amount_range_max,
                matched_outcome.entry_price if matched_outcome else None,
            ),
            "id": tx.id,
            "event_id": matched_outcome.event_id if matched_outcome else None,
            "symbol": display_symbol if s is not None else (classification.symbol if classification and classification.asset_class == "crypto" else None),
            "security_name": security_name,
            "sector": sector,
            "asset_class": s.asset_class if s is not None else (classification.asset_class if classification else "other"),
            "instrument_type": classification.instrument_type if classification else None,
            "maturity_date": classification.maturity_date if classification else None,
            "duration_days": classification.duration_days if classification else None,
            "duration_label": classification.duration_label if classification else None,
            "coupon_rate": classification.coupon_rate if classification else None,
            "cusip": classification.cusip if classification else None,
            "transaction_type": tx.transaction_type,
            "trade_date": tx.trade_date.isoformat() if tx.trade_date else None,
            "report_date": tx.report_date.isoformat() if tx.report_date else None,
            "amount_range_min": tx.amount_range_min,
            "amount_range_max": tx.amount_range_max,
            "price": matched_outcome.entry_price if matched_outcome else None,
            "trade_price": matched_outcome.entry_price if matched_outcome else None,
            "estimated_price": matched_outcome.entry_price if matched_outcome else None,
            "current_price": matched_outcome.current_price if matched_outcome else None,
            "pnl_pct": display_metrics.return_pct,
            "return_pct": display_metrics.return_pct,
            "alpha_pct": display_metrics.alpha_pct,
            "pnl_source": (
                "eod"
                if display_metrics.return_pct is not None and matched_outcome is not None and matched_outcome.entry_price is not None
                else display_metrics.pnl_source
            ),
            "outcome_status": _safe_outcome_status(matched_outcome.scoring_status) if matched_outcome else "pending",
            "outcome_skip_reason": (
                _safe_outcome_status(matched_outcome.scoring_status)
                if matched_outcome is not None and display_metrics.return_pct is None
                else ("no_trade_outcomes_row" if matched_outcome is None else None)
            ),
            "outcome_methodology": matched_outcome.methodology_version if matched_outcome else None,
            "outcome_error": matched_outcome.scoring_error if matched_outcome else None,
            "price_basis": "EOD" if matched_outcome is not None and matched_outcome.entry_price is not None else None,
            "smart_score": smart_score if isinstance(smart_score, (int, float)) else None,
            "smart_band": smart_band if isinstance(smart_band, str) else None,
        })

    return trades


# --- App --------------------------------------------------------------------

app = FastAPI(title="Walnut Market Terminal", version="0.1.0")

_HEAVY_ROUTE_WAIT_SECONDS = float(os.getenv("HEAVY_ROUTE_WAIT_SECONDS", "2") or 2)
_HEAVY_ROUTE_MAX_CONCURRENCY = int(os.getenv("HEAVY_ROUTE_MAX_CONCURRENCY", "2") or 2)
_HEAVY_ROUTE_SEMAPHORE = threading.BoundedSemaphore(max(_HEAVY_ROUTE_MAX_CONCURRENCY, 1))
_PUBLIC_PROFILE_SSR_SEMAPHORE = threading.BoundedSemaphore(2)
_TICKER_CHART_SEMAPHORE = threading.BoundedSemaphore(int(os.getenv("TICKER_CHART_MAX_CONCURRENCY", "2") or 2))
_TICKER_WIDGET_SEMAPHORE = threading.BoundedSemaphore(int(os.getenv("TICKER_WIDGET_MAX_CONCURRENCY", "3") or 3))
_ANALYTICS_TEMPORARILY_UNAVAILABLE = "Analytics temporarily unavailable. Try again shortly."
_MEMBER_ANALYTICS_CACHE_TTL_SECONDS = int(os.getenv("MEMBER_ANALYTICS_CACHE_TTL_SECONDS", "900") or 900)
_MEMBER_ANALYTICS_CACHE = ResponseMemoryCache(max_bytes=8 * 1024 * 1024)
_MEMBER_ANALYTICS_CACHE_LOCK = threading.Lock()


def _member_analytics_cache_ttl_seconds() -> int:
    return max(0, min(3600, _MEMBER_ANALYTICS_CACHE_TTL_SECONDS))


def _member_analytics_cache_key(kind: str, member_id: str, lookback_days: int, benchmark: str) -> str | None:
    if _member_analytics_cache_ttl_seconds() <= 0:
        return None
    return "member_analytics:" + json.dumps(
        {
            "kind": kind,
            "member_id": (member_id or "").strip().upper(),
            "lookback_days": int(lookback_days),
            "benchmark": (benchmark or "SPY").strip().upper(),
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _member_analytics_cache_get(cache_key: str | None) -> dict[str, Any] | None:
    if not cache_key:
        return None
    now = time.time()
    with _MEMBER_ANALYTICS_CACHE_LOCK:
        cached = _MEMBER_ANALYTICS_CACHE.get(cache_key)
        if cached is None:
            return None
        expires_at, payload = cached
        if expires_at <= now:
            _MEMBER_ANALYTICS_CACHE.pop(cache_key, None)
            return None
        logger.info("member_analytics_cache_hit key=%s", cache_key.split(":", 1)[0])
        return copy.deepcopy(payload)


def _member_analytics_cache_set(cache_key: str | None, payload: dict[str, Any]) -> dict[str, Any]:
    if cache_key:
        with _MEMBER_ANALYTICS_CACHE_LOCK:
            _MEMBER_ANALYTICS_CACHE[cache_key] = (time.time() + _member_analytics_cache_ttl_seconds(), copy.deepcopy(payload))
    return payload
_PUBLIC_GET_RESPONSE_CACHE = ResponseMemoryCache(
    max_bytes=32 * 1024 * 1024,
    retain_until=lambda value: value[0] + _public_get_cache_stale_seconds(),
)
_PUBLIC_GET_RESPONSE_INFLIGHT: dict[str, asyncio.Event] = {}
_PUBLIC_GET_RESPONSE_CACHE_LOCK = threading.Lock()
_PUBLIC_GET_RESPONSE_CACHE_STATS: dict[str, int] = {"hit": 0, "stale": 0, "store": 0, "miss": 0, "bypass": 0}
_PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE = ResponseMemoryCache(max_bytes=8 * 1024 * 1024)
_PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE_LOCK = threading.Lock()
_TICKER_CHART_INFLIGHT: dict[str, dict] = {}
_TICKER_CHART_INFLIGHT_LOCK = threading.Lock()
_CSRF_UNSAFE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_CSRF_EXEMPT_PATHS = {
    "/api/auth/google/callback",
    "/api/billing/stripe/webhook",
}
_CSRF_ORIGIN_ENV_VARS = (
    "FRONTEND_ORIGINS",
    "FRONTEND_BASE_URL",
    "APP_BASE_URL",
    "FRONTEND_URL",
    "CORS_ALLOW_ORIGINS",
)


def _normalize_request_origin(value: str | None) -> str | None:
    raw = (value or "").strip().rstrip("/")
    if not raw or raw == "*":
        return None
    parsed = urlparse(raw)
    if not parsed.scheme or not parsed.hostname:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        return None
    host = parsed.hostname.lower()
    try:
        port = parsed.port
    except ValueError:
        return None
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host = f"{host}:{port}"
    return f"{scheme}://{host}"


def _csrf_trusted_origins() -> set[str]:
    origins: set[str] = set()
    for name in _CSRF_ORIGIN_ENV_VARS:
        for origin in split_origins(os.getenv(name)):
            normalized = _normalize_request_origin(origin)
            if normalized:
                origins.add(normalized)

    for origin in _DEFAULT_PRODUCTION_FRONTEND_ORIGINS:
        normalized = _normalize_request_origin(origin)
        if normalized:
            origins.add(normalized)

    if not is_production():
        for origin in _DEFAULT_LOCAL_FRONTEND_ORIGINS:
            normalized = _normalize_request_origin(origin)
            if normalized:
                origins.add(normalized)
    return origins


def _csrf_origin_allowed(request: Request) -> bool:
    trusted = _csrf_trusted_origins()
    origin = request.headers.get("origin")
    if origin:
        return _normalize_request_origin(origin) in trusted
    referer = request.headers.get("referer")
    if referer:
        return _normalize_request_origin(referer) in trusted
    return False


def _csrf_origin_check_required(request: Request) -> bool:
    if request.method.upper() not in _CSRF_UNSAFE_METHODS:
        return False
    if request.url.path in _CSRF_EXEMPT_PATHS:
        return False
    return SESSION_COOKIE_NAME in request.cookies


def _public_get_cache_ttl_seconds() -> int:
    try:
        return max(0, min(60, int(os.getenv("PUBLIC_GET_RESPONSE_CACHE_TTL_SECONDS", "30") or 30)))
    except ValueError:
        return 30


def _public_get_cache_stale_seconds() -> int:
    try:
        return max(0, min(300, int(os.getenv("PUBLIC_GET_RESPONSE_CACHE_STALE_SECONDS", "120") or 120)))
    except ValueError:
        return 120


def _public_get_cache_dedupe_wait_seconds() -> float:
    try:
        return max(0.0, min(5.0, float(os.getenv("PUBLIC_GET_RESPONSE_CACHE_DEDUPE_WAIT_SECONDS", "3") or 3)))
    except ValueError:
        return 3.0


def _is_public_get_cacheable_path(path: str) -> bool:
    lower_path = (path or "").rstrip("/").lower()
    if lower_path in {"/api/feed", "/api/events", "/api/plan-config", "/api/search/suggest"}:
        return True
    parts = [part for part in lower_path.split("/") if part]
    if len(parts) == 3 and parts[:2] == ["api", "tickers"]:
        return True
    if len(parts) == 4 and parts[:2] == ["api", "tickers"] and parts[3] in {"context-bundle", "signals-summary", "government-contracts"}:
        return True
    if len(parts) == 4 and parts[:2] == ["api", "tickers"] and parts[3] == "chart-bundle":
        return True
    if len(parts) == 4 and parts[:2] == ["api", "insiders"] and parts[3] == "summary":
        return True
    return False


def _is_public_get_complete_data_path(path: str) -> bool:
    lower_path = (path or "").rstrip("/").lower()
    if lower_path in {"/api/feed", "/api/events"}:
        return True
    parts = [part for part in lower_path.split("/") if part]
    return len(parts) == 4 and parts[:2] == ["api", "tickers"] and parts[3] in {
        "context-bundle",
        "signals-summary",
        "government-contracts",
    }


def _public_get_cache_stat(name: str) -> None:
    _PUBLIC_GET_RESPONSE_CACHE_STATS[name] = _PUBLIC_GET_RESPONSE_CACHE_STATS.get(name, 0) + 1


def _public_get_cache_key_hash(cache_key: str) -> str:
    return hashlib.sha256(cache_key.encode("utf-8")).hexdigest()[:12]


def _normalized_public_bool(value: str | None, *, default: bool) -> str:
    if value is None or value == "":
        return "1" if default else "0"
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return "1"
    if normalized in {"0", "false", "no", "n", "off"}:
        return "0"
    return "1" if default else "0"


def _normalized_public_int(value: str | None, *, default: int, minimum: int, maximum: int) -> int:
    try:
        parsed = int(value) if value not in {None, ""} else default
    except (TypeError, ValueError):
        parsed = default
    return max(minimum, min(maximum, parsed))


def _normalized_public_string(value: str | None, *, default: str = "") -> str:
    cleaned = (value or default or "").strip()
    return cleaned.casefold()


def _normalized_events_public_query(request: Request) -> list[tuple[str, str]]:
    params = request.query_params
    limit = _normalized_public_int(params.get("limit"), default=25, minimum=1, maximum=1000)
    page_size = _normalized_public_int(params.get("page_size"), default=limit, minimum=1, maximum=1000)
    offset = _normalized_public_int(params.get("offset"), default=0, minimum=0, maximum=1_000_000)
    payload = _normalized_public_string(params.get("payload"), default="compact") or "compact"
    if payload not in {"compact", "full"}:
        payload = "compact"
    normalized: list[tuple[str, str]] = [
        ("asset_class", _normalized_public_string(params.get("asset_class") or params.get("asset_type"))),
        ("chamber", _normalized_public_string(params.get("chamber"))),
        ("cursor", (params.get("cursor") or "").strip()),
        ("department", _normalized_public_string(params.get("department"))),
        ("enrich_prices", _normalized_public_bool(params.get("enrich_prices"), default=True)),
        ("event_type", _normalized_public_string(params.get("event_type") or params.get("types") or params.get("mode"))),
        ("filed_after_max", (params.get("filed_after_max") or "").strip()),
        ("include_net_flows", _normalized_public_bool(params.get("include_net_flows"), default=False)),
        ("limit", str(limit)),
        ("max_amount", (params.get("max_amount") or "").strip()),
        ("member", _normalized_public_string(params.get("member"))),
        ("member_id", _normalized_public_string(params.get("member_id"))),
        ("min_amount", (params.get("min_amount") or "").strip()),
        ("offset", str(offset)),
        ("ownership", _normalized_public_string(params.get("ownership"))),
        ("page_size", str(page_size)),
        ("party", _normalized_public_string(params.get("party"))),
        ("payload", payload),
        ("feed_epoch", current_feed_events_epoch()),
        ("pnl_max", (params.get("pnl_max") or "").strip()),
        ("pnl_min", (params.get("pnl_min") or "").strip()),
        ("recent_days", (params.get("recent_days") or "").strip()),
        ("role", _normalized_public_string(params.get("role"))),
        ("signal_min", (params.get("signal_min") or "").strip()),
        ("since", (params.get("since") or "").strip()),
        ("symbol", ",".join(sorted({normalize_symbol(value) or value.strip().upper() for value in params.getlist("symbol") + params.getlist("ticker") if value.strip()}))),
        ("tape", _normalized_public_string(params.get("tape"))),
        ("trade_type", _normalized_public_string(params.get("trade_type"))),
        ("transaction_type", _normalized_public_string(params.get("transaction_type"))),
        ("whale", _normalized_public_bool(params.get("whale"), default=False)),
    ]
    return normalized


def _accepts_public_snapshot(request: Request) -> bool:
    return request.query_params.get("public_snapshot") == "1" and not any(
        key in request.headers for key in ("authorization", "cookie", "x-ct-entitlement-tier",
                                          "x-walnut-active-user", "x-api-key")
    )


def _normalized_ticker_context_bundle_public_query(request: Request) -> list[tuple[str, str]]:
    params = request.query_params
    side = _normalized_public_string(params.get("side"), default="all") or "all"
    if side not in {"all", "buy", "sell", "buy_or_sell", "award", "inkind", "exempt"}:
        side = "all"
    return [
        ("cached_only", _normalized_public_bool(params.get("cached_only"), default=False)),
        ("public_snapshot", "1" if _accepts_public_snapshot(request) else "0"),
        ("side", side),
        ("limit", str(_normalized_public_int(params.get("limit"), default=3, minimum=1, maximum=3))),
        ("lookback_days", str(_normalized_public_int(params.get("lookback_days"), default=30, minimum=1, maximum=365))),
    ]


def _is_secondary_analytics_path(path: str) -> bool:
    lower_path = (path or "").rstrip("/").lower()
    return (
        lower_path.startswith("/api/insiders/")
        and lower_path.endswith(("/summary", "/trades", "/alpha-summary", "/top-tickers", "/stock-chart"))
    ) or (
        lower_path.startswith("/api/members/")
        and lower_path.endswith(("/alpha-summary", "/performance", "/portfolio-performance", "/trades"))
    )


def _analytics_panel_name(path: str) -> str:
    lower_path = (path or "").rstrip("/").lower()
    if lower_path.startswith("/api/insiders/"):
        return lower_path.rsplit("/", 1)[-1] or "insider"
    if lower_path.startswith("/api/members/"):
        return lower_path.rsplit("/", 1)[-1] or "member"
    return "unknown"


_ATTRIBUTION_ROUTE_FAMILIES: tuple[tuple[str, str], ...] = (
    ("/api/search", "search"),
    ("/api/market/quotes", "market_quotes"),
    ("/api/tickers/", "ticker"),
    ("/api/insiders/", "insider"),
    ("/api/members/", "member"),
    ("/api/institutions/", "institution"),
    ("/api/signals", "signals"),
    ("/api/screener", "screener"),
    ("/api/watchlists", "watchlists"),
    ("/api/monitoring", "monitoring"),
    ("/api/auth", "auth"),
    ("/api/account", "auth"),
    ("/api/events", "feed"),
    ("/api/feed", "feed"),
)
_ATTRIBUTION_FRONTEND_FAMILIES: tuple[tuple[str, str], ...] = (
    ("/search", "search"),
    ("/ticker/", "ticker"),
    ("/insider/", "insider"),
    ("/member/", "member"),
    ("/institution/", "institution"),
    ("/feed", "feed"),
    ("/signals", "signals"),
    ("/screener", "screener"),
    ("/watchlists", "watchlists"),
    ("/monitoring", "monitoring"),
)
_PREFETCH_HEADER_NAMES = ("purpose", "sec-purpose", "x-middleware-prefetch", "next-router-prefetch", "x-nextjs-data")
_SAFE_TIER_VALUES = {"logged_out", "free", "premium", "pro", "admin"}


def _bounded_log_value(value: str | None, *, max_length: int = 96) -> str:
    cleaned = re.sub(r"\s+", " ", (value or "").strip())
    if not cleaned:
        return "none"
    return cleaned[:max_length]


def _safe_header_value(request: Request, name: str, *, max_length: int = 48) -> str:
    return _bounded_log_value(request.headers.get(name), max_length=max_length)


def _hash_user_agent(user_agent: str | None) -> str:
    raw = (user_agent or "").strip()
    if not raw:
        return "none"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _classify_user_agent(request: Request) -> str:
    return _shared_classify_user_agent(request)


def _is_explicit_prefetch_request(request: Request) -> bool:
    return _shared_is_explicit_prefetch_request(request)


def _is_logged_out_bot_or_crawler_request(request: Request) -> bool:
    return _shared_is_logged_out_bot_or_crawler_request(request)


def _is_inactive_logged_out_ssr_request(request: Request) -> bool:
    return _shared_is_inactive_logged_out_ssr_request(request)


def _is_inactive_logged_out_api_request(request: Request) -> bool:
    return _shared_is_inactive_logged_out_api_request(request)


def _should_bypass_heavy_route_slot(request: Request, priority: RoutePriority) -> bool:
    if priority != RoutePriority.HEAVY:
        return False
    return _is_inactive_logged_out_api_request(request)


def _is_logged_out_direct_api_request(request: Request) -> bool:
    return _shared_is_logged_out_direct_api_request(request)


def _api_prefetch_response(request: Request, *, endpoint: str) -> Response | None:
    return _shared_api_prefetch_response(request, endpoint=endpoint, logger=logger)


PROFILE_OVERVIEW_CACHE_TTL_SECONDS = 900
CONGRESS_OVERVIEW_CACHE_VERSION = "active_members_v3"
DEPARTMENTS_OVERVIEW_CACHE_VERSION = "department_row_prior_values_v1"
_PROFILE_OVERVIEW_RESPONSE_CACHE = ResponseMemoryCache(
    max_bytes=16 * 1024 * 1024, max_entries=100,
    retain_until=lambda value: value[0] + PROFILE_OVERVIEW_CACHE_TTL_SECONDS,
    clock=lambda: time.monotonic(),
)
_PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK = threading.Lock()
_PROFILE_OVERVIEW_INFLIGHT: dict[tuple[Any, ...], threading.Event] = {}


def _profile_overview_cache_ttl(key: tuple[Any, ...]) -> int:
    """Profile aggregates are derived from ingested data, not live market calls."""
    family = str(key[0] if key else "")
    if family in {"profiles_institutions_overview", "profiles_summary"}:
        # The landing dashboard combines several large public-data aggregates.
        # Hourly freshness keeps it responsive without presenting stale market data.
        return 60 * 60
    return 5 * 60


def _profile_overview_can_serve_stale(family: str) -> bool:
    return family == "profiles_summary" or (family.startswith("profiles_") and family.endswith("_overview"))


def _profile_overview_persistent_key(key: tuple[Any, ...]) -> str:
    raw = json.dumps(key, separators=(",", ":"), default=str)
    return f"profile-overview:v32:{hashlib.sha256(raw.encode('utf-8')).hexdigest()}"


def _profile_overview_database_cache_get(db: Session, key: tuple[Any, ...], *, now: datetime) -> Any | None:
    row = db.get(TickerContextBundleCache, _profile_overview_persistent_key(key))
    if row is None:
        return None
    generated_at = row.generated_at
    if generated_at.tzinfo is None:
        generated_at = generated_at.replace(tzinfo=timezone.utc)
    try:
        payload = json.loads(row.payload_json or "{}")
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    family = str(key[0] if key else "")
    if family == "profiles_summary" and bool(key[4] if len(key) > 4 else False) and "activity_mix" not in payload:
        return None
    if (now - generated_at.astimezone(timezone.utc)).total_seconds() > _profile_overview_cache_ttl(key):
        expires_at = row.expires_at
        if expires_at is not None and expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if not _profile_overview_can_serve_stale(family) or expires_at is None or expires_at.astimezone(timezone.utc) <= now:
            return None
    return payload


def _profile_overview_database_cache_set(db: Session, key: tuple[Any, ...], payload: Any, *, now: datetime) -> None:
    if not isinstance(payload, dict):
        return
    cache_key = _profile_overview_persistent_key(key)
    try:
        row = db.get(TickerContextBundleCache, cache_key)
        if row is None:
            db.add(
                TickerContextBundleCache(
                    cache_key=cache_key,
                    symbol="PROFILE_OVERVIEW",
                    user_segment="shared",
                    payload_json=json.dumps(payload, default=str, separators=(",", ":")),
                    generated_at=now,
                    stale_after=now + timedelta(seconds=_profile_overview_cache_ttl(key)),
                    expires_at=now + timedelta(days=1),
                )
            )
        else:
            row.payload_json = json.dumps(payload, default=str, separators=(",", ":"))
            row.generated_at = now
            row.stale_after = now + timedelta(seconds=_profile_overview_cache_ttl(key))
            row.expires_at = now + timedelta(days=1)
        db.commit()
    except Exception:
        db.rollback()
        logger.info("profile overview persistent cache write failed", exc_info=True)


def _cached_profile_overview_response(
    db: Session,
    key: tuple[Any, ...],
    builder: Any,
    *,
    force_refresh: bool = False,
) -> Any:
    owns_build = False
    inflight: threading.Event | None = None
    while True:
        now = time.monotonic()
        with _PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK:
            cached = _PROFILE_OVERVIEW_RESPONSE_CACHE.get(key)
            if not force_refresh and cached is not None and now - cached[0] <= PROFILE_OVERVIEW_CACHE_TTL_SECONDS:
                return copy.deepcopy(cached[1])
        if not force_refresh:
            database_now = datetime.now(timezone.utc)
            database_cached = _profile_overview_database_cache_get(db, key, now=database_now)
            if database_cached is not None:
                with _PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK:
                    _PROFILE_OVERVIEW_RESPONSE_CACHE[key] = (now, copy.deepcopy(database_cached))
                return database_cached
        with _PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK:
            inflight = _PROFILE_OVERVIEW_INFLIGHT.get(key)
            if inflight is None:
                inflight = threading.Event()
                _PROFILE_OVERVIEW_INFLIGHT[key] = inflight
                owns_build = True
                break
        if not inflight.wait(timeout=120):
            continue

    try:
        payload = builder()
        _profile_overview_database_cache_set(db, key, payload, now=datetime.now(timezone.utc))
        with _PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK:
            cache_time = time.monotonic()
            _PROFILE_OVERVIEW_RESPONSE_CACHE[key] = (cache_time, copy.deepcopy(payload))
            if len(_PROFILE_OVERVIEW_RESPONSE_CACHE) > 100:
                stale_before = cache_time - PROFILE_OVERVIEW_CACHE_TTL_SECONDS
                for cache_key, (created_at, _) in list(_PROFILE_OVERVIEW_RESPONSE_CACHE.items()):
                    if created_at < stale_before:
                        _PROFILE_OVERVIEW_RESPONSE_CACHE.pop(cache_key, None)
        return payload
    finally:
        if owns_build and inflight is not None:
            with _PROFILE_OVERVIEW_RESPONSE_CACHE_LOCK:
                if _PROFILE_OVERVIEW_INFLIGHT.get(key) is inflight:
                    _PROFILE_OVERVIEW_INFLIGHT.pop(key, None)
                inflight.set()


def _profile_prewarm_deferred(db: Session, key: tuple[Any, ...], now: datetime) -> bool:
    """Only scheduled builds call this, once per cache key in their own session."""
    if db.get_bind().dialect.name != "postgresql":
        return False
    # The cache writer commits each key. Limit parallel scans in this
    # transaction only, leaving requests and subsequent pool users unchanged.
    db.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
    writer = db.scalar(text("""
        SELECT EXISTS (
            SELECT 1 FROM pg_locks
            WHERE locktype = 'advisory' AND granted AND mode = 'ExclusiveLock'
              AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND classid = 0 AND objid = 84193690 AND objsubid = 1
        )
    """))
    # The :08 and :38 runs previously rebuilt both hour-long families
    # together, even halfway through their freshness window. Split them
    # across those existing slots. Only skip a valid, recent, exact key.
    stagger = os.getenv("PROFILE_OVERVIEW_STAGGER_HOURLY") == "1" and (
        (key[0] == "profiles_summary" and now.minute < 30)
        or (key[0] == "profiles_institutions_overview" and now.minute >= 30)
    )
    if not writer and not stagger:
        return False

    # Never move dates forward or write back a stale response. Require the
    # exact entitlement key to remain usable across the overnight schedule gap.
    row = db.get(TickerContextBundleCache, _profile_overview_persistent_key(key))
    if (row is None or row.symbol != "PROFILE_OVERVIEW" or row.user_segment != "shared"
            or row.generated_at is None or row.expires_at is None):
        return False
    generated = row.generated_at
    expires = row.expires_at
    if generated.tzinfo is None:
        generated = generated.replace(tzinfo=timezone.utc)
    if expires.tzinfo is None:
        expires = expires.replace(tzinfo=timezone.utc)
    if generated > now or not now + timedelta(hours=13) < expires <= generated + timedelta(days=1):
        return False
    if not writer:
        stale_after = row.stale_after
        if stale_after is None:
            return False
        if stale_after.tzinfo is None:
            stale_after = stale_after.replace(tzinfo=timezone.utc)
        if (now - generated > timedelta(minutes=40) or stale_after <= now
                or now - generated >= timedelta(seconds=_profile_overview_cache_ttl(key))):
            return False
    payload = _profile_overview_database_cache_get(db, key, now=now)
    if not payload:
        return False
    if key[0] == "profiles_summary":
        cards = payload.get("cards")
        if not isinstance(cards, list) or payload.get("status") != "ok":
            return False
        institutions = [c for c in cards if isinstance(c, dict) and c.get("kind") == "institutions"]
        return len(institutions) == 1 and institutions[0].get("locked") is (not key[3])
    if not isinstance(payload.get("summary"), list) or not payload["summary"]:
        return False
    if key[0] == "profiles_institutions_overview" and not key[3]:
        return payload.get("status") == "pro_locked" and payload.get("locked") is True
    return payload.get("status") == "ok" and not payload.get("locked")


def _run_profile_overview_prewarm(*, force_refresh: bool = False) -> dict[str, object]:
    """Warm the shared Profiles dashboard payloads after startup or on a schedule."""
    activity_per_type = 5
    cache_keys = (
        ("profiles_summary", "all", 25, False, True, activity_per_type),
        ("profiles_summary", "all", 25, True, True, activity_per_type),
    )
    refreshed_keys: list[tuple[Any, ...]] = []
    deferred_keys: list[tuple[Any, ...]] = []
    db = SessionLocal()

    def rest_between_reads(seconds: float) -> None:
        # Only this private scheduled session can yield. End its read
        # transaction before sleeping and restore the local scan limit.
        if db.get_bind().dialect.name != "postgresql" or db.new or db.dirty or db.deleted:
            return
        db.rollback()
        time.sleep(seconds)
        db.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))

    batch = SummaryBatch(rest_between_reads) if force_refresh else None

    def warm(key: tuple[Any, ...], builder: Any) -> None:
        if force_refresh and _profile_prewarm_deferred(db, key, datetime.now(timezone.utc)):
            db.rollback()  # End the read-only check before inspecting another key.
            deferred_keys.append(key)
            return
        _cached_profile_overview_response(db, key, builder, force_refresh=force_refresh)
        refreshed_keys.append(key)

    try:
        # The live report bypasses the legacy paid aggregate. Don't run that
        # aggregation on the scheduler while the pinned report is configured.
        # Prime the immutable files in the serving process only, before taking
        # a database connection. The first reader still verifies the ledger.
        from app.services import institutional_dashboard as dashboard

        pinned = bool(os.getenv(dashboard.PIN) and os.getenv("WALNUT_13F_HOLDINGS_DIR"))
        if pinned and not force_refresh:
            pinned = dashboard.snapshot.enabled() is not None

        # Institutions can switch filing quarters immediately after a recovery.
        # Warm it first so an unrelated overview cannot delay that visible update.
        for include_details in (False, True):
            if include_details and pinned:
                continue
            institution_key = ("profiles_institutions_overview", None, None, include_details)
            warm(
                institution_key,
                lambda include_details=include_details: build_institutions_overview(
                    db,
                    include_details=include_details,
                ),
            )
        for key in cache_keys:
            include_institutions = bool(key[3])
            warm(
                key,
                lambda include_institutions=include_institutions: build_profiles_summary(
                    db,
                    _batch=batch,
                    activity_type="all",
                    activity_limit=25,
                    activity_per_type=activity_per_type,
                    include_institutions=include_institutions,
                    include_activity=True,
                ),
            )
        congress_key = ("profiles_congress_overview", "all", 365, CONGRESS_OVERVIEW_CACHE_VERSION)
        warm(
            congress_key,
            lambda: build_congress_overview(db, chamber="all", period_days=365),
        )
        insiders_key = ("profiles_insiders_overview", "", 365)
        warm(
            insiders_key,
            lambda: build_insiders_overview(db, period_days=365),
        )
        departments_key = ("profiles_departments_overview", None, 365, DEPARTMENTS_OVERVIEW_CACHE_VERSION)
        warm(
            departments_key,
            lambda: build_departments_overview(db, period_days=365),
        )
    finally:
        db.close()
    return {
        "status": "deferred" if deferred_keys else "ok", "force_refresh": force_refresh,
        "cache_entries_refreshed": len(refreshed_keys), "cache_keys": [str(key[0]) for key in refreshed_keys],
        "cache_entries_deferred": len(deferred_keys), "deferred_keys": [str(key[0]) for key in deferred_keys],
    }


def _request_route_family(path: str, header_family: str | None = None) -> str:
    header = _bounded_log_value(header_family, max_length=40).lower().replace("-", "_")
    if header and header != "none":
        return header
    lower_path = (path or "").rstrip("/").lower() or "/"
    for prefix, family in _ATTRIBUTION_ROUTE_FAMILIES:
        if lower_path.startswith(prefix):
            return family
    for prefix, family in _ATTRIBUTION_FRONTEND_FAMILIES:
        if lower_path.startswith(prefix):
            return family
    return "other"


def _sanitize_referer(value: str | None) -> tuple[str, str]:
    return _shared_sanitize_referer(value)


def _request_auth_state(request: Request) -> tuple[str, str]:
    return _shared_request_auth_state(request)


def _request_source(request: Request, user_agent_class: str) -> str:
    return _shared_request_source(request, user_agent_class)


def _request_attribution_sample_rate() -> float:
    try:
        return max(0.0, min(1.0, float(os.getenv("WALNUT_REQUEST_ATTRIBUTION_SAMPLE_RATE", "0.02") or 0.02)))
    except ValueError:
        return 0.02


def _request_attribution_debug_enabled() -> bool:
    return os.getenv("WALNUT_REQUEST_ATTRIBUTION_DEBUG", "false").strip().lower() in {"1", "true", "yes", "on"}


def _should_log_request_attribution(
    *,
    path: str,
    status_code: int,
    duration_ms: float,
    priority: RoutePriority,
    user_agent_class: str | None = None,
) -> bool:
    if status_code >= 500:
        return True
    if priority == RoutePriority.HEAVY and status_code >= 400:
        return True
    if user_agent_class in {"bot", "crawler", "prefetch"} and _request_route_family(path) != "other":
        return True
    threshold_ms = float(os.getenv("REQUEST_ATTRIBUTION_SLOW_LOG_MS", os.getenv("API_SLOW_REQUEST_LOG_MS", "2000")) or 2000)
    if duration_ms >= threshold_ms:
        return True
    if _request_attribution_debug_enabled() and _request_route_family(path) != "other":
        return True
    return random.random() < _request_attribution_sample_rate()


def _request_attribution_fields(request: Request, *, priority: RoutePriority) -> dict[str, Any]:
    user_agent = request.headers.get("user-agent")
    user_agent_class = _classify_user_agent(request)
    referer_host, referer_path = _sanitize_referer(request.headers.get("referer"))
    auth_state, plan_tier = _request_auth_state(request)
    route_family = _request_route_family(request.url.path, request.headers.get("x-walnut-route-family"))
    panel = request.headers.get("x-walnut-panel") or request.headers.get("x-walnut-component") or "unknown"
    return {
        "route_family": route_family,
        "host": _bounded_log_value(request.headers.get("host"), max_length=80),
        "user_agent_class": user_agent_class,
        "user_agent": _bounded_log_value(user_agent, max_length=120),
        "user_agent_hash": _hash_user_agent(user_agent),
        "referer_host": referer_host,
        "referer_path": referer_path,
        "auth_state": auth_state,
        "plan_tier": plan_tier,
        "request_source": _request_source(request, user_agent_class),
        "panel": _bounded_log_value(panel, max_length=80),
        "walnut_page_route": _bounded_log_value(request.headers.get("x-walnut-page-route") or request.headers.get("x-walnut-route"), max_length=120),
        "purpose": _safe_header_value(request, "purpose", max_length=32),
        "sec_purpose": _safe_header_value(request, "sec-purpose", max_length=32),
        "middleware_prefetch": _safe_header_value(request, "x-middleware-prefetch", max_length=16),
        "next_router_prefetch": _safe_header_value(request, "next-router-prefetch", max_length=16),
        "walnut_request_source": _safe_header_value(request, "x-walnut-request-source", max_length=32),
        "accept": _safe_header_value(request, "accept", max_length=120),
        "sec_fetch_site": _safe_header_value(request, "sec-fetch-site", max_length=32),
        "sec_fetch_mode": _safe_header_value(request, "sec-fetch-mode", max_length=32),
        "sec_fetch_dest": _safe_header_value(request, "sec-fetch-dest", max_length=32),
        "priority": priority.value,
    }


def _log_request_attribution(
    request: Request,
    *,
    status_code: int,
    duration_ms: float,
    priority: RoutePriority,
    reason: str = "ok",
) -> None:
    fields = _request_attribution_fields(request, priority=priority)
    context = get_request_context() or {}
    if reason == "sampled" and fields["user_agent_class"] in {"bot", "crawler", "prefetch"}:
        reason = "bot_prefetch"
    log_method = logger.info if reason in {"ok", "sampled"} else logger.warning
    log_method(
        "request_attribution path=%s method=%s status=%s duration_ms=%.1f route_family=%s host=%s ua_class=%s ua=%s ua_hash=%s referer_host=%s referer_path=%s auth_state=%s plan_tier=%s request_source=%s panel=%s page_route=%s purpose=%s sec_purpose=%s middleware_prefetch=%s next_router_prefetch=%s walnut_source=%s accept=%s sec_fetch_site=%s sec_fetch_mode=%s sec_fetch_dest=%s priority=%s db_checkout_count=%s db_checkout_slow_count=%s db_query_count=%s reason=%s",
        request.url.path,
        request.method,
        status_code,
        duration_ms,
        fields["route_family"],
        fields["host"],
        fields["user_agent_class"],
        fields["user_agent"],
        fields["user_agent_hash"],
        fields["referer_host"],
        fields["referer_path"],
        fields["auth_state"],
        fields["plan_tier"],
        fields["request_source"],
        fields["panel"],
        fields["walnut_page_route"],
        fields["purpose"],
        fields["sec_purpose"],
        fields["middleware_prefetch"],
        fields["next_router_prefetch"],
        fields["walnut_request_source"],
        fields["accept"],
        fields["sec_fetch_site"],
        fields["sec_fetch_mode"],
        fields["sec_fetch_dest"],
        fields["priority"],
        context.get("db_checkout_count", 0),
        context.get("db_checkout_slow_count", 0),
        context.get("db_query_count", 0),
        reason,
    )


def _public_get_cache_key(request: Request) -> str | None:
    if request.method.upper() != "GET":
        return None
    if _public_get_cache_ttl_seconds() <= 0:
        return None
    cache_control = (request.headers.get("cache-control") or "").lower()
    pragma = (request.headers.get("pragma") or "").lower()
    if "no-cache" in cache_control or "no-store" in cache_control or "no-cache" in pragma:
        return None
    if not _is_public_get_cacheable_path(request.url.path):
        return None
    if request.headers.get("authorization") or request.headers.get("x-ct-entitlement-tier") or request.cookies:
        return None
    user_agent_class = _classify_user_agent(request)
    if user_agent_class in {"bot", "crawler", "prefetch"} or _is_explicit_prefetch_request(request):
        return None
    normalized_path = request.url.path.rstrip("/")
    if normalized_path.lower() == "/api/events":
        # Explicit sort requests must reach the authenticated Pro check even
        # if an ordinary public page is already cached.
        if request.query_params.get("sort_by") or request.query_params.get("sort_dir"):
            return None
        query_items = _normalized_events_public_query(request)
        return json.dumps([normalized_path, query_items], separators=(",", ":"), sort_keys=True)
    parts = [part for part in normalized_path.lower().split("/") if part]
    if len(parts) == 4 and parts[:2] == ["api", "tickers"] and parts[3] == "context-bundle":
        query_items = _normalized_ticker_context_bundle_public_query(request)
        return json.dumps([normalized_path, query_items], separators=(",", ":"), sort_keys=True)
    query_items = sorted((key, value) for key, value in request.query_params.multi_items())
    request_variant = {
        "request_source": _request_source(request, user_agent_class),
        "walnut_source": _bounded_log_value(request.headers.get("x-walnut-request-source"), max_length=32),
        "ua_class": user_agent_class,
    }
    return json.dumps([normalized_path, query_items, request_variant], separators=(",", ":"), sort_keys=True)


@contextmanager
def _heavy_route_slot(route_name: str, semaphore: threading.BoundedSemaphore):
    acquired = semaphore.acquire(timeout=max(_HEAVY_ROUTE_WAIT_SECONDS, 0))
    if not acquired:
        logger.warning("api_degraded endpoint=%s error=heavy_route_saturated", route_name)
        detail = (
            _ANALYTICS_TEMPORARILY_UNAVAILABLE
            if route_name.startswith(("insider_", "member_"))
            else "Endpoint temporarily busy; please retry shortly."
        )
        raise HTTPException(status_code=503, detail=detail)
    try:
        yield
    finally:
        semaphore.release()


@app.middleware("http")
async def csrf_origin_guard(request: Request, call_next):
    if not _csrf_origin_check_required(request):
        return await call_next(request)
    if _csrf_origin_allowed(request):
        return await call_next(request)

    logger.warning(
        "csrf_origin_rejected path=%s method=%s origin_present=%s referer_present=%s",
        request.url.path,
        request.method,
        bool(request.headers.get("origin")),
        bool(request.headers.get("referer")),
    )
    return JSONResponse(status_code=403, content={"detail": "Forbidden"})


@app.middleware("http")
async def log_slow_requests(request: Request, call_next):
    started = perf_counter()
    walnut_route = request.headers.get("x-walnut-route") or "unknown"
    walnut_component = request.headers.get("x-walnut-component") or "unknown"
    priority = classify_request(request.url.path, request.query_params)
    attribution_fields = _request_attribution_fields(request, priority=priority)
    context_token = set_request_context(
        {
            "started_at": started,
            "path": request.url.path,
            "priority": priority.value,
            "walnut_route": walnut_route,
            "walnut_component": walnut_component,
            "route_family": attribution_fields["route_family"],
            "request_source": attribution_fields["request_source"],
            "user_agent_class": attribution_fields["user_agent_class"],
            "panel": attribution_fields["panel"],
        }
    )
    heavy_slot_acquired = False
    public_profile_slot_acquired = False
    heavy_slot_bypassed = _should_bypass_heavy_route_slot(request, priority)
    try:
        request_trace_enabled = os.getenv("WALNUT_REQUEST_TRACE") == "1" or not is_production()
        if request_trace_enabled and request.url.path.startswith("/api/"):
            logger.info(
                "api_route_priority path=%s method=%s priority=%s walnut_route=%s walnut_component=%s",
                request.url.path,
                request.method,
                priority.value,
                walnut_route,
                walnut_component,
            )

        # Anonymous server-rendered profile fan-out shares a small lane. Cache
        # hits are served by the outer cache before reaching this middleware.
        # Do not let a cold crawl occupy every interactive request worker.
        if (
            _is_secondary_analytics_path(request.url.path)
            and attribution_fields["request_source"] == "ssr"
            and attribution_fields["auth_state"] == "logged_out"
        ):
            # One extra summary/trades pair can wait for a short overlap.
            # Wait before acquiring a heavy slot or opening a DB session.
            public_profile_slot_acquired = await acquire_without_blocking(
                _PUBLIC_PROFILE_SSR_SEMAPHORE, min(.75, max(_HEAVY_ROUTE_WAIT_SECONDS, 0)), max_waiters=2,
            )
            if not public_profile_slot_acquired:
                _log_request_attribution(
                    request, status_code=503, duration_ms=(perf_counter() - started) * 1000,
                    priority=priority, reason="public_profile_capacity",
                )
                return JSONResponse(
                    status_code=503,
                    content={"status": "unavailable", "reason": "public_profile_capacity", "detail": "Profile temporarily busy; please retry shortly."},
                    headers={"Retry-After": "10", "Cache-Control": "no-store"},
                )
        if priority == RoutePriority.HEAVY and not heavy_slot_bypassed:
            wait_seconds = _HEAVY_ROUTE_WAIT_SECONDS
            if public_profile_slot_acquired:
                wait_seconds -= perf_counter() - started
            heavy_slot_acquired = await acquire_without_blocking(_HEAVY_ROUTE_SEMAPHORE, max(wait_seconds, 0))
            if not heavy_slot_acquired:
                elapsed_ms = (perf_counter() - started) * 1000
                logger.warning(
                    "api_degraded endpoint=%s path=%s priority=%s error=heavy_route_saturated walnut_route=%s walnut_component=%s duration_ms=%.1f",
                    request.url.path,
                    request.url.path,
                    priority.value,
                    walnut_route,
                    walnut_component,
                    elapsed_ms,
                )
                _log_request_attribution(
                    request,
                    status_code=503,
                    duration_ms=elapsed_ms,
                    priority=priority,
                    reason="heavy_route_saturated",
                )
                return JSONResponse(
                    status_code=503,
                    content={
                        "detail": (
                            _ANALYTICS_TEMPORARILY_UNAVAILABLE
                            if _is_secondary_analytics_path(request.url.path)
                            else "Heavy endpoint temporarily busy; please retry shortly."
                        ),
                        "endpoint": request.url.path,
                        "priority": priority.value,
                        "status": "unavailable",
                        "reason": "heavy_route_saturated",
                    },
                    headers={"Retry-After": str(retry_after_for_priority(priority))},
                )

        response = await call_next(request)
        elapsed_ms = (perf_counter() - started) * 1000
        if _is_secondary_analytics_path(request.url.path):
            logger.info(
                "secondary_analytics_request path=%s panel=%s status=%s priority=%s walnut_route=%s walnut_component=%s duration_ms=%.1f",
                request.url.path,
                _analytics_panel_name(request.url.path),
                response.status_code,
                priority.value,
                walnut_route,
                walnut_component,
                elapsed_ms,
            )
        if request_trace_enabled and request.url.path.startswith("/api/"):
            logger.info(
                "api_request path=%s method=%s status=%s priority=%s walnut_route=%s walnut_component=%s duration_ms=%.1f",
                request.url.path,
                request.method,
                        response.status_code,
                        priority.value,
                        walnut_route,
                        walnut_component,
                        elapsed_ms,
                    )
        if _should_log_request_attribution(
            path=request.url.path,
            status_code=response.status_code,
            duration_ms=elapsed_ms,
            priority=priority,
            user_agent_class=attribution_fields["user_agent_class"],
        ):
            reason = "status_5xx" if response.status_code >= 500 else "status_4xx" if response.status_code >= 400 else "sampled"
            if elapsed_ms >= float(os.getenv("REQUEST_ATTRIBUTION_SLOW_LOG_MS", os.getenv("API_SLOW_REQUEST_LOG_MS", "2000")) or 2000):
                reason = "slow"
            _log_request_attribution(
                request,
                status_code=response.status_code,
                duration_ms=elapsed_ms,
                priority=priority,
                reason=reason,
            )
        threshold_ms = float(os.getenv("API_SLOW_REQUEST_LOG_MS", "2000") or 2000)
        if elapsed_ms >= threshold_ms:
            endpoint = request.scope.get("endpoint")
            endpoint_name = getattr(endpoint, "__name__", None) or request.url.path
            logger.info(
                "api_timing endpoint=%s path=%s status=%s priority=%s duration_ms=%.1f",
                endpoint_name,
                request.url.path,
                response.status_code,
                priority.value,
                elapsed_ms,
            )
        return response
    finally:
        if heavy_slot_acquired:
            _HEAVY_ROUTE_SEMAPHORE.release()
        if public_profile_slot_acquired:
            _PUBLIC_PROFILE_SSR_SEMAPHORE.release()
        reset_request_context(context_token)


@app.middleware("http")
async def public_get_response_cache(request: Request, call_next):
    if request.url.path == "/api/leaderboards/preview":
        return await public_preview(request, call_next)
    cache_key = _public_get_cache_key(request)
    cache_key_hash = _public_get_cache_key_hash(cache_key) if cache_key else None
    complete_data_path = _is_public_get_complete_data_path(request.url.path) if cache_key else False
    inflight_event: asyncio.Event | None = None
    inflight_leader = False
    stale_cached: tuple[int, dict[str, str], bytes] | None = None
    if cache_key:
        now = time.time()
        with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
            cached = _PUBLIC_GET_RESPONSE_CACHE.get(cache_key)
            if cached is not None:
                expires_at, status_code, headers, body = cached
                if expires_at > now:
                    _public_get_cache_stat("hit")
                    logger.info("public_get_response_cache_hit path=%s key=%s bytes=%s", request.url.path, cache_key_hash, len(body))
                    hit_headers = dict(headers)
                    hit_headers["x-walnut-public-cache"] = "hit"
                    hit_headers["x-walnut-public-cache-key"] = cache_key_hash or ""
                    return Response(content=body, status_code=status_code, headers=hit_headers)
                if expires_at + _public_get_cache_stale_seconds() > now:
                    stale_cached = (status_code, dict(headers), body)
                else:
                    _PUBLIC_GET_RESPONSE_CACHE.pop(cache_key, None)
            inflight_event = _PUBLIC_GET_RESPONSE_INFLIGHT.get(cache_key)
            if inflight_event is None:
                inflight_event = asyncio.Event()
                _PUBLIC_GET_RESPONSE_INFLIGHT[cache_key] = inflight_event
                inflight_leader = True

        if not inflight_leader and inflight_event is not None:
            try:
                await asyncio.wait_for(inflight_event.wait(), timeout=_public_get_cache_dedupe_wait_seconds())
            except asyncio.TimeoutError:
                pass
            else:
                now = time.time()
                with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
                    cached = _PUBLIC_GET_RESPONSE_CACHE.get(cache_key)
                    if cached is not None:
                        expires_at, status_code, headers, body = cached
                        if expires_at > now:
                            _public_get_cache_stat("hit")
                            logger.info("public_get_response_cache_hit path=%s key=%s bytes=%s reason=inflight_wait", request.url.path, cache_key_hash, len(body))
                            hit_headers = dict(headers)
                            hit_headers["x-walnut-public-cache"] = "hit"
                            hit_headers["x-walnut-public-cache-key"] = cache_key_hash or ""
                            return Response(content=body, status_code=status_code, headers=hit_headers)
                        if expires_at + _public_get_cache_stale_seconds() > now:
                            stale_cached = (status_code, dict(headers), body)
                        else:
                            _PUBLIC_GET_RESPONSE_CACHE.pop(cache_key, None)
            if not inflight_leader and stale_cached is not None and not complete_data_path:
                status_code, headers, body = stale_cached
                _public_get_cache_stat("stale")
                logger.info("public_get_response_cache_stale_hit path=%s key=%s bytes=%s reason=inflight_wait", request.url.path, cache_key_hash, len(body))
                stale_headers = dict(headers)
                stale_headers["x-walnut-public-cache"] = "stale"
                stale_headers["x-walnut-public-cache-key"] = cache_key_hash or ""
                return Response(content=body, status_code=status_code, headers=stale_headers)
            if not inflight_leader and inflight_event is not None:
                await inflight_event.wait()
                now = time.time()
                with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
                    cached = _PUBLIC_GET_RESPONSE_CACHE.get(cache_key)
                    if cached is not None:
                        expires_at, status_code, headers, body = cached
                        if expires_at > now:
                            _public_get_cache_stat("hit")
                            logger.info("public_get_response_cache_hit path=%s key=%s bytes=%s reason=inflight_complete", request.url.path, cache_key_hash, len(body))
                            hit_headers = dict(headers)
                            hit_headers["x-walnut-public-cache"] = "hit"
                            hit_headers["x-walnut-public-cache-key"] = cache_key_hash or ""
                            return Response(content=body, status_code=status_code, headers=hit_headers)

    try:
        if cache_key:
            _public_get_cache_stat("miss")
            logger.info("public_get_response_cache_miss path=%s key=%s", request.url.path, cache_key_hash)
        else:
            _public_get_cache_stat("bypass")
        response = await call_next(request)
    except BaseException:
        if cache_key and inflight_leader and inflight_event is not None:
            with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
                _PUBLIC_GET_RESPONSE_INFLIGHT.pop(cache_key, None)
            inflight_event.set()
        raise
    if not cache_key or response.status_code != 200 or getattr(request.state, "dated_public_research", False):
        if cache_key and inflight_leader and inflight_event is not None:
            with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
                _PUBLIC_GET_RESPONSE_INFLIGHT.pop(cache_key, None)
            inflight_event.set()
        if cache_key and response.status_code == 503 and stale_cached is not None and not complete_data_path:
            status_code, headers, body = stale_cached
            _public_get_cache_stat("stale")
            logger.info("public_get_response_cache_stale_hit path=%s key=%s bytes=%s reason=downstream_503", request.url.path, cache_key_hash, len(body))
            stale_headers = dict(headers)
            stale_headers["x-walnut-public-cache"] = "stale"
            stale_headers["x-walnut-public-cache-key"] = cache_key_hash or ""
            return Response(content=body, status_code=status_code, headers=stale_headers)
        return response
    try:
        headers = {
            key: value
            for key, value in response.headers.items()
            if key.lower() not in {"content-length", "set-cookie"}
        }
        body = b""
        body_iterator = getattr(response, "body_iterator", None)
        if body_iterator is not None:
            async for chunk in body_iterator:
                body += bytes(chunk)
        else:
            raw_body = getattr(response, "body", b"")
            body = bytes(raw_body or b"")
        headers["x-walnut-public-cache"] = "store"
        with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
            _PUBLIC_GET_RESPONSE_CACHE[cache_key] = (
                time.time() + _public_get_cache_ttl_seconds(),
                response.status_code,
                dict(headers),
                body,
            )
            stored = cache_key in _PUBLIC_GET_RESPONSE_CACHE
            cache_entries = len(_PUBLIC_GET_RESPONSE_CACHE)
            cache_bytes = _PUBLIC_GET_RESPONSE_CACHE.charged_bytes
            _PUBLIC_GET_RESPONSE_INFLIGHT.pop(cache_key, None)
        if inflight_leader and inflight_event is not None:
            inflight_event.set()
        if not stored:
            headers["x-walnut-public-cache"] = "bypass"
        _public_get_cache_stat("store" if stored else "bypass")
        headers["x-walnut-public-cache-key"] = cache_key_hash or ""
        logger.info("public_get_response_cache_admission path=%s key=%s bytes=%s stored=%s entries=%s charged_bytes=%s",
                    request.url.path, cache_key_hash, len(body), stored, cache_entries, cache_bytes)
        return Response(content=body, status_code=response.status_code, headers=headers)
    finally:
        if cache_key and inflight_leader and inflight_event is not None:
            with _PUBLIC_GET_RESPONSE_CACHE_LOCK:
                if _PUBLIC_GET_RESPONSE_INFLIGHT.get(cache_key) is inflight_event:
                    _PUBLIC_GET_RESPONSE_INFLIGHT.pop(cache_key, None)
            inflight_event.set()


@app.exception_handler(SATimeoutError)
async def handle_db_pool_timeout(request: Request, exc: SATimeoutError):
    endpoint = request.scope.get("endpoint")
    endpoint_name = getattr(endpoint, "__name__", None) or request.url.path
    priority = classify_request(request.url.path, request.query_params)
    walnut_route = request.headers.get("x-walnut-route") or "unknown"
    walnut_component = request.headers.get("x-walnut-component") or "unknown"
    logger.warning(
        "api_degraded endpoint=%s path=%s priority=%s error=db_pool_timeout walnut_route=%s walnut_component=%s detail=%s",
        endpoint_name,
        request.url.path,
        priority.value,
        walnut_route,
        walnut_component,
        exc.__class__.__name__,
    )
    return JSONResponse(
        status_code=503,
        content={
            "detail": "Database temporarily busy; please retry shortly.",
            "endpoint": endpoint_name,
            "priority": priority.value,
        },
        headers={"Retry-After": str(retry_after_for_priority(priority))},
    )


@app.exception_handler(OperationalError)
async def handle_db_operational_error(request: Request, exc: OperationalError):
    if not is_database_locked_error(exc):
        raise exc
    endpoint = request.scope.get("endpoint")
    endpoint_name = getattr(endpoint, "__name__", None) or request.url.path
    priority = classify_request(request.url.path, request.query_params)
    logger.warning(
        "api_degraded endpoint=%s path=%s priority=%s error=database_locked",
        endpoint_name,
        request.url.path,
        priority.value,
    )
    detail = (
        "Signals temporarily unavailable, database busy"
        if request.url.path == "/api/signals/all"
        else "Database temporarily busy; please retry shortly."
    )
    return JSONResponse(
        status_code=503,
        content={"detail": detail, "endpoint": endpoint_name, "priority": priority.value},
        headers={"Retry-After": str(retry_after_for_priority(priority))},
    )

from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware


def _runtime_environment() -> str:
    return runtime_environment()


def _is_production_runtime() -> bool:
    return is_production()


def _split_origins(raw: str | None) -> list[str]:
    return split_origins(raw)


def _cors_allowed_origins() -> list[str]:
    return cors_allowed_origins()


app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_allowed_origins(),
    allow_credentials=True,
    allow_private_network=not _is_production_runtime(),
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=[
        "Authorization",
        "Content-Type",
        "Accept",
        "X-CT-Entitlement-Tier",
        "X-Walnut-Route",
        "X-Walnut-Component",
    ],
)

app.add_middleware(
    GZipMiddleware,
    minimum_size=max(512, int(os.getenv("GZIP_MINIMUM_SIZE_BYTES", "1024") or 1024)),
)


class WatchlistPayload(BaseModel):
    name: str


class FollowTickerPayload(BaseModel):
    symbol: str


WATCHLIST_TARGET_TYPES = {"ticker", "member", "insider", "department", "institution"}


def _clean_watchlist_target_type(value: str | None) -> str:
    target_type = (value or "ticker").strip().lower().replace("-", "_")
    if target_type not in WATCHLIST_TARGET_TYPES:
        raise HTTPException(status_code=422, detail="Unsupported watchlist target type")
    return target_type


def _normalize_watchlist_target_value(target_type: str, value: str | None) -> str:
    raw = (value or "").strip()
    if not raw:
        raise HTTPException(status_code=422, detail="Watchlist target value is required")
    if target_type == "ticker":
        normalized = normalize_symbol(raw)
        if not normalized:
            raise HTTPException(status_code=422, detail="Ticker symbol is required")
        return normalized
    if target_type == "member":
        return raw.upper()
    if target_type in {"insider", "institution"}:
        normalized_cik = normalize_cik(raw)
        if not normalized_cik:
            raise HTTPException(status_code=422, detail="Valid CIK is required")
        return normalized_cik
    if target_type == "department":
        return canonical_department_name(raw) or raw
    return raw


def _watchlist_target_response(item: WatchlistItem) -> dict[str, str | int | None]:
    return {
        "id": item.id,
        "type": item.target_type or "ticker",
        "value": item.target_value,
        "label": item.target_label or item.target_value,
    }


def _watchlist_target_limit_feature(target_type: str) -> str:
    if target_type == "ticker":
        return "watchlist_tickers"
    if target_type == "institution":
        return "watchlist_institutions"
    return "watchlist_people_departments"


def _watchlist_target_limit_message(target_type: str) -> str:
    if target_type == "ticker":
        return "Your current plan has reached its ticker-per-watchlist limit. Upgrade to add more symbols."
    if target_type == "institution":
        return "Following institutions in watchlists is included with Pro."
    return "Following members, insiders, and departments in watchlists is included with Premium."


def _require_account(request: Request, db: Session) -> UserAccount:
    return current_user(db, request, required=True)


def _owned_watchlist_query(user: UserAccount):
    return select(Watchlist).where(Watchlist.owner_user_id == user.id)


def _get_owned_watchlist(db: Session, user: UserAccount, watchlist_id: int) -> Watchlist:
    watchlist = db.execute(
        _owned_watchlist_query(user).where(Watchlist.id == watchlist_id)
    ).scalar_one_or_none()
    if not watchlist:
        raise HTTPException(status_code=404, detail="Watchlist not found")
    return watchlist


_STARTUP_TRUE_VALUES = {"1", "true", "yes", "on", "enabled"}
_STARTUP_BACKGROUND_TASKS: list[threading.Thread] = []


def _startup_bool_env(name: str, *, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in _STARTUP_TRUE_VALUES


def _startup_int_env(name: str, *, default: int | None = None) -> int | None:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("startup_env_invalid name=%s value=%r expected=int default=%s", name, raw, default)
        return default


def _startup_float_env(name: str, *, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        logger.warning("startup_env_invalid name=%s value=%r expected=float default=%s", name, raw, default)
        return default


def _startup_maintenance_default_enabled() -> bool:
    runtime = _runtime_environment()
    if runtime in {"test", "testing", "ci"} or os.getenv("PYTEST_CURRENT_TEST"):
        return False
    # Local/dev keeps the historical self-heal behavior. Production web startup
    # should only run maintenance when the operator opts in explicitly.
    return not _is_production_runtime()


def _startup_maintenance_enabled(name: str) -> bool:
    return _startup_bool_env(name, default=_startup_maintenance_default_enabled())


@contextmanager
def _startup_step(name: str, *, critical: bool = True):
    started = perf_counter()
    logger.info("startup_step_begin name=%s critical=%s", name, critical)
    try:
        yield
    except Exception:
        elapsed_ms = (perf_counter() - started) * 1000
        logger.exception(
            "startup_step_failed name=%s critical=%s duration_ms=%.1f",
            name,
            critical,
            elapsed_ms,
        )
        raise
    else:
        elapsed_ms = (perf_counter() - started) * 1000
        logger.info(
            "startup_step_complete name=%s critical=%s duration_ms=%.1f",
            name,
            critical,
            elapsed_ms,
        )


def _startup_step_skipped(name: str, reason: str) -> None:
    logger.info("startup_step_skipped name=%s reason=%s", name, reason)


def _is_postgres_lock_timeout(exc: BaseException) -> bool:
    message = str(exc).lower()
    return (
        "locknotavailable" in message
        or "lock timeout" in message
        or "canceling statement due to lock timeout" in message
        or "canceling statement due to statement timeout" in message
    )


def _run_required_startup_step(name: str, fn) -> None:
    try:
        with _startup_step(name, critical=True):
            fn()
    except OperationalError as exc:
        if (name == "database_base_metadata_create_all" or name.startswith("schema_")) and _is_postgres_lock_timeout(exc):
            logger.warning("startup_step_skipped name=%s critical=true reason=postgres_lock_timeout", name)
            return
        raise


def _run_optional_startup_step(name: str, fn) -> None:
    try:
        with _startup_step(name, critical=False):
            fn()
    except Exception:
        # Optional seed/maintenance work must not keep the web process from
        # serving health checks and authenticated routes.
        return


def _startup_optional_task_timeout_seconds() -> float:
    return max(_startup_float_env("STARTUP_OPTIONAL_TASK_TIMEOUT_SECONDS", default=120.0), 1.0)


def _schedule_startup_maintenance(name: str, fn) -> None:
    timeout_seconds = _startup_optional_task_timeout_seconds()

    def runner() -> None:
        _run_optional_startup_step(name, fn)

    def monitor(thread: threading.Thread) -> None:
        thread.join(timeout_seconds)
        if thread.is_alive():
            logger.warning(
                "startup_step_timeout name=%s critical=false timeout_seconds=%.1f status=still_running",
                name,
                timeout_seconds,
            )

    thread = threading.Thread(target=runner, name=f"walnut-startup-{name}", daemon=True)
    thread.start()
    _STARTUP_BACKGROUND_TASKS.append(thread)
    threading.Thread(
        target=monitor,
        args=(thread,),
        name=f"walnut-startup-monitor-{name}",
        daemon=True,
    ).start()
    logger.info(
        "startup_step_scheduled name=%s critical=false timeout_seconds=%.1f",
        name,
        timeout_seconds,
    )


def _create_all_with_startup_limits() -> None:
    if DATABASE_URL.startswith("postgresql"):
        with engine.begin() as conn:
            conn.execute(text("SET LOCAL lock_timeout = '2s'"))
            conn.execute(text("SET LOCAL statement_timeout = '10s'"))
            Base.metadata.create_all(bind=conn)
        return
    Base.metadata.create_all(bind=engine)


def _seed_plan_and_provider_config() -> None:
    db = SessionLocal()
    try:
        seed_plan_config(db)
        seed_default_provider_settings(db)
        cleanup_invalid_provider_settings(db)
        db.commit()
    finally:
        db.close()


def _seed_email_templates() -> None:
    db = SessionLocal()
    try:
        seed_default_email_templates(db)
    finally:
        db.close()


def _autoheal_if_empty() -> dict:
    """
    Boot-time self-heal: if DB has 0 transactions, run ingest pipeline.
    This prevents the "machine restarted -> empty feed until I remember token" problem.
    """
    # Allow turning off via env if you ever want it.
    if not _startup_maintenance_enabled("AUTOHEAL_ON_STARTUP"):
        return {"status": "skipped", "reason": "AUTOHEAL_ON_STARTUP disabled"}

    db = SessionLocal()
    try:
        tx_count = db.execute(select(func.count()).select_from(Transaction)).scalar_one()
    finally:
        db.close()

    if tx_count and tx_count > 0:
        return {"status": "ok", "did_ingest": False, "transactions": tx_count}

    # Empty -> run ingest chain (same as /admin/ensure_data but no token)
    steps = ["app.ingest_house", "app.ingest_senate", "app.enrich_members", "app.write_last_updated"]
    results = []
    for mod in steps:
        r = _run_module(mod, timeout_seconds=_startup_optional_task_timeout_seconds())
        results.append(r)
        if r["returncode"] != 0:
            logger.warning("startup_autoheal_failed step=%s results=%s", mod, results)
            return {"status": "failed", "step": mod, "results": results}

    # Recount
    db2 = SessionLocal()
    try:
        tx_count2 = db2.execute(select(func.count()).select_from(Transaction)).scalar_one()
    finally:
        db2.close()

    logger.info("startup_autoheal_complete transactions=%s", tx_count2)
    return {"status": "ok", "did_ingest": True, "transactions": tx_count2, "results": results}


def _needs_event_repair(db: Session) -> bool:
    missing_clause = or_(
        Event.member_name.is_(None),
        Event.member_bioguide_id.is_(None),
        Event.chamber.is_(None),
        Event.party.is_(None),
        Event.trade_type.is_(None),
        Event.amount_min.is_(None),
        Event.amount_max.is_(None),
        Event.event_date.is_(None),
        Event.symbol.is_(None),
    )
    row = db.execute(
        select(Event.id)
        .where(Event.event_type == "congress_trade")
        .where(missing_clause)
        .limit(1)
    ).scalar_one_or_none()
    return row is not None


def _run_startup_event_repair() -> None:
    limit = _startup_int_env("STARTUP_EVENT_REPAIR_LIMIT", default=500)
    db = SessionLocal()
    try:
        if not _needs_event_repair(db):
            _startup_step_skipped("startup_event_repair.work", "no_repair_needed")
            return

        from app.backfill_events_from_trades import repair_events

        repaired = repair_events(db, limit=limit)
        logger.info("startup_event_repair_complete repaired=%s limit=%s", repaired, limit)
    finally:
        db.close()


def _run_startup_autoheal() -> None:
    result = _autoheal_if_empty()
    logger.info("startup_autoheal_result status=%s result=%s", result.get("status"), result)


def _run_startup_auto_backfill() -> None:
    db = SessionLocal()
    try:
        tx_count = db.execute(select(func.count()).select_from(Transaction)).scalar_one()
        event_count = db.execute(
            select(func.count())
            .select_from(Event)
            .where(Event.event_type == "congress_trade")
        ).scalar_one()
    finally:
        db.close()

    if tx_count <= 0 or event_count != 0:
        _startup_step_skipped(
            "startup_auto_backfill.work",
            f"not_needed transactions={tx_count} congress_events={event_count}",
        )
        return

    limit = _startup_int_env("STARTUP_EVENT_BACKFILL_LIMIT", default=500)
    logger.info("startup_auto_backfill_triggered transactions=%s events=0 limit=%s", tx_count, limit)
    from app.backfill_events_from_trades import run_backfill

    results = run_backfill(
        dry_run=False,
        limit=limit,
        replace=False,
        repair=False,
        skip_verify=True,
    )
    logger.info(
        "startup_auto_backfill_complete scanned=%s inserted=%s skipped=%s limit=%s",
        results.get("scanned", 0),
        results.get("inserted", 0),
        results.get("skipped", 0),
        limit,
    )


def _log_startup_maintenance_config() -> None:
    logger.info(
        (
            "startup_maintenance_config autoheal=%s auto_repair=%s auto_backfill=%s "
            "data_enrichment_queue_enabled=%s optional_timeout_seconds=%.1f "
            "event_repair_limit=%s event_backfill_limit=%s"
        ),
        _startup_maintenance_enabled("AUTOHEAL_ON_STARTUP"),
        _startup_maintenance_enabled("AUTO_REPAIR_EVENTS_ON_STARTUP"),
        _startup_maintenance_enabled("AUTO_BACKFILL_EVENTS_ON_STARTUP"),
        os.getenv("DATA_ENRICHMENT_QUEUE_ENABLED", ""),
        _startup_optional_task_timeout_seconds(),
        _startup_int_env("STARTUP_EVENT_REPAIR_LIMIT", default=500),
        _startup_int_env("STARTUP_EVENT_BACKFILL_LIMIT", default=500),
    )


@app.on_event("startup")
def _startup_create_tables():
    _run_required_startup_step("startup_security_config", validate_startup_security_config)
    # Creates tables if missing. Does NOT delete or overwrite data.
    _run_required_startup_step("database_base_metadata_create_all", _create_all_with_startup_limits)

    schema_steps = (
        ("schema_email_notifications", lambda: ensure_email_notification_schema(engine)),
        ("schema_index_membership_metadata", lambda: ensure_index_membership_metadata_schema(engine)),
        ("schema_price_cache_volume_columns", lambda: ensure_price_cache_volume_columns(engine)),
        ("schema_quote_cache_market_cap", lambda: ensure_quote_cache_market_cap_schema(engine)),
        ("schema_fundamentals_cache", lambda: ensure_fundamentals_cache_schema(engine)),
        ("schema_fundamentals_snapshots", lambda: ensure_fundamentals_snapshot_schema(engine)),
        ("schema_analyst_consensus", lambda: ensure_analyst_consensus_schema(engine)),
        ("schema_ticker_meta_identity", lambda: ensure_ticker_meta_identity_schema(engine)),
        ("schema_search_and_insights", lambda: ensure_search_and_insights_schema(engine)),
        ("schema_search_entities", lambda: ensure_search_entities_schema(engine)),
        ("schema_macro_positioning", lambda: ensure_macro_positioning_schema(engine)),
        ("schema_market_pressure_snapshots", lambda: ensure_market_pressure_snapshot_schema(engine)),
        ("schema_leaderboard_snapshots", lambda: ensure_leaderboard_snapshot_schema(engine)),
        ("schema_strategy_storage", lambda: ensure_strategy_storage_schema(engine)),
        ("schema_ticker_content_cache", lambda: ensure_ticker_content_cache_schema(engine)),
        ("schema_ticker_financials_cache", lambda: ensure_ticker_financials_cache_schema(engine)),
        ("schema_user_account_billing", lambda: ensure_user_account_billing_schema(engine)),
        ("schema_page_analytics", lambda: ensure_page_analytics_schema(engine)),
        ("schema_provider_usage", lambda: ensure_provider_usage_schema(engine)),
        ("schema_provider_control", lambda: ensure_provider_control_schema(engine)),
        ("schema_data_enrichment_jobs", lambda: ensure_data_enrichment_jobs_schema(engine)),
        ("schema_ai_marketing", lambda: ensure_ai_marketing_schema(engine)),
        ("schema_research_memory", lambda: ensure_research_memory_schema(engine)),
        ("schema_research_evidence", lambda: ensure_research_evidence_schema(engine)),
        ("schema_research_claim_matching", lambda: ensure_research_claim_matching_schema(engine)),
        ("schema_reddit_ads_assistant", lambda: ensure_reddit_ads_assistant_schema(engine)),
        ("schema_institutional_activity", lambda: ensure_institutional_activity_schema(engine)),
        ("schema_event_columns", ensure_event_columns),
        ("schema_watchlist_item_targets", lambda: ensure_watchlist_item_target_schema(engine)),
        ("schema_watchlist_delivery_indexes", lambda: ensure_watchlist_delivery_indexes(engine)),
        ("schema_monitoring_alert_columns", ensure_monitoring_alert_columns),
        ("schema_house_annual_disclosure", ensure_house_annual_disclosure_schema),
        ("schema_trade_outcomes_amount_bigint", ensure_trade_outcomes_amount_bigint),
        ("schema_government_contracts", lambda: ensure_government_contracts_schema(engine)),
        ("schema_outcome_ledger", lambda: ensure_outcome_ledger_schema(engine)),
    )
    for name, fn in schema_steps:
        _run_required_startup_step(name, fn)
    _run_required_startup_step("seed_plan_provider_config", _seed_plan_and_provider_config)
    _run_optional_startup_step("seed_email_templates", _seed_email_templates)
    _log_startup_maintenance_config()

    if _startup_maintenance_enabled("AUTO_REPAIR_EVENTS_ON_STARTUP"):
        _schedule_startup_maintenance("startup_event_repair", _run_startup_event_repair)
    else:
        _startup_step_skipped("startup_event_repair", "AUTO_REPAIR_EVENTS_ON_STARTUP disabled")

    # Schedule self-heal after readiness; it can call providers and must not block /health.
    if _startup_maintenance_enabled("AUTOHEAL_ON_STARTUP"):
        _schedule_startup_maintenance("startup_autoheal", _run_startup_autoheal)
    else:
        _startup_step_skipped("startup_autoheal", "AUTOHEAL_ON_STARTUP disabled")

    if _startup_maintenance_enabled("AUTO_BACKFILL_EVENTS_ON_STARTUP"):
        _schedule_startup_maintenance("startup_auto_backfill", _run_startup_auto_backfill)
    else:
        _startup_step_skipped("startup_auto_backfill", "AUTO_BACKFILL_EVENTS_ON_STARTUP disabled")

    # Starts only after the service is ready, so a heavy dashboard aggregate
    # cannot delay health checks or interrupt a rolling deployment.
    if _startup_maintenance_enabled("PROFILE_OVERVIEW_PREWARM_ENABLED"):
        _schedule_startup_maintenance("startup_profile_overview_prewarm", _run_profile_overview_prewarm)
    else:
        _startup_step_skipped("startup_profile_overview_prewarm", "PROFILE_OVERVIEW_PREWARM_ENABLED disabled")


@app.on_event("startup")
def _start_api_memory_inventory():
    from app.services.api_memory_inventory import start_observer
    start_observer()


@app.on_event("shutdown")
def _stop_api_memory_inventory():
    from app.services.api_memory_inventory import stop_observer
    stop_observer()


def _sqlite_path_from_database_url(database_url: str) -> str | None:
    """
    Supports:
      sqlite:////absolute/path.db
      sqlite:///relative-or-absolute/path.db
      sqlite:relative.db
    Returns an absolute-ish path string to the sqlite file, or None if not sqlite.
    """
    if not database_url or not database_url.startswith("sqlite:"):
        return None

    rest = database_url[len("sqlite:"):]

    # sqlite:////data/db.sqlite  -> /data/db.sqlite
    if rest.startswith("////"):
        return rest[3:]  # keep one leading slash

    # sqlite:///app/db.sqlite -> /app/db.sqlite (absolute)
    if rest.startswith("///"):
        return rest[2:]  # keep one leading slash

    # sqlite://relative.db -> relative.db
    if rest.startswith("//"):
        return rest[2:]

    # sqlite:relative.db -> relative.db
    return rest


def _utc_iso_from_mtime(path: str) -> str | None:
    try:
        mtime = os.path.getmtime(path)
    except Exception:
        return None
    dt = datetime.fromtimestamp(mtime, tz=timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready(db: Session = Depends(get_db)):
    """Report whether this API instance can serve database-backed requests."""
    try:
        db.execute(text("SELECT 1"))
    except SQLAlchemyError:
        logger.warning("readiness_check_failed database_unavailable", exc_info=True)
        raise HTTPException(status_code=503, detail="Database unavailable")
    return {"status": "ok", "database": "ok"}


@app.post("/admin/seed-demo")
def seed_demo(request: Request, db: Session = Depends(get_db)):
    if _is_production_runtime():
        raise HTTPException(status_code=404, detail="Not found")
    require_admin_user(db, request)
    existing = db.execute(select(Member).where(Member.bioguide_id == "DEMO0001")).scalar_one_or_none()
    if existing:
        return {"status": "ok", "message": "Demo data already seeded."}

    m = Member(
        bioguide_id="DEMO0001",
        first_name="Demo",
        last_name="Member",
        chamber="house",
        party="I",
        state="CA",
    )
    s = Security(
        symbol="NVDA",
        name="NVIDIA Corporation",
        asset_class="stock",
        sector="Technology",
    )
    db.add_all([m, s])
    db.flush()

    f = Filing(
        member_id=m.id,
        source="house",
        filing_date=date(2026, 1, 9),
        document_url="https://example.com",
        document_hash="demo-1",
    )
    db.add(f)
    db.flush()

    tx = Transaction(
        filing_id=f.id,
        member_id=m.id,
        security_id=s.id,
        owner_type="self",
        transaction_type="buy",
        trade_date=date(2025, 12, 1),
        report_date=date(2026, 1, 9),
        amount_range_min=15000,
        amount_range_max=50000,
        description="Purchase - Demo",
    )
    db.add(tx)
    db.commit()

    return {"status": "ok", "message": "Seeded demo member + NVDA trade."}


@app.get("/api/feed")
def feed(
    db: Session = Depends(get_db),
    limit: int = Query(50, ge=1, le=200),
    cursor: str | None = None,
    tape: str = Query("congress"),
    symbol: str | None = None,
    member: str | None = None,
    chamber: str | None = None,
    transaction_type: str | None = None,
    min_amount: float | None = None,
    whale: int | None = Query(default=None),
    recent_days: int | None = None,
):
    tape_value = (tape or "congress").strip().lower()
    if tape_value not in {"congress", "insider", "all"}:
        raise HTTPException(status_code=400, detail="tape must be one of: congress, insider, all")

    if tape_value == "congress":
        price_memo: dict[tuple[str, str], float | None] = {}

        q = (
            select(Transaction, Member, Security)
            .join(Member, Transaction.member_id == Member.id)
            .outerjoin(Security, Transaction.security_id == Security.id)
        )

        if whale:
            min_amount = max(min_amount or 0, 250000)

        if recent_days is not None:
            if recent_days < 1:
                raise HTTPException(status_code=400, detail="recent_days must be >= 1")
            cutoff = date.today() - timedelta(days=recent_days)
            q = q.where(Transaction.report_date >= cutoff)

        if symbol:
            normalized_symbol = normalize_symbol(symbol)
            if normalized_symbol:
                q = q.where(Security.symbol == normalized_symbol)
            else:
                q = q.where(literal(False))
        if chamber:
            q = q.where(Member.chamber == chamber.strip().lower())
        if transaction_type:
            q = q.where(Transaction.transaction_type == transaction_type.strip().lower())
        if min_amount is not None:
            q = q.where(
                or_(
                    Transaction.amount_range_max >= min_amount,
                    and_(Transaction.amount_range_max.is_(None), Transaction.amount_range_min >= min_amount),
                )
            )
        if member:
            term = f"%{member.strip().lower()}%"
            q = q.where(
                or_(
                    Member.first_name.ilike(term),
                    Member.last_name.ilike(term),
                    (Member.first_name + " " + Member.last_name).ilike(term),
                )
            )

        if cursor:
            try:
                cursor_date_str, cursor_id_str = cursor.split("|", 1)
                cursor_id = int(cursor_id_str)
                cursor_date = date.fromisoformat(cursor_date_str)
            except Exception:
                raise HTTPException(status_code=400, detail="Invalid cursor format. Expected YYYY-MM-DD|id")
            q = q.where(
                or_(
                    Transaction.report_date < cursor_date,
                    and_(Transaction.report_date == cursor_date, Transaction.id < cursor_id),
                )
            )

        q = q.order_by(Transaction.report_date.desc(), Transaction.id.desc()).limit(limit + 1)
        rows = db.execute(q).all()

        parsed_rows: list[tuple[Transaction, Member, Security | None, str | None, str | None, float | None]] = []
        quote_symbols: set[str] = set()
        for tx, m, s in rows[:limit]:
            estimated_price: float | None = None
            symbol_value = (s.symbol or "").strip().upper() if s is not None else None
            if not symbol_value:
                symbol_value = None
            trade_date_value = tx.trade_date.isoformat() if tx.trade_date else None
            if symbol_value and trade_date_value:
                memo_key = (symbol_value, trade_date_value)
                if memo_key not in price_memo:
                    price_memo[memo_key] = get_eod_close(db, symbol_value, trade_date_value)
                estimated_price = price_memo[memo_key]
            if symbol_value and estimated_price is not None and estimated_price > 0:
                quote_symbols.add(symbol_value)

            parsed_rows.append((tx, m, s, symbol_value, trade_date_value, estimated_price))

        current_price_memo = (
            get_current_prices_db(
                db,
                _cap_symbols(quote_symbols),
                lane="feed_quote",
                allow_live_user_fetch=True,
            )
            if quote_symbols
            else {}
        )

        items = []
        for tx, m, s, symbol_value, trade_date_value, estimated_price in parsed_rows:
            current_price = current_price_memo.get(symbol_value) if symbol_value else None
            pnl_pct = None
            if current_price is not None and estimated_price is not None and estimated_price > 0:
                pnl_pct = signed_return_pct(current_price, estimated_price, tx.transaction_type)

            security_payload = {
                "symbol": symbol_value,
                "name": s.name if s is not None else "Unknown",
                "asset_class": s.asset_class if s is not None else "Unknown",
                "sector": s.sector if s is not None else None,
            }
            items.append(
                {
                    "id": tx.id,
                    "event_type": "congress_trade",
                    "member": {
                        "bioguide_id": m.bioguide_id,
                        "name": f"{m.first_name or ''} {m.last_name or ''}".strip(),
                        "chamber": m.chamber,
                        "party": m.party,
                        "state": m.state,
                    },
                    "security": security_payload,
                    "transaction_type": tx.transaction_type,
                    "owner_type": tx.owner_type,
                    "trade_date": trade_date_value,
                    "report_date": tx.report_date.isoformat() if tx.report_date else None,
                    "amount_range_min": tx.amount_range_min,
                    "amount_range_max": tx.amount_range_max,
                    "is_whale": bool(tx.amount_range_max is not None and tx.amount_range_max >= 250000),
                    "estimated_price": estimated_price,
                    "current_price": current_price,
                    "pnl_pct": pnl_pct,
                }
            )

        next_cursor = None
        if len(rows) > limit:
            tx_last = rows[limit - 1][0]
            if tx_last.report_date:
                next_cursor = f"{tx_last.report_date.isoformat()}|{tx_last.id}"

        return {"items": items, "next_cursor": next_cursor}

    event_types = ["insider_trade"] if tape_value == "insider" else [*CONGRESS_DISCLOSURE_EVENT_TYPES, "insider_trade"]
    sort_ts = func.coalesce(Event.event_date, Event.ts)
    # Bound the indexed effective date before ordering and pagination. A
    # future date in a legacy filing must not displace current disclosures.
    as_of = datetime.now(timezone.utc)
    q = select(Event).where(Event.event_type.in_(event_types), sort_ts <= as_of)

    if symbol:
        normalized_symbol = normalize_symbol(symbol)
        if normalized_symbol:
            q = q.where(func.upper(Event.symbol) == normalized_symbol)
        else:
            q = q.where(literal(False))
    if transaction_type:
        q = q.where(func.lower(Event.transaction_type) == transaction_type.strip().lower())
    if recent_days is not None:
        if recent_days < 1:
            raise HTTPException(status_code=400, detail="recent_days must be >= 1")
        cutoff_dt = as_of - timedelta(days=recent_days)
        q = q.where(sort_ts >= cutoff_dt)

    if cursor:
        try:
            cursor_ts_str, cursor_id_str = cursor.split("|", 1)
            cursor_id = int(cursor_id_str)
            cursor_ts = datetime.fromisoformat(cursor_ts_str.replace("Z", "+00:00"))
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid cursor format. Expected ISO8601|id")
        q = q.where(or_(sort_ts < cursor_ts, and_(sort_ts == cursor_ts, Event.id < cursor_id)))

    q = q.order_by(sort_ts.desc(), Event.id.desc()).limit(limit + 1)
    rows = db.execute(q).scalars().all()
    event_ids = [event.id for event in rows[:limit]]
    try:
        feed_outcomes = (
            db.execute(select(TradeOutcome).where(TradeOutcome.event_id.in_(event_ids))).scalars().all()
            if event_ids
            else []
        )
    except OperationalError:
        logger.warning("trade_outcomes table unavailable while serializing /api/feed", exc_info=True)
        feed_outcomes = []
    feed_outcome_by_event_id = {row.event_id: row for row in feed_outcomes}

    price_memo: dict[tuple[str, str], float | None] = {}
    parsed_events: list[tuple[Event, dict, str, float | None, float | None]] = []
    quote_symbols: set[str] = set()

    for event in rows[:limit]:
        try:
            payload = json.loads(event.payload_json)
            if not isinstance(payload, dict):
                payload = {}
        except Exception:
            payload = {}

        outcome = feed_outcome_by_event_id.get(event.id)
        if event.event_type == "congress_trade" and outcome is not None:
            symbol_value = (outcome.symbol or event.symbol or payload.get("symbol") or "").strip().upper()
            entry_price = outcome.entry_price
            estimated_price = outcome.entry_price
        else:
            symbol_value, entry_price, estimated_price = _feed_entry_price_for_event(db, event, payload, price_memo)
        if symbol_value and entry_price is not None and entry_price > 0:
            quote_symbols.add(symbol_value)

        parsed_events.append((event, payload, symbol_value, entry_price, estimated_price))

    current_price_memo = (
        get_current_prices_db(
            db,
            _cap_symbols(quote_symbols),
            lane="feed_quote",
            allow_live_user_fetch=True,
        )
        if quote_symbols
        else {}
    )

    insider_symbols = sorted(
        {
            symbol
            for event, _, symbol, _, _ in parsed_events
            if event.event_type == "insider_trade" and symbol
        }
    )
    try:
        ticker_meta = _ticker_meta_with_security_names(db, insider_symbols) if insider_symbols else {}
    except Exception:
        logger.exception("ticker_meta resolver failed in /api/feed")
        ticker_meta = {}

    insider_ciks = sorted(
        {
            cik
            for event, payload, _, _, _ in parsed_events
            for cik in [_event_payload_cik(payload)]
            if event.event_type == "insider_trade" and cik
        }
    )
    try:
        cik_names = get_cik_meta(db, insider_ciks, allow_refresh=False) if insider_ciks else {}
    except Exception:
        logger.exception("cik_meta resolver failed in /api/feed")
        cik_names = {}

    items = []
    for event, payload, symbol_value, entry_price, estimated_price in parsed_events:
        if event.event_type == "insider_trade":
            payload = _enrich_event_payload_company_name(event, payload, ticker_meta, cik_names)
            current_price = current_price_memo.get(symbol_value) if symbol_value else None
            pnl_pct = None
            if current_price is not None and entry_price is not None and entry_price > 0:
                pnl_pct = signed_return_pct(current_price, entry_price, event.transaction_type or event.trade_type)

            canonical_trade = _insider_trade_row(
                event,
                payload,
                outcome=None,
                fallback_pnl_pct=pnl_pct,
                prefer_fallback_pnl=True,
            )
            trade_value = canonical_trade.get("trade_value")
            whale_value = trade_value if trade_value is not None else event.amount_max
            company_name = (
                canonical_trade.get("company_name")
                or canonical_trade.get("security_name")
                or payload.get("company_name")
                or payload.get("security_name")
                or event.symbol
                or "Unknown"
            )
            security_class = canonical_trade.get("security_name") or payload.get("security_name") or "stock"

            items.append(
                {
                    "id": event.id,
                    "event_type": event.event_type,
                    "member": {
                        "bioguide_id": event.member_bioguide_id,
                        "name": canonical_trade.get("insider_name") or event.member_name,
                        "chamber": event.chamber,
                        "party": event.party,
                        "state": None,
                    },
                    "security": {
                        "symbol": canonical_trade.get("symbol") or event.symbol,
                        "name": company_name,
                        "asset_class": security_class,
                        "sector": payload.get("sector"),
                    },
                    "insider": {
                        "name": canonical_trade.get("insider_name") or event.member_name,
                        "ownership": payload.get("owner_type") or payload.get("ownership"),
                        "filing_date": canonical_trade.get("filing_date"),
                        "transaction_date": canonical_trade.get("transaction_date"),
                        "price": canonical_trade.get("price"),
                        "display_price": canonical_trade.get("display_price"),
                        "reported_price": canonical_trade.get("reported_price"),
                        "reported_price_currency": canonical_trade.get("reported_price_currency"),
                        "role": canonical_trade.get("role"),
                        "reporting_cik": canonical_trade.get("reporting_cik"),
                    },
                    "security_name": canonical_trade.get("security_name"),
                    "company_name": canonical_trade.get("company_name"),
                    "transaction_type": canonical_trade.get("trade_type") or event.transaction_type or event.trade_type,
                    "owner_type": payload.get("owner_type") or "insider",
                    "trade_date": canonical_trade.get("transaction_date"),
                    "report_date": canonical_trade.get("filing_date") or payload.get("report_date"),
                    "amount_range_min": trade_value if trade_value is not None else event.amount_min,
                    "amount_range_max": trade_value if trade_value is not None else event.amount_max,
                    "is_whale": bool(whale_value is not None and whale_value >= 250000),
                    "source": event.source,
                    "estimated_price": canonical_trade.get("price"),
                    "current_price": current_price,
                    "display_price": canonical_trade.get("display_price"),
                    "reported_price": canonical_trade.get("reported_price"),
                    "reported_price_currency": canonical_trade.get("reported_price_currency"),
                    "pnl_pct": canonical_trade.get("pnl_pct"),
                    "pnl_source": canonical_trade.get("pnl_source"),
                    "smart_score": canonical_trade.get("smart_score"),
                    "smart_band": canonical_trade.get("smart_band"),
                    "payload": {
                        **payload,
                        "company_name": canonical_trade.get("company_name"),
                        "companyName": canonical_trade.get("companyName"),
                        "security_name": canonical_trade.get("security_name"),
                        "securityName": canonical_trade.get("securityName"),
                        "trade_value": canonical_trade.get("trade_value"),
                        "tradeValue": canonical_trade.get("tradeValue"),
                        "display_price": canonical_trade.get("display_price"),
                        "displayPrice": canonical_trade.get("displayPrice"),
                        "display_price_currency": canonical_trade.get("display_price_currency"),
                        "displayPriceCurrency": canonical_trade.get("displayPriceCurrency"),
                        "display_share_basis": canonical_trade.get("display_share_basis"),
                        "displayShareBasis": canonical_trade.get("displayShareBasis"),
                        "reported_price": canonical_trade.get("reported_price"),
                        "reportedPrice": canonical_trade.get("reportedPrice"),
                        "reported_price_currency": canonical_trade.get("reported_price_currency"),
                        "reportedPriceCurrency": canonical_trade.get("reportedPriceCurrency"),
                        "reported_share_basis": canonical_trade.get("reported_share_basis"),
                        "reportedShareBasis": canonical_trade.get("reportedShareBasis"),
                        "price_normalization": canonical_trade.get("price_normalization"),
                        "priceNormalization": canonical_trade.get("priceNormalization"),
                        "shares": canonical_trade.get("shares"),
                        "insider_name": canonical_trade.get("insider_name"),
                        "reporting_cik": canonical_trade.get("reporting_cik"),
                        "role": canonical_trade.get("role"),
                        "smart_score": canonical_trade.get("smart_score"),
                        "smartScore": canonical_trade.get("smartScore"),
                        "smart_band": canonical_trade.get("smart_band"),
                        "smartBand": canonical_trade.get("smartBand"),
                    },
                }
            )
            continue

        current_price = current_price_memo.get(symbol_value) if symbol_value else None
        pnl_pct = None
        outcome = feed_outcome_by_event_id.get(event.id)
        pnl_source = None
        outcome_status = None
        outcome_skip_reason = None
        if event.event_type == "congress_trade" and outcome is not None:
            display_metrics = trade_outcome_display_metrics(outcome)
            current_price = display_metrics.current_or_horizon_price if display_metrics.current_or_horizon_price is not None else current_price
            pnl_pct = display_metrics.return_pct
            pnl_source = "eod" if pnl_pct is not None and outcome.entry_price is not None else display_metrics.pnl_source
            outcome_status = _safe_outcome_status(outcome.scoring_status)
            if pnl_pct is None:
                outcome_skip_reason = outcome_status
        if pnl_pct is None and current_price is not None and entry_price is not None and entry_price > 0:
            pnl_pct = signed_return_pct(current_price, entry_price, event.transaction_type or event.trade_type)
        amount_min = event.amount_min
        amount_max = event.amount_max
        if event.event_type == "insider_trade" and entry_price is not None:
            shares = _parse_numeric(payload.get("shares"))
            if shares is not None and shares > 0:
                normalized_value = int(round(entry_price * shares))
                amount_min = normalized_value
                amount_max = normalized_value

        items.append(
            {
                "id": event.id,
                "event_type": event.event_type,
                "member": {
                    "bioguide_id": event.member_bioguide_id,
                    "name": event.member_name,
                    "chamber": event.chamber,
                    "party": event.party,
                    "state": None,
                },
                "security": {
                    "symbol": event.symbol,
                    "name": payload.get("security_name") or payload.get("insider_name") or event.symbol or "Unknown",
                    "asset_class": payload.get("asset_class") or "stock",
                    "sector": payload.get("sector"),
                },
                "transaction_type": event.transaction_type or event.trade_type,
                "owner_type": payload.get("owner_type") or "insider",
                "trade_date": payload.get("transaction_date") or payload.get("trade_date"),
                "report_date": payload.get("filing_date") or payload.get("report_date"),
                "amount_range_min": amount_min,
                "amount_range_max": amount_max,
                "is_whale": bool(amount_max is not None and amount_max >= 250000),
                "source": event.source,
                "estimated_price": estimated_price,
                "price": estimated_price,
                "trade_price": estimated_price,
                "current_price": current_price,
                "pnl_pct": pnl_pct,
                "return_pct": pnl_pct,
                "pnl_source": pnl_source,
                "outcome_status": outcome_status,
                "outcome_skip_reason": outcome_skip_reason,
            }
        )

    next_cursor = None
    if len(rows) > limit:
        last = rows[limit - 1]
        cursor_ts = last.event_date or last.ts
        next_cursor = f"{cursor_ts.isoformat()}|{last.id}"

    return {"items": items, "next_cursor": next_cursor}


@app.get("/api/feed/macro-positioning")
def macro_positioning_feed(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
    view: str = Query("significant"),
    market: str | None = Query(None),
    positioning: str | None = Query(None),
    event: str | None = Query(None),
    sort: str | None = Query(None),
    db: Session = Depends(get_db),
):
    entitlements = current_entitlements(request, db)
    if "macro_positioning" not in entitlements.features:
        return locked_macro_positioning_feed_payload()
    return get_macro_positioning_feed(
        db,
        page=page,
        page_size=page_size,
        view=view,
        market=market,
        positioning=positioning,
        event=event,
        sort=sort,
    )



@app.get("/api/meta")
def meta():
    # IMPORTANT: use the same resolved DATABASE_URL the app uses (not env-only),
    # so meta works even when DATABASE_URL isn't explicitly set.
    db_file = _sqlite_path_from_database_url(DATABASE_URL)

    last_updated_utc = None
    if db_file:
        if not db_file.startswith("/"):
            db_file = os.path.abspath(db_file)
        last_updated_utc = _utc_iso_from_mtime(db_file)

    # Fallback if not sqlite OR file missing:
    if last_updated_utc is None:
        db = SessionLocal()
        try:
            latest = db.execute(select(func.max(Filing.filing_date))).scalar_one_or_none()
            if latest:
                dt = datetime(latest.year, latest.month, latest.day, tzinfo=timezone.utc)
                last_updated_utc = dt.isoformat().replace("+00:00", "Z")
        finally:
            db.close()

    return {"last_updated_utc": last_updated_utc}

def _run_module(module: str, *, args: list[str] | None = None, timeout_seconds: float | None = None) -> dict:
    """
    Runs: current Python executable -m <module>
    Returns stdout/stderr and exit code.
    """
    cwd = Path(__file__).resolve().parents[1]
    cmd = [sys.executable, "-m", module, *(args or [])]
    try:
        p = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            cwd=str(cwd),
            timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        logger.warning(
            "startup_subprocess_timeout module=%s timeout_seconds=%s",
            module,
            timeout_seconds,
        )
        return {
            "module": module,
            "returncode": -1,
            "stdout": (exc.stdout or "")[-4000:] if isinstance(exc.stdout, str) else "",
            "stderr": (exc.stderr or "")[-4000:] if isinstance(exc.stderr, str) else "",
            "timed_out": True,
            "timeout_seconds": timeout_seconds,
        }
    return {
        "module": module,
        "returncode": p.returncode,
        "stdout": p.stdout[-4000:],  # keep it small
        "stderr": p.stderr[-4000:],
    }


@app.post("/admin/ensure_data")
def ensure_data(request: Request, db: Session = Depends(get_db)):
    """
    If transactions == 0, run ingest_house + ingest_senate + enrich_members + write_last_updated.
    Safe to call repeatedly.
    """
    require_admin_user(db, request)

    tx_count = db.execute(select(func.count()).select_from(Transaction)).scalar_one()
    if tx_count and tx_count > 0:
        return {"status": "ok", "did_ingest": False, "transactions": tx_count}

    # DB empty -> run ingest chain
    results = []
    for mod in ["app.ingest_house", "app.ingest_senate", "app.enrich_members", "app.write_last_updated"]:
        r = _run_module(mod)
        results.append(r)
        if r["returncode"] != 0:
            raise HTTPException(status_code=500, detail={"status": "failed", "step": mod, "results": results})

    # Re-check count
    tx_count2 = db.execute(select(func.count()).select_from(Transaction)).scalar_one()
    return {"status": "ok", "did_ingest": True, "transactions": tx_count2, "results": results}


@app.get("/admin/congress-ingest/freshness")
def congress_ingest_freshness(request: Request, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    row = db.get(AppSetting, CONGRESS_RECENT_STATUS_KEY)
    status = None
    if row and row.value:
        try:
            status = json.loads(row.value)
        except json.JSONDecodeError:
            status = {"raw": row.value}

    latest_by_source = {
        source: latest.isoformat() if latest else None
        for source, latest in db.execute(
            select(Filing.source, func.max(Filing.filing_date))
            .where(Filing.source.in_(("house_fmp", "senate_fmp")))
            .group_by(Filing.source)
        )
    }
    latest_by_chamber = {
        chamber: latest.isoformat() if latest else None
        for chamber, latest in db.execute(
            select(Member.chamber, func.max(Transaction.report_date))
            .join(Member, Member.id == Transaction.member_id)
            .group_by(Member.chamber)
        )
    }
    latest_event_ts = db.execute(
        select(func.max(Event.ts)).where(Event.event_type == "congress_trade")
    ).scalar_one_or_none()
    return {
        "last_recent_ingest": status,
        "latest_house_report_date": latest_by_chamber.get("house") or latest_by_source.get("house_fmp"),
        "latest_senate_report_date": latest_by_chamber.get("senate") or latest_by_source.get("senate_fmp"),
        "latest_congress_event_ts": latest_event_ts.isoformat() if latest_event_ts else None,
    }


@app.get("/api/profiles/summary")
def profiles_summary(
    request: Request,
    activity_type: str = Query("all", pattern="^(all|congress|insiders|institutions|departments)$"),
    activity_limit: int = Query(25, ge=1, le=100),
    activity_per_type: int | None = Query(None, ge=1, le=10),
    include_activity: bool = Query(False),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="profiles_summary")
    if prefetch_response is not None:
        return prefetch_response
    entitlements = current_entitlements(request, db)
    include_institutions = entitlements.has_feature("institutional_feed")
    # Activity options only change the activity list. A summary-only request
    # can use the exact prewarmed landing page for this entitlement and strip
    # the list on a new object instead of rebuilding all four directories.
    started = perf_counter()
    summary_only = not include_activity
    if summary_only:
        activity_type, activity_limit, activity_per_type = "all", 25, 5
    cache_activity_limit = 100 if activity_per_type is None else activity_limit
    payload = _cached_profile_overview_response(
        db,
        ("profiles_summary", activity_type, cache_activity_limit, include_institutions, True, activity_per_type),
        lambda: build_profiles_summary(
            db,
            activity_type=activity_type,
            activity_limit=cache_activity_limit,
            activity_per_type=activity_per_type,
            include_institutions=include_institutions,
            include_activity=True,
        ),
    )
    # A cached summary can outlive a report switch. Resolve the card after
    # both cache tiers, without writing private dashboard data into either.
    summary_ready = perf_counter()
    if summary_only and isinstance(payload, dict):
        payload = {**payload, "activity": []}
    if include_institutions and isinstance(payload, dict):
        payload = with_institutional_card(db, payload)
    finished = perf_counter()
    if finished - started >= 1:
        logger.info(
            "profiles_summary_timing summary_ms=%.1f report_ms=%.1f",
            (summary_ready - started) * 1000, (finished - summary_ready) * 1000,
        )
    if include_activity and activity_per_type is None and activity_limit < cache_activity_limit and isinstance(payload, dict):
        payload = copy.deepcopy(payload)
        payload["activity"] = list(payload.get("activity") or [])[:activity_limit]
    return payload


@app.get("/api/profiles/congress/overview")
def profiles_congress_overview(
    request: Request,
    chamber: str = Query("all", pattern="^(all|house|senate)$"),
    period_days: int = Query(365, ge=30, le=1095),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="profiles_congress_overview")
    if prefetch_response is not None:
        return prefetch_response
    return _cached_profile_overview_response(
        db,
        ("profiles_congress_overview", chamber, period_days, CONGRESS_OVERVIEW_CACHE_VERSION),
        lambda: build_congress_overview(db, chamber=chamber, period_days=period_days),
    )


@app.get("/api/profiles/insiders/overview")
def profiles_insiders_overview(
    request: Request,
    sector: str | None = Query(None),
    period_days: int = Query(365, ge=30, le=1095),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="profiles_insiders_overview")
    if prefetch_response is not None:
        return prefetch_response
    sector_key = (sector or "").strip().lower()
    return _cached_profile_overview_response(
        db,
        ("profiles_insiders_overview", sector_key, period_days),
        lambda: build_insiders_overview(db, sector=sector, period_days=period_days),
    )


@app.get("/api/profiles/institutions/overview")
def profiles_institutions_overview(
    request: Request,
    year: int | None = Query(None, ge=1999, le=2100),
    quarter: int | None = Query(None, ge=1, le=4),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="profiles_institutions_overview")
    if prefetch_response is not None:
        return prefetch_response
    entitlements = current_entitlements(request, db)
    include_details = entitlements.has_feature("institutional_feed")
    # A pinned report has its own freshness checks. Keep the legacy cache
    # separate for immediate rollback and for historical and locked requests.
    from app.services.institutional_dashboard import published
    dashboard = published(db, year, quarter, include_details)
    if dashboard is not None:
        return dashboard
    return _cached_profile_overview_response(
        db,
        ("profiles_institutions_overview", year, quarter, include_details),
        lambda: build_institutions_overview(
            db,
            year=year,
            quarter=quarter,
            include_details=include_details,
        ),
    )


@app.get("/api/profiles/departments/overview")
def profiles_departments_overview(
    request: Request,
    fiscal_year: int | None = Query(None, ge=2000, le=2100),
    period_days: int = Query(365, ge=30, le=1095),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="profiles_departments_overview")
    if prefetch_response is not None:
        return prefetch_response
    return _cached_profile_overview_response(
        db,
        ("profiles_departments_overview", fiscal_year, period_days, DEPARTMENTS_OVERVIEW_CACHE_VERSION),
        lambda: build_departments_overview(db, fiscal_year=fiscal_year, period_days=period_days),
    )


@app.get("/api/members/by-slug/{slug}")
def member_profile_by_slug(
    slug: str,
    request: Request,
    include_trades: bool = Query(default=True),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="member_profile_by_slug")
    if prefetch_response is not None:
        return prefetch_response
    if _is_logged_out_bot_or_crawler_request(request):
        logger.info("api_bot_lightweight_response endpoint=member_profile_by_slug member_id=%s", slug)
        return {"status": "skipped", "member": {"bioguide_id": slug, "name": None}, "top_tickers": [], "trades": []}
    slug_value = (slug or "").strip()
    if not slug_value:
        raise HTTPException(status_code=404, detail="Member not found")

    direct = db.execute(select(Member).where(Member.bioguide_id == slug_value)).scalar_one_or_none()
    if direct:
        if include_trades:
            return _build_member_profile(db, direct)
        return {
            "member": _member_payload(direct),
            "top_tickers": _member_top_tickers(db, direct),
            "trades": [],
        }

    normalized = _slug_to_name(slug_value)
    if not normalized:
        raise HTTPException(status_code=404, detail="Member not found")

    members = db.execute(select(Member)).scalars().all()
    matched = [member for member in members if _normalize_name(_member_full_name(member)) == normalized]

    if not matched:
        raise HTTPException(status_code=404, detail="Member not found")

    member = matched[0]
    if include_trades:
        return _build_member_profile(db, member)
    return {
        "member": _member_payload(member),
        "top_tickers": _member_top_tickers(db, member),
        "trades": [],
    }


@app.get("/api/members/{bioguide_id}")
def member_profile(bioguide_id: str, request: Request, db: Session = Depends(get_db)):
    prefetch_response = _api_prefetch_response(request, endpoint="member_profile")
    if prefetch_response is not None:
        return prefetch_response
    if _is_logged_out_bot_or_crawler_request(request):
        logger.info("api_bot_lightweight_response endpoint=member_profile member_id=%s", bioguide_id)
        return {"status": "skipped", "member": {"bioguide_id": bioguide_id, "name": None}, "top_tickers": [], "trades": []}
    member = _resolve_member_legacy_compat(db, bioguide_id)

    if not member:
        raise HTTPException(status_code=404, detail="Member not found")

    return _build_member_profile(db, member)

@app.get("/api/members/{member_id}/performance")
def member_performance(member_id: str, request: Request, lookback_days: int = 365, benchmark: str = "SPY", db: Session = Depends(get_db)):
    """Member performance metrics from persisted trade outcomes."""
    started = perf_counter()
    prefetch_response = _api_prefetch_response(request, endpoint="member_performance")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=member_performance member_id=%s", member_id)
        return {
            "member_id": member_id,
            "lookback_days": lookback_days,
            "trade_count_total": 0,
            "trade_count_scored": 0,
            "avg_return": None,
            "median_return": None,
            "win_rate": None,
            "avg_alpha": None,
            "median_alpha": None,
            "benchmark_symbol": (benchmark or "SPY").strip() or "SPY",
            "persisted_only": True,
            "pnl_status": "skipped",
        }
    resolved_member, analytics_member_ids = _resolve_member_analytics_aliases(db, member_id)
    analytics_member_id = resolved_member.bioguide_id if resolved_member else member_id
    benchmark_symbol = (benchmark or "SPY").strip() or "SPY"
    rows = get_member_trade_outcomes(
        db=db,
        member_id=analytics_member_id,
        member_ids=analytics_member_ids,
        lookback_days=lookback_days,
        benchmark_symbol=benchmark_symbol,
    )
    total_count = count_member_trade_outcomes(
        db=db,
        member_id=analytics_member_id,
        member_ids=analytics_member_ids,
        lookback_days=lookback_days,
        benchmark_symbol=benchmark_symbol,
    )

    display_rows = [trade_outcome_display_row(row) for row in rows]
    return_values = [row.return_pct for row in display_rows if row.return_pct is not None]
    alpha_values = [row.alpha_pct for row in display_rows if row.alpha_pct is not None]
    trade_count_scored = len(rows)

    payload = {
        "member_id": analytics_member_id,
        "lookback_days": lookback_days,
        "trade_count_total": total_count,
        "trade_count_scored": trade_count_scored,
        "avg_return": mean(return_values) if return_values else None,
        "median_return": median(return_values) if return_values else None,
        "win_rate": (sum(1 for value in return_values if value > 0) / trade_count_scored) if trade_count_scored else None,
        "avg_alpha": mean(alpha_values) if alpha_values else None,
        "median_alpha": median(alpha_values) if alpha_values else None,
        "benchmark_symbol": benchmark_symbol,
        "persisted_only": True,
        "pnl_status": "ok" if trade_count_scored > 0 or total_count == 0 else "unavailable",
    }
    logger.info(
        "member_analytics_panel panel=performance member_id=%s lookback_days=%s rows=%s cache=none duration_ms=%.1f",
        analytics_member_id,
        lookback_days,
        trade_count_scored,
        (perf_counter() - started) * 1000,
    )
    return payload


@app.get("/api/members/{member_id}/portfolio-performance")
def member_portfolio_performance(
    member_id: str,
    request: Request,
    lookback_days: int = 1095,
    mode: str = "realistic_disclosure_lag",
    benchmark: str = "SPY",
    db: Session = Depends(get_db),
):
    """Read-only replicated portfolio performance from persisted portfolio runs."""
    started = perf_counter()
    prefetch_response = _api_prefetch_response(request, endpoint="member_portfolio_performance")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=member_portfolio_performance member_id=%s", member_id)
        return {"status": "skipped", "entity_type": "congress_member", "entity_id": member_id, "items": []}
    resolved_member, _ = _resolve_member_analytics_aliases(db, member_id)
    analytics_member_id = resolved_member.bioguide_id if resolved_member else member_id
    normalized_mode = (mode or "realistic_disclosure_lag").strip()
    if normalized_mode not in {"realistic_disclosure_lag", "theoretical_transaction_date"}:
        raise HTTPException(status_code=400, detail="Unsupported portfolio mode.")
    benchmark_symbol = normalize_symbol(benchmark) or "SPY"
    payload = latest_replicated_portfolio_payload(
        db,
        entity_type="congress_member",
        entity_id=analytics_member_id,
        lookback_days=lookback_days,
        mode=normalized_mode,
        benchmark=benchmark_symbol,
    )
    public_safety_flags = _portfolio_payload_public_safety_flags(payload)
    status = payload.get("status") if isinstance(payload, dict) else None
    positions_count = None
    if isinstance(payload, dict):
        summary = payload.get("summary")
        if isinstance(summary, dict):
            positions_count = summary.get("positions_count")
    logger.info(
        "member_analytics_panel panel=portfolio-performance member_id=%s lookback_days=%s rows=%s status=%s cache=persisted duration_ms=%.1f",
        analytics_member_id,
        lookback_days,
        positions_count,
        status,
        (perf_counter() - started) * 1000,
    )
    if public_safety_flags:
        return _unavailable_portfolio_payload(payload, public_safety_flags)
    return payload


def _disclosure_holding_value_bounds(holdings: list[HouseAnnualDisclosureHolding]) -> tuple[float | None, float | None]:
    lower_total = 0.0
    upper_total = 0.0
    has_lower = False
    has_open_upper_bound = False
    for holding in holdings:
        if holding.value_min is not None:
            lower_total += float(holding.value_min)
            has_lower = True
        if holding.value_max is None:
            has_open_upper_bound = True
        else:
            upper_total += float(holding.value_max)
    return (lower_total if has_lower else None, None if has_open_upper_bound else upper_total)


def _estimated_disclosure_net_worth(holdings: list[HouseAnnualDisclosureHolding]) -> tuple[float | None, bool]:
    """Estimate reported asset value from the midpoint of each disclosed range.

    Open-ended "Over $X" rows use their disclosed floor rather than an invented
    upper bound, so the aggregate is explicitly identified as conservative.
    """
    estimated_total = 0.0
    has_estimate = False
    is_conservative = False
    for holding in holdings:
        if holding.value_min is None:
            continue
        minimum = float(holding.value_min)
        if holding.value_max is None:
            estimated_total += minimum
            is_conservative = True
        else:
            estimated_total += (minimum + float(holding.value_max)) / 2
        has_estimate = True
    return (estimated_total if has_estimate else None, is_conservative)


@app.get("/api/members/{member_id}/reported-holdings")
def member_reported_holdings(member_id: str, request: Request, db: Session = Depends(get_db)):
    """Return the latest stored annual disclosure snapshot, never simulated portfolio holdings."""
    prefetch_response = _api_prefetch_response(request, endpoint="member_reported_holdings")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        return {"status": "skipped", "member_id": member_id, "items": []}

    resolved_member, _ = _resolve_member_analytics_aliases(db, member_id)
    canonical_member_id = resolved_member.bioguide_id if resolved_member else member_id
    document = (
        db.execute(
            select(HouseAnnualDisclosureDocument)
            .where(HouseAnnualDisclosureDocument.member_bioguide_id == canonical_member_id)
            .order_by(
                HouseAnnualDisclosureDocument.filing_year.desc(),
                HouseAnnualDisclosureDocument.filing_date.desc(),
                HouseAnnualDisclosureDocument.document_id.desc(),
            )
            .limit(1)
        )
        .scalars()
        .first()
    )
    if document is None:
        return {
            "status": "unavailable",
            "member_id": canonical_member_id,
            "source": "annual_financial_disclosure",
            "reason": "No verified annual disclosure snapshot has been ingested for this member.",
            "report": None,
            "items": [],
        }

    holdings = (
        db.execute(
            select(HouseAnnualDisclosureHolding)
            .where(HouseAnnualDisclosureHolding.document_row_id == int(document.id))
            .order_by(HouseAnnualDisclosureHolding.asset_name.asc(), HouseAnnualDisclosureHolding.id.asc())
        )
        .scalars()
        .all()
    )
    value_lower_bound, value_upper_bound = _disclosure_holding_value_bounds(holdings)
    estimated_net_worth, estimated_net_worth_is_conservative = _estimated_disclosure_net_worth(holdings)
    symbols = sorted({str(holding.symbol).strip().upper() for holding in holdings if holding.symbol and str(holding.symbol).strip()})
    return {
        "status": "ok",
        "member_id": canonical_member_id,
        "source": document.source,
        "report": {
            "document_id": document.document_id,
            "filing_year": document.filing_year,
            "filing_type": document.filing_type,
            "filing_date": document.filing_date.isoformat() if document.filing_date else None,
            "report_url": document.report_url,
        },
        "positions_count": len(holdings),
        "visible_symbols": symbols,
        "value_lower_bound": value_lower_bound,
        "value_upper_bound": value_upper_bound,
        "estimated_net_worth": estimated_net_worth,
        "estimated_net_worth_is_conservative": estimated_net_worth_is_conservative,
        "estimated_net_worth_method": "midpoint_of_reported_asset_ranges",
        "items": [
            {
                "asset_name": holding.asset_name,
                "symbol": holding.symbol,
                "owner": holding.owner,
                "asset_type": holding.asset_type,
                "value_range": holding.value_range,
                "value_min": holding.value_min,
                "value_max": holding.value_max,
            }
            for holding in holdings
        ],
    }


@app.get("/api/members/{member_id}/trades")
def member_trades(member_id: str, request: Request, lookback_days: int = 365, limit: int = 100, db: Session = Depends(get_db)):
    started = perf_counter()
    prefetch_response = _api_prefetch_response(request, endpoint="member_trades")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=member_trades member_id=%s", member_id)
        return {"member_id": member_id, "lookback_days": lookback_days, "limit": min(max(limit, 1), 200), "items": [], "status": "skipped"}
    member = _resolve_member_legacy_compat(db, member_id)
    if not member:
        raise HTTPException(status_code=404, detail="Member not found")

    safe_limit = min(max(limit, 1), 200)
    items = _member_recent_trades(
        db=db,
        member_pk=member.id,
        lookback_days=lookback_days,
        limit=safe_limit,
    )
    logger.info(
        "member_analytics_panel panel=trades member_id=%s lookback_days=%s limit=%s rows=%s cache=none duration_ms=%.1f",
        member.bioguide_id,
        lookback_days,
        safe_limit,
        len(items),
        (perf_counter() - started) * 1000,
    )
    return {
        "member_id": member.bioguide_id,
        "lookback_days": lookback_days,
        "limit": safe_limit,
        "items": items,
    }


@app.get("/api/members/{member_id}/alpha-summary")
def member_alpha_summary(
    member_id: str,
    request: Request,
    lookback_days: int = Query(365, ge=30, le=1095),
    benchmark: str = "SPY",
    debug_dates: bool = False,
    db: Session = Depends(get_db),
):
    started = perf_counter()
    prefetch_response = _api_prefetch_response(request, endpoint="member_alpha_summary")
    if prefetch_response is not None:
        return prefetch_response
    benchmark_symbol = (benchmark or "SPY").strip() or "SPY"
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=member_alpha_summary member_id=%s", member_id)
        return {
            "member_id": member_id,
            "lookback_days": lookback_days,
            "benchmark_symbol": benchmark_symbol,
            "trades_analyzed": 0,
            "avg_return_pct": None,
            "avg_alpha_pct": None,
            "win_rate": None,
            "avg_holding_days": None,
            "best_trades": [],
            "worst_trades": [],
            "member_series": [],
            "benchmark_series": [],
            "status": "skipped",
        }
    resolved_member, analytics_member_ids = _resolve_member_analytics_aliases(db, member_id)
    analytics_member_id = resolved_member.bioguide_id if resolved_member else member_id
    cache_key = _member_analytics_cache_key("alpha-summary", analytics_member_id, lookback_days, benchmark_symbol)
    if cache_key:
        cache_key = f"{cache_key}:bind={id(db.get_bind())}"
    if not debug_dates:
        cached_response = _member_analytics_cache_get(cache_key)
        if cached_response is not None:
            logger.info(
                "member_analytics_panel panel=alpha-summary member_id=%s lookback_days=%s rows=%s cache=hit duration_ms=0.0",
                analytics_member_id,
                lookback_days,
                cached_response.get("trades_analyzed"),
            )
            return cached_response
    rows = get_member_trade_outcomes(
        db=db,
        member_id=analytics_member_id,
        member_ids=analytics_member_ids,
        lookback_days=lookback_days,
        benchmark_symbol=benchmark_symbol,
    )

    count = len(rows)
    display_rows = [trade_outcome_display_row(row) for row in rows]
    return_values = [row.return_pct for row in display_rows if row.return_pct is not None]
    alpha_values = [row.alpha_pct for row in display_rows if row.alpha_pct is not None]
    holding_day_values = [row.holding_days for row in display_rows if isinstance(row.holding_days, int)]

    def _trade_view(row: TradeOutcome) -> dict:
        display_metrics = trade_outcome_display_metrics(row)
        return {
            "event_id": row.event_id,
            "symbol": row.symbol,
            "trade_type": row.trade_type,
            "asof_date": row.trade_date.isoformat() if row.trade_date else None,
            "return_pct": display_metrics.return_pct,
            "alpha_pct": display_metrics.alpha_pct,
            "holding_days": display_metrics.holding_period_days,
        }

    best_trade_rows, worst_trade_rows = rank_extreme_trade_outcomes(rows)
    best_trades = [_trade_view(row) for row in best_trade_rows]
    worst_trades = [_trade_view(row) for row in worst_trade_rows]

    end_date = datetime.now(timezone.utc).date()
    start_date = end_date - timedelta(days=max(lookback_days, 1))
    benchmark_close_map = get_eod_close_series(
        db=db,
        symbol=benchmark_symbol,
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    benchmark_dates = sorted(benchmark_close_map.keys())
    timeline_dates = build_timeline_dates(start_date, end_date)


    if debug_dates:
        sample_front = [
            {"event_id": row.event_id, "trade_date": row.trade_date.isoformat() if row.trade_date else None}
            for row in rows[:5]
        ]
        sample_back = [
            {"event_id": row.event_id, "trade_date": row.trade_date.isoformat() if row.trade_date else None}
            for row in rows[-5:]
        ]
        benchmark_front = benchmark_dates[:5]
        benchmark_back = benchmark_dates[-5:]
        print(
            "[member_alpha_summary_debug]",
            {
                "member_id": member_id,
                "raw_trade_dates_first": sample_front,
                "raw_trade_dates_last": sample_back,
                "benchmark_dates_first": benchmark_front,
                "benchmark_dates_last": benchmark_back,
            },
        )

    curve = build_normalized_profile_curve(
        outcomes=display_rows,
        timeline_dates=timeline_dates,
        benchmark_close_map=benchmark_close_map,
        benchmark_dates=benchmark_dates,
        price_close_maps=load_profile_price_close_maps(
            db=db,
            outcomes=display_rows,
            start_date=start_date,
            end_date=end_date,
        ),
    )

    # Profile analytics summarize persisted scored trade outcomes one row at a time:
    # avg_return_pct is the arithmetic mean of signed per-trade returns from trade_date
    # to the latest/current scored price, and avg_alpha_pct is the arithmetic mean of
    # each trade's return minus S&P 500 return over that same scored trade window.
    # These are not CAGR or portfolio alpha; the backtest endpoint separately simulates
    # capital allocation, disclosure-timed entries, monthly rebalancing, and hold_days.
    payload = {
        "member_id": analytics_member_id,
        "lookback_days": lookback_days,
        "benchmark_symbol": benchmark_symbol,
        "metric_definitions": {
            "avg_return_pct": "Arithmetic mean of scored per-trade signed returns in the selected lookback.",
            "avg_alpha_pct": "Arithmetic mean of scored per-trade return minus S&P 500 return.",
            "profile_curve": "Equal-weight scored trade outcome curve, not a capital-constrained portfolio simulation.",
            "date_source": "trade_date",
            "hold_period": "Uses persisted outcome holding_days through the latest/current scored price; no fixed hold_days selector.",
            "backtest_difference": "Backtests use disclosure or filing timing, configurable hold_days, monthly rebalancing, and portfolio CAGR/alpha.",
        },
        "trades_analyzed": count,
        "avg_return_pct": mean(return_values) if return_values else None,
        "avg_alpha_pct": mean(alpha_values) if alpha_values else None,
        "win_rate": (sum(1 for value in return_values if value > 0) / count) if count else None,
        "avg_holding_days": mean(holding_day_values) if holding_day_values else None,
        "best_trades": best_trades,
        "worst_trades": worst_trades,
        "member_series": curve.member_series,
        "benchmark_series": curve.benchmark_series,
    }
    logger.info(
        "member_analytics_panel panel=alpha-summary member_id=%s lookback_days=%s rows=%s cache=miss duration_ms=%.1f",
        analytics_member_id,
        lookback_days,
        count,
        (perf_counter() - started) * 1000,
    )
    return payload if debug_dates else _member_analytics_cache_set(cache_key, payload)


@app.get("/api/leaderboards/congress-traders")
def congress_trader_leaderboard(
    request: Request,
    lookback_days: int = 365,
    chamber: str = "all",
    source_mode: str = "congress",
    performance_model: str = "trade_outcomes",
    mode: str = "realistic_disclosure_lag",
    sort: str = "avg_alpha",
    min_trades: int = 3,
    limit: int = 100,
    benchmark: str = "SPY",
    include_poor_quality: bool = False,
    db: Session = Depends(get_db),
):
    current_user(db, request, required=True)
    require_feature(
        current_entitlements(request, db),
        "leaderboards",
        message="Leaderboards are included with Premium.",
    )
    # Legacy API compatibility: the dashboard no longer calculates rankings on a
    # visitor request. Its once-daily prepared snapshot is the only source here.
    snapshot = read_leaderboard_snapshot(db, CONGRESS_LEADERBOARD_KEY)
    return {
        "lookback_days": 1095,
        "chamber": "all",
        "source_mode": "congress",
        "performance_model": "portfolio",
        "persisted_only": True,
        "mode": "realistic_disclosure_lag",
        "sort": snapshot.get("sort") or "alpha_pct",
        "limit": len(snapshot.get("items") or []),
        "benchmark_symbol": "SPY",
        "rows": snapshot.get("items") or [],
        "metadata": {**(snapshot.get("metadata") or {}), "generated_at": snapshot.get("generated_at"), "snapshot_only": True},
    }
    perf = _LeaderboardPerfTracker(
        mode=(source_mode or "congress").strip().lower() or "congress",
        lookback_days=lookback_days,
        min_trades=min_trades,
        limit=limit,
    )
    benchmark_symbol = (benchmark or "SPY").strip() or "SPY"
    normalized_chamber = (chamber or "all").strip().lower()
    if normalized_chamber not in {"all", "house", "senate"}:
        normalized_chamber = "all"

    normalized_source_mode = (source_mode or "congress").strip().lower()
    if normalized_source_mode not in {"all", "congress", "insiders"}:
        normalized_source_mode = "congress"

    normalized_performance_model = (performance_model or "trade_outcomes").strip().lower()
    if normalized_performance_model in {"legacy", "trade_outcome", "trade_outcomes", "scored_trades"}:
        normalized_performance_model = "trade_outcomes"
    elif normalized_performance_model != "portfolio":
        normalized_performance_model = "trade_outcomes"

    normalized_portfolio_mode = (mode or "realistic_disclosure_lag").strip().lower()
    if normalized_performance_model == "portfolio" and normalized_portfolio_mode not in {"realistic_disclosure_lag", "theoretical_transaction_date"}:
        raise HTTPException(status_code=400, detail="Unsupported portfolio mode.")

    normalized_sort = (sort or "avg_alpha").strip().lower()
    valid_sorts = {"avg_alpha", "avg_return", "win_rate", "trade_count"}
    if normalized_sort not in valid_sorts:
        normalized_sort = "avg_alpha"

    min_trades = max(min_trades, 1)
    limit = min(max(limit, 1), 250)
    perf.min_trades = min_trades
    perf.limit = limit

    cutoff_dt = datetime.utcnow() - timedelta(days=lookback_days)
    cutoff_date = cutoff_dt.date()

    if normalized_source_mode == "congress" and normalized_performance_model == "portfolio":
        normalized_portfolio_sort = _normalize_portfolio_leaderboard_sort(sort)
        rows, missing_portfolio_runs_count, excluded_poor_quality_count, included_quality_statuses = _load_congress_portfolio_leaderboard_rows(
            db,
            normalized_chamber=normalized_chamber,
            benchmark_symbol=benchmark_symbol,
            lookback_days=lookback_days,
            mode=normalized_portfolio_mode,
            limit=limit,
            normalized_sort=normalized_portfolio_sort,
            include_poor_quality=include_poor_quality,
        )
        perf.stage("portfolio_runs_fetch", rows=len(rows))
        perf.stage("portfolio_alias_logical_identity_grouping", rows=len(rows))
        perf.stage("final_sort_rank_limit", rows=len(rows))
        generated_at = datetime.now(timezone.utc).isoformat()
        metadata = {
            "performance_model": "portfolio",
            "persisted_only": True,
            "lookback_days": lookback_days,
            "mode": normalized_portfolio_mode,
            "sort": normalized_portfolio_sort,
            "rows_returned": len(rows),
            "missing_portfolio_runs_count": missing_portfolio_runs_count,
            "quality_filter_applied": False,
            "excluded_poor_quality_count": excluded_poor_quality_count,
            "included_quality_statuses": included_quality_statuses,
            "generated_at": generated_at,
        }
        response = {
            "lookback_days": lookback_days,
            "chamber": normalized_chamber,
            "source_mode": normalized_source_mode,
            "performance_model": "portfolio",
            "persisted_only": True,
            "mode": normalized_portfolio_mode,
            "sort": normalized_portfolio_sort,
            "limit": limit,
            "benchmark_symbol": benchmark_symbol,
            "quality_filter_applied": False,
            "excluded_poor_quality_count": excluded_poor_quality_count,
            "included_quality_statuses": included_quality_statuses,
            "rows": rows,
            "metadata": metadata,
        }
        if not rows:
            response["status"] = "portfolio_runs_not_populated"
            response["message"] = "No persisted replicated portfolio runs available for the requested filters yet."
        perf.finish(result_rows=len(rows))
        return response

    if normalized_source_mode == "congress":
        if _has_persisted_congress_member_aliases(db, normalized_chamber):
            rows = _load_congress_leaderboard_rows_from_snapshot(
                db,
                normalized_chamber=normalized_chamber,
                benchmark_symbol=benchmark_symbol,
                cutoff_date=cutoff_date,
                min_trades=min_trades,
                limit=limit,
                normalized_sort=normalized_sort,
            )
            perf.stage("candidate_row_fetch", rows=len(rows))
            perf.stage("alias_logical_identity_grouping_snapshot", rows=len(rows))
            perf.stage("trade_outcomes_aggregation", rows=len(rows))
            perf.stage("per_row_enrichment_link_building", rows=len(rows))
            for idx, row in enumerate(rows, start=1):
                row["rank"] = idx
            perf.stage("final_sort_rank_limit", rows=len(rows))

            response = {
                "lookback_days": lookback_days,
                "chamber": normalized_chamber,
                "source_mode": normalized_source_mode,
                "sort": normalized_sort,
                "min_trades": min_trades,
                "limit": limit,
                "benchmark_symbol": benchmark_symbol,
                "rows": rows,
            }
            if not rows:
                response["status"] = "outcomes_not_populated"
                response["message"] = "No persisted trade outcomes available for the requested filters yet."
            perf.finish(result_rows=len(rows))
            return response

        identity_snapshot, identity_cache_hit = _get_congress_identity_snapshot(db, normalized_chamber)
        perf.stage(
            "candidate_row_fetch",
            rows=int(identity_snapshot.get("candidate_member_count", 0)),
        )
        perf.stage(
            "alias_logical_identity_grouping"
            if not identity_cache_hit
            else "alias_logical_identity_grouping_cache_hit",
            rows=int(identity_snapshot.get("logical_member_count", 0)),
        )
        perf.stage("trade_outcomes_aggregation", rows=int(identity_snapshot.get("merged_group_count", 0)))
        outcome_rows = db.execute(
            select(TradeOutcome)
            .where(TradeOutcome.member_id.in_(identity_snapshot["all_aliases"]))
            .where(TradeOutcome.benchmark_symbol == benchmark_symbol)
            .where(TradeOutcome.trade_date.is_not(None))
            .where(TradeOutcome.trade_date >= cutoff_date)
        ).scalars().all()
        perf.stage("trade_outcomes_fetch", rows=len(outcome_rows))

        outcomes_by_member_id: dict[str, list[TradeOutcome]] = {}
        for outcome in outcome_rows:
            if not outcome.member_id:
                continue
            outcomes_by_member_id.setdefault(outcome.member_id, []).append(outcome)

        rows: list[dict] = []
        grouped_outcomes: dict[str, list[TradeOutcome]] = {}
        alias_to_group_key = identity_snapshot["alias_to_group_key"]
        for outcome in outcome_rows:
            group_key = alias_to_group_key.get(outcome.member_id or "")
            if group_key:
                grouped_outcomes.setdefault(group_key, []).append(outcome)

        for group_key, aliases in identity_snapshot["merged_aliases"].items():
            profile = identity_snapshot["profiles"].get(group_key)
            if profile is None:
                continue
            aliases = [alias for alias in aliases if alias]
            if not aliases:
                aliases = [group_key]

            group_outcomes = grouped_outcomes.get(group_key)
            if group_outcomes is None:
                group_outcomes = []
                for alias in aliases:
                    group_outcomes.extend(outcomes_by_member_id.get(alias, []))

            scored_outcomes = dedupe_member_trade_outcomes(
                [row for row in group_outcomes if _is_public_leaderboard_trade_outcome(row)]
            )
            trade_count_scored = len(scored_outcomes)
            if trade_count_scored < min_trades:
                continue

            trade_count_total = len(dedupe_member_trade_outcomes(group_outcomes))
            display_scored_outcomes = [trade_outcome_display_row(row) for row in scored_outcomes]
            return_values = [row.return_pct for row in display_scored_outcomes if row.return_pct is not None]
            alpha_values = [row.alpha_pct for row in display_scored_outcomes if row.alpha_pct is not None]
            authoritative_member_id = sorted(
                aliases,
                key=lambda value: (_is_legacy_fmp_member_id(value), value),
            )[0]
            rows.append(
                {
                    "member_id": authoritative_member_id,
                    "bioguide_id": authoritative_member_id if not _is_legacy_fmp_member_id(authoritative_member_id) else None,
                    "member_name": profile["member_name"] or authoritative_member_id,
                    "member_slug": profile["member_slug"] or authoritative_member_id,
                    "chamber": profile["chamber"],
                    "party": profile["party"],
                    "state": profile["state"],
                    "trade_count_total": trade_count_total,
                    "trade_count_scored": trade_count_scored,
                    "avg_return": mean(return_values) if return_values else None,
                    "median_return": median(return_values) if return_values else None,
                    "win_rate": (sum(1 for value in return_values if value > 0) / trade_count_scored) if trade_count_scored else None,
                    "avg_alpha": mean(alpha_values) if alpha_values else None,
                    "median_alpha": median(alpha_values) if alpha_values else None,
                    "benchmark_symbol": benchmark_symbol,
                    "pnl_status": "ok",
                }
            )
        perf.stage("per_row_enrichment_link_building", rows=len(rows))

        def sort_value(row: dict):
            if normalized_sort == "trade_count":
                return row["trade_count_total"]
            if normalized_sort == "avg_return":
                return row["avg_return"] if row["avg_return"] is not None else float("-inf")
            if normalized_sort == "win_rate":
                return row["win_rate"] if row["win_rate"] is not None else float("-inf")
            return row["avg_alpha"] if row["avg_alpha"] is not None else float("-inf")

        rows = sorted(
            rows,
            key=lambda row: (sort_value(row), row["trade_count_total"], row["trade_count_scored"]),
            reverse=True,
        )[:limit]
        for idx, row in enumerate(rows, start=1):
            row["rank"] = idx
        perf.stage("final_sort_rank_limit", rows=len(rows))

        response = {
            "lookback_days": lookback_days,
            "chamber": normalized_chamber,
            "source_mode": normalized_source_mode,
            "sort": normalized_sort,
            "min_trades": min_trades,
            "limit": limit,
            "benchmark_symbol": benchmark_symbol,
            "rows": rows,
        }
        perf.finish(result_rows=len(rows))
        return response

    insider_market_trade_types = {"purchase", "sale", "buy", "sell"}
    rows = _load_member_leaderboard_rows(
        db,
        normalized_source_mode=normalized_source_mode,
        normalized_chamber=normalized_chamber,
        insider_market_trade_types=insider_market_trade_types,
        benchmark_symbol=benchmark_symbol,
        cutoff_date=cutoff_date,
        min_trades=min_trades,
        limit=limit,
        normalized_sort=normalized_sort,
    )
    perf.stage("candidate_row_fetch", rows=len(rows))
    perf.stage("alias_logical_identity_grouping", rows=len(rows))
    perf.stage("trade_outcomes_aggregation", rows=len(rows))
    perf.stage("per_row_enrichment_link_building", rows=len(rows))

    if normalized_source_mode == "insiders" and rows:
        member_ids = [row["member_id"] for row in rows if row.get("member_id")]
        detail_rows = db.execute(
            select(
                TradeOutcome.member_id,
                TradeOutcome.symbol,
                Event.symbol,
                Event.payload_json,
            )
            .select_from(TradeOutcome)
            .join(Event, Event.id == TradeOutcome.event_id)
            .where(TradeOutcome.member_id.in_(member_ids))
            .where(TradeOutcome.benchmark_symbol == benchmark_symbol)
            .where(TradeOutcome.trade_date.is_not(None))
            .where(TradeOutcome.trade_date >= cutoff_dt.date())
            .where(Event.event_type == "insider_trade")
            .where(func.lower(func.coalesce(Event.trade_type, "")).in_(insider_market_trade_types))
            .order_by(TradeOutcome.member_id, TradeOutcome.trade_date.desc(), TradeOutcome.id.desc())
        ).all()

        def _payload_dicts(payload_json: str | None) -> list[dict]:
            if not payload_json:
                return []
            try:
                parsed = json.loads(payload_json)
            except Exception:
                return []
            if not isinstance(parsed, dict):
                return []
            payloads = [parsed]
            nested_payload = parsed.get("payload")
            if isinstance(nested_payload, dict):
                payloads.append(nested_payload)
            raw_payload = parsed.get("raw")
            if isinstance(raw_payload, dict):
                payloads.append(raw_payload)
            return payloads

        def _first_text(payloads: list[dict], keys: list[str]) -> str | None:
            for payload in payloads:
                for key in keys:
                    value = payload.get(key)
                    if not isinstance(value, str):
                        continue
                    cleaned = value.strip()
                    if cleaned:
                        return cleaned
            return None

        insider_detail_by_member: dict[str, dict] = {}
        for member_id, outcome_symbol, event_symbol, payload_json in detail_rows:
            if not member_id or member_id in insider_detail_by_member:
                continue
            payloads = _payload_dicts(payload_json)
            reporting_cik = _first_text(payloads, ["reporting_cik", "reportingCik", "reportingCIK", "rptOwnerCik"])
            company_name = _first_text(
                payloads,
                ["company_name", "companyName", "issuer_name", "issuerName"],
            )
            role = _first_text(payloads, ["role", "typeOfOwner", "officerTitle", "insiderRole", "position"])
            insider_detail_by_member[member_id] = {
                "symbol": (outcome_symbol or event_symbol or "").strip().upper() or None,
                "reporting_cik": reporting_cik,
                "company_name": company_name,
                "role": role,
            }

        for row in rows:
            member_id = row.get("member_id") or ""
            detail = insider_detail_by_member.get(member_id, {})
            row["symbol"] = row.get("symbol") or detail.get("symbol")
            row["reporting_cik"] = row.get("reporting_cik") or detail.get("reporting_cik")
            row["company_name"] = row.get("company_name") or detail.get("company_name")
            row["role"] = row.get("role") or detail.get("role")
            if not row.get("reporting_cik") and re.fullmatch(r"\d{10}", member_id):
                row["reporting_cik"] = member_id
        # NOTE: this enrichment uses a single batched query, avoiding per-row lookups for top insider rows.

    for idx, row in enumerate(rows, start=1):
        row["rank"] = idx
    perf.stage("final_sort_rank_limit", rows=len(rows))

    response = {
        "lookback_days": lookback_days,
        "chamber": normalized_chamber,
        "source_mode": normalized_source_mode,
        "sort": normalized_sort,
        "min_trades": min_trades,
        "limit": limit,
        "benchmark_symbol": benchmark_symbol,
        "rows": rows,
    }
    if not rows:
        response["status"] = "outcomes_not_populated"
        response["message"] = "No persisted trade outcomes available for the requested filters yet."
    perf.finish(result_rows=len(rows))
    return response


@app.get("/api/tickers")
def ticker_profiles(symbols: str | None = Query(None), db: Session = Depends(get_db)):
    return _ticker_profiles_response(symbols, db)


def _ticker_profiles_response(symbols: str | None, db: Session) -> dict:
    if symbols is None or not symbols.strip():
        return {"tickers": {}}

    parsed_symbols: list[str] = []
    seen_symbols: set[str] = set()
    for raw in symbols.split(","):
        sym = raw.strip().upper()
        if not sym or sym in seen_symbols:
            continue
        seen_symbols.add(sym)
        parsed_symbols.append(sym)
        if len(parsed_symbols) >= 50:
            break

    if not parsed_symbols:
        return {"tickers": {}}

    profiles: dict[str, dict] = {}
    for sym in parsed_symbols:
        try:
            profiles[sym] = _build_ticker_shell_profile(sym, db)
        except LookupError:
            event_exists = db.execute(
                select(Event.id)
                .where(Event.symbol == sym)
                .limit(1)
            ).scalar_one_or_none()
            if event_exists is not None:
                profiles[sym] = {"ticker": {"symbol": sym, "name": sym}}

    return {"tickers": profiles}


_MARKET_QUOTES_SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.-]{0,14}$")
_MARKET_QUOTES_MAX_SYMBOLS = 12
_MARKET_QUOTES_EOD_CACHE: dict[str, tuple[list[dict], float]] = {}
_MARKET_QUOTES_EOD_CACHE_LOCK = threading.Lock()
_MARKET_QUOTES_RESPONSE_CACHE: dict[tuple[str, ...], tuple[dict, float, float]] = {}
_MARKET_QUOTES_RESPONSE_CACHE_LOCK = threading.Lock()
_MARKET_QUOTES_RESPONSE_INFLIGHT: dict[tuple[str, ...], threading.Event] = {}
_MARKET_QUOTES_RESPONSE_INFLIGHT_LOCK = threading.Lock()
_MARKET_QUOTES_STATIC_META: dict[str, dict[str, str | None]] = {
    "AAPL": {"company_name": "Apple Inc", "exchange": None},
    "LMT": {"company_name": "Lockheed Martin", "exchange": None},
    "NOW": {"company_name": "ServiceNow Inc", "exchange": None},
    "NVDA": {"company_name": "NVIDIA Corp", "exchange": None},
    "PLTR": {"company_name": "Palantir Technologies", "exchange": None},
    "TSLA": {"company_name": "Tesla Inc", "exchange": None},
}


def _parse_market_quote_symbols(symbols: str | None) -> list[str]:
    parsed_symbols: list[str] = []
    seen_symbols: set[str] = set()
    for raw in (symbols or "").split(","):
        sym = raw.strip().upper()
        if not sym or sym in seen_symbols or not _MARKET_QUOTES_SYMBOL_RE.fullmatch(sym):
            continue
        seen_symbols.add(sym)
        parsed_symbols.append(sym)
        if len(parsed_symbols) >= _MARKET_QUOTES_MAX_SYMBOLS:
            break
    return parsed_symbols


def _market_quotes_response_cache_key(parsed_symbols: list[str]) -> tuple[str, ...]:
    symbols = tuple(sorted({symbol.strip().upper() for symbol in parsed_symbols if symbol}))
    return ("provider:massive", *symbols) if massive_stocks_selected() else symbols


def _market_quotes_response_cache_ttl_seconds() -> int:
    try:
        return max(30, int(os.getenv("MARKET_QUOTES_RESPONSE_CACHE_TTL_SECONDS", "120") or 120))
    except ValueError:
        return 120


def _market_quotes_response_stale_ttl_seconds() -> int:
    try:
        return max(
            _market_quotes_response_cache_ttl_seconds(),
            int(os.getenv("MARKET_QUOTES_RESPONSE_STALE_TTL_SECONDS", "600") or 600),
        )
    except ValueError:
        return 600


def _market_quotes_response_coalesce_wait_seconds() -> float:
    try:
        return max(0.05, float(os.getenv("MARKET_QUOTES_RESPONSE_COALESCE_WAIT_SECONDS", "2.0") or 2.0))
    except ValueError:
        return 2.0


def _market_quotes_response_strict_coalesce_wait_seconds() -> float:
    try:
        return max(
            _market_quotes_response_coalesce_wait_seconds(),
            min(float(os.getenv("MARKET_QUOTES_RESPONSE_STRICT_COALESCE_WAIT_SECONDS", "15.0") or 15.0), 30.0),
        )
    except ValueError:
        return 15.0


def _market_quotes_response_cache_get(parsed_symbols: list[str], *, allow_stale: bool = False) -> dict | None:
    key = _market_quotes_response_cache_key(parsed_symbols)
    now_ts = time.time()
    with _MARKET_QUOTES_RESPONSE_CACHE_LOCK:
        cached = _MARKET_QUOTES_RESPONSE_CACHE.get(key)
        if not cached:
            return None
        payload, fresh_expires_at, stale_expires_at = cached
        if now_ts < fresh_expires_at or (allow_stale and now_ts < stale_expires_at):
            return copy.deepcopy(payload)
        if now_ts >= stale_expires_at:
            _MARKET_QUOTES_RESPONSE_CACHE.pop(key, None)
            return None
        return None


def _market_quotes_response_cache_set(parsed_symbols: list[str], payload: dict) -> None:
    key = _market_quotes_response_cache_key(parsed_symbols)
    now_ts = time.time()
    fresh_expires_at = now_ts + _market_quotes_response_cache_ttl_seconds()
    stale_expires_at = now_ts + _market_quotes_response_stale_ttl_seconds()
    with _MARKET_QUOTES_RESPONSE_CACHE_LOCK:
        _MARKET_QUOTES_RESPONSE_CACHE[key] = (copy.deepcopy(payload), fresh_expires_at, stale_expires_at)


def _market_quotes_response_inflight_enter(parsed_symbols: list[str]) -> tuple[bool, threading.Event]:
    key = _market_quotes_response_cache_key(parsed_symbols)
    with _MARKET_QUOTES_RESPONSE_INFLIGHT_LOCK:
        existing = _MARKET_QUOTES_RESPONSE_INFLIGHT.get(key)
        if existing is not None:
            return False, existing
        event = threading.Event()
        _MARKET_QUOTES_RESPONSE_INFLIGHT[key] = event
        return True, event


def _market_quotes_response_inflight_exit(parsed_symbols: list[str], event: threading.Event) -> None:
    key = _market_quotes_response_cache_key(parsed_symbols)
    with _MARKET_QUOTES_RESPONSE_INFLIGHT_LOCK:
        if _MARKET_QUOTES_RESPONSE_INFLIGHT.get(key) is event:
            _MARKET_QUOTES_RESPONSE_INFLIGHT.pop(key, None)
        event.set()


def _market_quotes_low_value_cached_response(request: Request, parsed_symbols: list[str]) -> dict | None:
    if not parsed_symbols:
        return None
    if not (
        _is_logged_out_bot_or_crawler_request(request)
        or _is_logged_out_direct_api_request(request)
        or _is_inactive_logged_out_api_request(request)
    ):
        return None
    return _market_quotes_response_cache_get(parsed_symbols)


def _latest_cached_closes_by_symbol(db: Session, symbols: list[str]) -> dict[str, list[dict]]:
    if not symbols:
        return {}

    ranked_prices = (
        select(
            PriceCache.symbol.label("symbol"),
            PriceCache.date.label("date"),
            PriceCache.close.label("close"),
            func.row_number()
            .over(partition_by=PriceCache.symbol, order_by=PriceCache.date.desc())
            .label("row_number"),
        )
        .where(PriceCache.symbol.in_(symbols))
        .subquery()
    )
    rows = db.execute(
        select(ranked_prices.c.symbol, ranked_prices.c.date, ranked_prices.c.close)
        .where(ranked_prices.c.row_number <= 2)
        .order_by(ranked_prices.c.symbol, ranked_prices.c.date.desc())
    ).all()

    closes_by_symbol: dict[str, list[dict]] = {}
    for symbol, day, close in rows:
        if not symbol or close is None:
            continue
        closes_by_symbol.setdefault(symbol, []).append({"date": day, "close": float(close)})
    return closes_by_symbol


def _fetch_eod_light_closes_for_symbol(
    symbol: str,
    *,
    api_key: str,
    start_day: date,
    end_day: date,
    timeout_seconds: float,
) -> list[dict]:
    try:
        ensure_fmp_live_allowed(category="market:previous-close", symbol=symbol)
        response = requests.get(
            f"{FMP_BASE_URL}/historical-price-eod/light",
            params={
                "symbol": symbol,
                "from": start_day.isoformat(),
                "to": end_day.isoformat(),
                "apikey": api_key,
            },
            timeout=timeout_seconds,
        )
        record_provider_response(category="market:previous-close", symbol=symbol, status_code=response.status_code)
    except ProviderUnavailable:
        return []
    except requests.RequestException:
        logger.info("market_quotes previous_close_unavailable symbol=%s reason=request_exception", symbol)
        return []
    if response.status_code != 200:
        logger.info(
            "market_quotes previous_close_unavailable symbol=%s status=%s",
            symbol,
            response.status_code,
        )
        return []
    try:
        payload = response.json()
    except ValueError:
        logger.info("market_quotes previous_close_unavailable symbol=%s reason=invalid_json", symbol)
        return []
    rows = payload if isinstance(payload, list) else payload.get("historical") if isinstance(payload, dict) else []
    if not isinstance(rows, list):
        return []
    parsed_rows: list[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        day = row.get("date")
        close = row.get("price", row.get("close"))
        if not day or close is None:
            continue
        try:
            parsed_close = float(close)
        except (TypeError, ValueError):
            continue
        parsed_rows.append({"date": str(day), "close": parsed_close})
    return sorted(parsed_rows, key=lambda item: str(item.get("date") or ""), reverse=True)


def _latest_eod_light_closes_by_symbol(symbols: list[str]) -> dict[str, list[dict]]:
    if massive_stocks_selected():
        return {}
    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key or not symbols:
        return {}

    try:
        ttl_seconds = max(60, int(os.getenv("MARKET_QUOTES_EOD_CACHE_TTL_SECONDS", "900") or 900))
    except ValueError:
        ttl_seconds = 900
    now_ts = time.time()
    end_day = datetime.now(timezone.utc).date()
    start_day = end_day - timedelta(days=14)
    closes_by_symbol: dict[str, list[dict]] = {}
    timeout_seconds = float(os.getenv("MARKET_QUOTES_PROVIDER_TIMEOUT_SECONDS", "4") or 4)
    missing_symbols: list[str] = []
    for symbol in symbols:
        with _MARKET_QUOTES_EOD_CACHE_LOCK:
            cached = _MARKET_QUOTES_EOD_CACHE.get(symbol)
        if cached and now_ts < cached[1]:
            closes_by_symbol[symbol] = [dict(row) for row in cached[0]]
            continue
        missing_symbols.append(symbol)
    if not missing_symbols:
        return closes_by_symbol
    try:
        max_workers = max(1, int(os.getenv("MARKET_QUOTES_EOD_MAX_WORKERS", "4") or 4))
    except ValueError:
        max_workers = 4
    with ThreadPoolExecutor(max_workers=min(max_workers, len(missing_symbols))) as executor:
        futures = {
            executor.submit(
                _fetch_eod_light_closes_for_symbol,
                symbol,
                api_key=api_key,
                start_day=start_day,
                end_day=end_day,
                timeout_seconds=timeout_seconds,
            ): symbol
            for symbol in missing_symbols
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                rows = future.result()
            except Exception:
                logger.info("market_quotes previous_close_unavailable symbol=%s reason=worker_exception", symbol)
                continue
            if not rows:
                continue
            with _MARKET_QUOTES_EOD_CACHE_LOCK:
                _MARKET_QUOTES_EOD_CACHE[symbol] = ([dict(row) for row in rows], now_ts + ttl_seconds)
            closes_by_symbol[symbol] = rows
    return closes_by_symbol


def _previous_close_for_quote(cached_closes: list[dict], asof_ts: datetime | None) -> float | None:
    if not cached_closes:
        return None
    latest = cached_closes[0]
    if asof_ts is None:
        return latest["close"]
    asof_day = asof_ts.date().isoformat()
    if str(latest.get("date") or "") >= asof_day:
        return cached_closes[1]["close"] if len(cached_closes) > 1 else None
    return latest["close"]


def _build_market_quotes_response(symbols: str | None, db: Session | None = None) -> dict:
    parsed_symbols = _parse_market_quote_symbols(symbols)
    if not parsed_symbols:
        return {"items": [], "status": "unavailable"}
    cached_response = _market_quotes_response_cache_get(parsed_symbols)
    if cached_response is not None:
        return cached_response

    owns_rebuild, inflight_event = _market_quotes_response_inflight_enter(parsed_symbols)
    if not owns_rebuild:
        inflight_event.wait(_market_quotes_response_coalesce_wait_seconds())
        cached_response = _market_quotes_response_cache_get(parsed_symbols)
        if cached_response is not None:
            return cached_response
        inflight_event.wait(_market_quotes_response_strict_coalesce_wait_seconds())
        cached_response = _market_quotes_response_cache_get(parsed_symbols)
        if cached_response is not None:
            return cached_response
        owns_rebuild, inflight_event = _market_quotes_response_inflight_enter(parsed_symbols)
        if not owns_rebuild:
            inflight_event.wait(_market_quotes_response_strict_coalesce_wait_seconds())
            cached_response = _market_quotes_response_cache_get(parsed_symbols)
            if cached_response is not None:
                return cached_response
            # Extremely slow rebuilds should still return complete data instead of failing open.
            # Build independently, but do not signal or clear another request's in-flight marker.
            inflight_event = None

    # Massive refreshes run in another worker. Even static-name symbols must
    # read its durable observation when rebuilding an expired response.
    use_db_support = massive_stocks_selected() or db is not None or any(symbol not in _MARKET_QUOTES_STATIC_META for symbol in parsed_symbols)
    owns_session = False
    try:
        cached_response = _market_quotes_response_cache_get(parsed_symbols)
        if cached_response is not None:
            return cached_response

        if db is None and use_db_support:
            db = SessionLocal()
            owns_session = True
        if use_db_support and db is not None:
            ticker_meta = _ticker_meta_with_security_names(db, parsed_symbols)
            cached_closes = _latest_cached_closes_by_symbol(db, parsed_symbols)
        else:
            ticker_meta = {
                symbol: dict(_MARKET_QUOTES_STATIC_META[symbol])
                for symbol in parsed_symbols
                if symbol in _MARKET_QUOTES_STATIC_META
            }
            cached_closes = {}
        quote_rows = get_current_prices_meta_db(
            db,
            parsed_symbols,
            allow_cache_write=False,
            lane="ticker_quote",
            allow_live_user_fetch=not massive_stocks_selected(),
            release_connection_before_fetch=True,
            stale_while_revalidate=False,
            coalesce_wait_seconds=1.0,
            force_quote_endpoint=not massive_stocks_selected(),
            skip_db_sanity=not use_db_support,
        )
        eod_light_closes = _latest_eod_light_closes_by_symbol(parsed_symbols)
        items: list[dict] = []
        available_count = 0

        for symbol in parsed_symbols:
            quote = quote_rows.get(symbol)
            current_price = None
            asof_ts = None
            if isinstance(quote, dict):
                try:
                    current_price = float(quote["price"]) if quote.get("price") is not None else None
                except (TypeError, ValueError):
                    current_price = None
                raw_asof = quote.get("asof_ts")
                asof_ts = raw_asof if isinstance(raw_asof, datetime) else None
            eod_close_rows = eod_light_closes.get(symbol) or []
            previous_close_rows = eod_close_rows or cached_closes.get(symbol, [])
            if current_price is not None and asof_ts is not None and eod_close_rows:
                latest_eod_date = str(eod_close_rows[0].get("date") or "")
                if latest_eod_date == asof_ts.date().isoformat():
                    current_price = eod_close_rows[0]["close"]
                    previous_close_rows = eod_close_rows[1:]
                    try:
                        asof_ts = datetime.strptime(latest_eod_date, "%Y-%m-%d").replace(hour=16)
                    except ValueError:
                        pass
            previous_close = _previous_close_for_quote(previous_close_rows, asof_ts)
            if massive_stocks_selected():
                previous_close = _quote_float(quote or {}, "previous_close")
            day_change_pct = _quote_float(quote, "change_percent") if isinstance(quote, dict) else None
            if day_change_pct is None and current_price is not None and previous_close not in (None, 0):
                day_change_pct = ((current_price - previous_close) / previous_close) * 100
            if current_price is not None:
                available_count += 1

            meta = ticker_meta.get(symbol, {})
            company_name = meta.get("company_name") if isinstance(meta, dict) else None
            items.append(
                {
                    "symbol": symbol,
                    "company_name": company_name or symbol,
                    "current_price": current_price,
                    "day_change_pct": day_change_pct,
                    "as_of": _dt_iso(asof_ts) if massive_stocks_selected() else asof_ts.isoformat() if asof_ts is not None else None,
                    **({**public_quote_metadata(quote), "is_stale": bool((quote or {}).get("is_stale", True))}
                       if massive_stocks_selected() else {}),
                }
            )

        if available_count == len(parsed_symbols):
            status = "ok"
        elif available_count > 0:
            status = "partial"
        else:
            status = "unavailable"
        payload = {"items": items, "status": status}
        _market_quotes_response_cache_set(parsed_symbols, payload)
        return payload
    finally:
        if owns_session and db is not None:
            db.close()
        if owns_rebuild and inflight_event is not None:
            _market_quotes_response_inflight_exit(parsed_symbols, inflight_event)


@app.get("/api/market/quotes")
def market_quotes(request: Request, symbols: str | None = Query(None)):
    prefetch_response = _api_prefetch_response(request, endpoint="market_quotes")
    if prefetch_response is not None:
        return prefetch_response
    low_value_cached = _market_quotes_low_value_cached_response(request, _parse_market_quote_symbols(symbols))
    if low_value_cached is not None:
        return low_value_cached
    return _build_market_quotes_response(symbols)


@app.get("/api/seo-snapshots/{entity_type}/{entity_key:path}")
def seo_entity_snapshot(entity_type: str, entity_key: str, response: Response, db: Session = Depends(get_db)):
    normalized_type = (entity_type or "").strip().lower()
    if normalized_type not in {"ticker", "member", "insider"}:
        raise HTTPException(status_code=404, detail="SEO snapshot type not found")
    response.headers["Cache-Control"] = "public, max-age=300, s-maxage=1800, stale-while-revalidate=21600"
    snapshot = get_seo_snapshot(db, normalized_type, entity_key)
    if snapshot is None:
        response.headers["Cache-Control"] = "no-store"
        return {
            "status": "missing",
            "entity_type": normalized_type,
            "entity_key": entity_key,
            "snapshot": None,
        }
    return {
        "status": "ok",
        "entity_type": normalized_type,
        "entity_key": snapshot["entity_key"],
        "snapshot": snapshot,
    }


@app.get("/api/seo-snapshots/{entity_type}")
def seo_entity_snapshot_index(entity_type: str, response: Response, limit: int = Query(50000, ge=1, le=50000), db: Session = Depends(get_db)):
    normalized_type = (entity_type or "").strip().lower()
    if normalized_type not in {"ticker", "member", "insider"}:
        raise HTTPException(status_code=404, detail="SEO snapshot type not found")
    response.headers["Cache-Control"] = "public, max-age=300, s-maxage=1800, stale-while-revalidate=21600"
    return {
        "status": "ok",
        "entity_type": normalized_type,
        "items": list_indexable_seo_snapshots(db, normalized_type, limit=limit),
    }


@app.get("/api/tickers/{symbol}")
def ticker_profile(symbol: str, db: Session = Depends(get_db)):
    return _ticker_profile_response(symbol, db)


def _parse_outcome_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        raise HTTPException(status_code=422, detail="Date filters must use YYYY-MM-DD")


def _outcomes_disabled_response() -> None:
    raise HTTPException(status_code=404, detail="Outcome Ledger is not enabled")


def _public_outcome_ledger_cache_ttl_seconds() -> int:
    try:
        return max(0, min(24 * 60 * 60, int(os.getenv("OUTCOME_LEDGER_PUBLIC_CACHE_TTL_SECONDS", "300") or 0)))
    except ValueError:
        return 300


def _public_outcome_ledger_cache_control() -> str:
    ttl = _public_outcome_ledger_cache_ttl_seconds()
    if ttl <= 0:
        return "no-store"
    return f"public, max-age={ttl}, s-maxage={ttl}, stale-while-revalidate={ttl}"


def _public_outcome_ledger_cache_get(cache_key: str) -> dict[str, Any] | None:
    ttl = _public_outcome_ledger_cache_ttl_seconds()
    if ttl <= 0:
        return None
    now = time.time()
    with _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE_LOCK:
        cached = _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE.get(cache_key)
        if not cached:
            return None
        expires_at, payload = cached
        if expires_at <= now:
            _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE.pop(cache_key, None)
            return None
        return copy.deepcopy(payload)


def _public_outcome_ledger_cache_set(cache_key: str, payload: dict[str, Any]) -> dict[str, Any]:
    ttl = _public_outcome_ledger_cache_ttl_seconds()
    if ttl <= 0:
        return payload
    with _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE_LOCK:
        if len(_PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE) >= 32:
            oldest_key = next(iter(_PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE), None)
            if oldest_key is not None:
                _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE.pop(oldest_key, None)
        _PUBLIC_OUTCOME_LEDGER_RESPONSE_CACHE[cache_key] = (time.time() + ttl, copy.deepcopy(payload))
    return payload


def _parse_public_outcome_overview_horizons(value: str | None) -> list[str]:
    allowed = {f"{days}D" for days in OUTCOME_HORIZONS}
    raw_items = (value or "30D,7D").split(",")
    horizons: list[str] = []
    for raw_item in raw_items:
        horizon = raw_item.strip().upper()
        if horizon in allowed and horizon not in horizons:
            horizons.append(horizon)
    return horizons or ["30D", "7D"]


@app.get("/api/outcomes/status")
def outcomes_status(response: Response, db: Session = Depends(get_db)):
    if not outcome_ledger_enabled(db):
        _outcomes_disabled_response()
    response.headers["Cache-Control"] = _public_outcome_ledger_cache_control()
    persistent_key = public_outcome_ledger_cache_key("status")
    cache_key = f"status:{persistent_key}"
    cached = _public_outcome_ledger_cache_get(cache_key)
    if cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "memory"
        return cached
    persistent_cached = cached_public_outcome_ledger_payload(db, persistent_key)
    if persistent_cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "persistent"
        return _public_outcome_ledger_cache_set(cache_key, persistent_cached)
    payload = outcome_ledger_status(db)
    response.headers["X-Walnut-Outcome-Cache"] = "miss"
    payload = store_public_outcome_ledger_payload(db, persistent_key, payload)
    return _public_outcome_ledger_cache_set(cache_key, payload)


def _outcomes_full_overview(
    response: Response,
    limit: int = Query(100, ge=1, le=5000),
    horizons: str | None = Query("30D,7D"),
    db: Session = Depends(get_db),
):
    if not outcome_ledger_enabled(db):
        _outcomes_disabled_response()
    response.headers["Cache-Control"] = _public_outcome_ledger_cache_control()
    public_limit = max(1, min(int(limit or 100), int(os.getenv("OUTCOME_LEDGER_PUBLIC_SNAPSHOT_LIMIT_MAX", "500") or 500)))
    selected_horizons = _parse_public_outcome_overview_horizons(horizons)
    persistent_key = public_outcome_ledger_cache_key("overview", {"horizons": selected_horizons, "snapshot_limit": public_limit})
    cache_key = f"overview:{persistent_key}"
    cached = _public_outcome_ledger_cache_get(cache_key)
    if cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "memory"
        return cached
    persistent_cached = cached_public_outcome_ledger_payload(db, persistent_key)
    if persistent_cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "persistent"
        return _public_outcome_ledger_cache_set(cache_key, persistent_cached)

    payload = {
        "status": outcome_ledger_status(db),
        "summaries": {horizon: outcome_ledger_summary(db, horizon=horizon) for horizon in selected_horizons},
        "snapshots": list_outcome_snapshots(
            db,
            page=0,
            limit=public_limit,
            include_internal=False,
            balanced_horizon=selected_horizons[0],
        ),
        "default_horizon": selected_horizons[0],
    }
    response.headers["X-Walnut-Outcome-Cache"] = "miss"
    payload = store_public_outcome_ledger_payload(db, persistent_key, payload)
    return _public_outcome_ledger_cache_set(cache_key, payload)


@app.get("/api/outcomes/summary")
def outcomes_summary(
    response: Response,
    horizon: str = Query("7D", pattern="^(7D|30D|90D|180D|365D)$"),
    direction: str | None = Query(None),
    score_band: str | None = Query(None),
    methodology: str | None = Query(None),
    calculation_type: str | None = Query(None, pattern="^(live|historical_reconstruction|data_correction|manual_test)$"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    db: Session = Depends(get_db),
):
    if not outcome_ledger_enabled(db):
        _outcomes_disabled_response()
    response.headers["Cache-Control"] = _public_outcome_ledger_cache_control()
    cache_params = {
        "calculation_type": calculation_type,
        "direction": direction,
        "end_date": end_date,
        "horizon": horizon,
        "methodology": methodology,
        "score_band": score_band,
        "start_date": start_date,
    }
    persistent_key = public_outcome_ledger_cache_key("summary", cache_params)
    cache_key = f"summary:{persistent_key}"
    cached = _public_outcome_ledger_cache_get(cache_key)
    if cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "memory"
        return cached
    persistent_cached = cached_public_outcome_ledger_payload(db, persistent_key)
    if persistent_cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "persistent"
        return _public_outcome_ledger_cache_set(cache_key, persistent_cached)
    payload = outcome_ledger_summary(
        db,
        horizon=horizon,
        direction=direction,
        score_band=score_band,
        methodology=methodology,
        calculation_type=calculation_type,
        start_date=_parse_outcome_date(start_date),
        end_date=_parse_outcome_date(end_date),
    )
    response.headers["X-Walnut-Outcome-Cache"] = "miss"
    payload = store_public_outcome_ledger_payload(db, persistent_key, payload)
    return _public_outcome_ledger_cache_set(cache_key, payload)


def _outcomes_full_snapshots(
    response: Response,
    ticker: str | None = Query(None),
    page: int = Query(0, ge=0),
    limit: int = Query(25, ge=1, le=5000),
    methodology: str | None = Query(None),
    calculation_type: str | None = Query(None, pattern="^(live|historical_reconstruction|data_correction|manual_test)$"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    horizon: str | None = Query(None, pattern="^(7D|30D|90D|180D|365D)$"),
    db: Session = Depends(get_db),
):
    if not outcome_ledger_enabled(db):
        _outcomes_disabled_response()
    response.headers["Cache-Control"] = _public_outcome_ledger_cache_control()
    public_limit = max(1, min(int(limit or 25), int(os.getenv("OUTCOME_LEDGER_PUBLIC_SNAPSHOT_LIMIT_MAX", "500") or 500)))
    cache_params = {
        "end_date": end_date,
        "calculation_type": calculation_type,
        "limit": public_limit,
        "methodology": methodology,
        "page": page,
        "start_date": start_date,
        "ticker": ticker,
        "horizon": horizon,
    }
    persistent_key = public_outcome_ledger_cache_key("snapshots", cache_params)
    cache_key = f"snapshots:{persistent_key}"
    cached = _public_outcome_ledger_cache_get(cache_key)
    if cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "memory"
        return cached
    persistent_cached = cached_public_outcome_ledger_payload(db, persistent_key)
    if persistent_cached is not None:
        response.headers["X-Walnut-Outcome-Cache"] = "persistent"
        return _public_outcome_ledger_cache_set(cache_key, persistent_cached)
    payload = list_outcome_snapshots(
        db,
        page=page,
        limit=public_limit,
        ticker=ticker,
        methodology=methodology,
        calculation_type=calculation_type,
        start_date=_parse_outcome_date(start_date),
        end_date=_parse_outcome_date(end_date),
        include_internal=False,
        balanced_horizon=horizon,
    )
    response.headers["X-Walnut-Outcome-Cache"] = "miss"
    payload = store_public_outcome_ledger_payload(db, persistent_key, payload)
    return _public_outcome_ledger_cache_set(cache_key, payload)


def _outcome_preview(payload: dict[str, Any]) -> dict[str, Any]:
    # Project after every cache read, including previously warmed full payloads.
    # Never mutate the shared payload used by authenticated Premium readers.
    return {**payload, "items": payload.get("items", [])[:10], "page": 0,
            "limit": min(10, payload.get("limit", 10)), "has_next": False,
            "preview_locked": True}


@app.get("/api/outcomes/overview")
def outcomes_overview(
    response: Response,
    limit: int = Query(100, ge=1, le=5000),
    horizons: str | None = Query("30D,7D"),
    db: Session = Depends(get_db),
):
    payload = _outcomes_full_overview(response, limit=limit, horizons=horizons, db=db)
    return {**payload, "snapshots": _outcome_preview(payload["snapshots"])}


@app.get("/api/outcomes/premium/snapshots")
def premium_outcomes_snapshots(
    request: Request,
    response: Response,
    ticker: str | None = Query(None),
    page: int = Query(0, ge=0),
    limit: int = Query(500, ge=1, le=5000),
    horizon: str = Query("30D", pattern="^(7D|30D|90D|180D|365D)$"),
    db: Session = Depends(get_db),
):
    response.headers["Cache-Control"] = "private, no-store"
    user = current_user(db, request, required=True)
    if entitlements_for_user(db, user).tier not in {"premium", "pro", "admin"}:
        raise HTTPException(status_code=402, detail="The full Outcome Ledger requires Premium.")
    try:
        return _outcomes_full_snapshots(
            response, ticker=ticker, page=page, limit=limit, methodology=None,
            calculation_type=None, start_date=None, end_date=None, horizon=horizon, db=db,
        )
    finally:
        response.headers["Cache-Control"] = "private, no-store"


@app.get("/api/outcomes/snapshots")
def outcomes_snapshots(
    response: Response,
    ticker: str | None = Query(None),
    page: int = Query(0, ge=0),
    limit: int = Query(25, ge=1, le=5000),
    methodology: str | None = Query(None),
    calculation_type: str | None = Query(None, pattern="^(live|historical_reconstruction|data_correction|manual_test)$"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    horizon: str | None = Query(None, pattern="^(7D|30D|90D|180D|365D)$"),
    db: Session = Depends(get_db),
):
    if page > 0:
        response.headers["Cache-Control"] = "no-store"
        raise HTTPException(status_code=402, detail="Outcome pagination requires Premium.")
    payload = _outcomes_full_snapshots(
        response, ticker=ticker, page=0, limit=limit, methodology=methodology,
        calculation_type=calculation_type, start_date=start_date, end_date=end_date,
        horizon=horizon, db=db,
    )
    return _outcome_preview(payload)


@app.get("/api/outcomes/snapshots/{snapshot_id}/price-path")
def outcome_snapshot_price_path(
    snapshot_id: int,
    response: Response,
    horizon: int = Query(30),
    db: Session = Depends(get_db),
):
    if not outcome_ledger_enabled(db):
        _outcomes_disabled_response()
    payload = canonical_price_path(db, snapshot_id, horizon_days=horizon)
    if payload is None:
        raise HTTPException(status_code=404, detail="This Outcome has not passed integrity reconstruction")
    response.headers["Cache-Control"] = _public_outcome_ledger_cache_control()
    return payload


@app.get("/api/admin/outcomes/status")
def admin_outcomes_status(request: Request, response: Response, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    response.headers["Cache-Control"] = "no-store"
    return outcome_ledger_status(db, include_admin=True)


@app.get("/api/admin/outcomes/snapshots")
def admin_outcomes_snapshots(
    request: Request,
    response: Response,
    ticker: str | None = Query(None),
    page: int = Query(0, ge=0),
    limit: int = Query(25, ge=1, le=5000),
    methodology: str | None = Query(None),
    calculation_type: str | None = Query(None, pattern="^(live|historical_reconstruction|data_correction|manual_test)$"),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    db: Session = Depends(get_db),
):
    require_admin_user(db, request)
    response.headers["Cache-Control"] = "no-store"
    return list_outcome_snapshots(
        db,
        page=page,
        limit=limit,
        ticker=ticker,
        methodology=methodology,
        calculation_type=calculation_type,
        start_date=_parse_outcome_date(start_date),
        end_date=_parse_outcome_date(end_date),
        include_internal=True,
    )


@app.get("/api/admin/outcomes/snapshots/{snapshot_id}")
def admin_outcome_snapshot_detail(snapshot_id: int, request: Request, response: Response, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    response.headers["Cache-Control"] = "no-store"
    detail = get_outcome_snapshot_detail(db, snapshot_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Snapshot not found")
    return detail


@app.get("/api/admin/tickers/{symbol}/cross-source-divergence")
def admin_ticker_cross_source_divergence(symbol: str, request: Request, response: Response, db: Session = Depends(get_db)):
    """Diagnostic view for tuning divergence without exposing source detail publicly."""
    require_admin_user(db, request)
    response.headers["Cache-Control"] = "no-store"
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    confirmation = _ticker_confirmation_context(db, normalized_symbol)["confirmation_score_bundle"]
    return {
        "symbol": normalized_symbol,
        "enabled": cross_source_divergence_enabled(),
        "confirmation_score": confirmation.get("score"),
        "confirmation_direction": confirmation.get("direction"),
        "source_contributions": confirmation.get("sources"),
        "divergence": build_cross_source_divergence(confirmation),
    }


_TICKER_CONTEXT_BUNDLE_VERSION = 15
_TICKER_CONTEXT_BUNDLE_INFLIGHT_LOCK = threading.Lock()
_TICKER_CONTEXT_BUNDLE_INFLIGHT: dict[str, dict[str, Any]] = {}
_TICKER_CONTEXT_BUNDLE_MEMORY_CACHE_LOCK = threading.Lock()
_TICKER_CONTEXT_BUNDLE_MEMORY_CACHE: dict[str, tuple[float, float, dict[str, Any]]] = {}


def _ticker_context_bundle_memory_cache_max_entries() -> int:
    try:
        return max(64, min(int(os.getenv("TICKER_CONTEXT_BUNDLE_MEMORY_CACHE_MAX", "512") or 512), 4096))
    except ValueError:
        return 512


def _ticker_context_bundle_cache_ttl_seconds() -> int:
    try:
        return max(30, min(int(os.getenv("TICKER_CONTEXT_BUNDLE_TTL_SECONDS", "180") or 180), 600))
    except ValueError:
        return 180


def _ticker_context_bundle_stale_ttl_seconds() -> int:
    try:
        return max(60, min(int(os.getenv("TICKER_CONTEXT_BUNDLE_STALE_TTL_SECONDS", "600") or 600), 1800))
    except ValueError:
        return 600


def _ticker_context_bundle_coalesce_wait_seconds() -> float:
    try:
        return max(0.1, min(float(os.getenv("TICKER_CONTEXT_BUNDLE_COALESCE_WAIT_SECONDS", "4.0") or 4.0), 8.0))
    except ValueError:
        return 4.0


def _ticker_context_bundle_strict_coalesce_wait_seconds() -> float:
    try:
        return max(
            _ticker_context_bundle_coalesce_wait_seconds(),
            min(float(os.getenv("TICKER_CONTEXT_BUNDLE_STRICT_COALESCE_WAIT_SECONDS", "30.0") or 30.0), 60.0),
        )
    except ValueError:
        return 30.0


def _ticker_context_bundle_max_concurrent_builds() -> int:
    try:
        return max(1, min(int(os.getenv("TICKER_CONTEXT_BUNDLE_MAX_CONCURRENT_BUILDS", "4") or 4), 16))
    except ValueError:
        return 4


def _ticker_context_bundle_build_slot_timeout_seconds() -> float:
    try:
        return max(0.1, min(float(os.getenv("TICKER_CONTEXT_BUNDLE_BUILD_SLOT_TIMEOUT_SECONDS", "3.0") or 3.0), 15.0))
    except ValueError:
        return 3.0


_TICKER_CONTEXT_BUNDLE_BUILD_SEMAPHORE = threading.BoundedSemaphore(_ticker_context_bundle_max_concurrent_builds())


def _ticker_context_bundle_datetime_to_ts(value: datetime) -> float:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _ticker_context_bundle_memory_cache_get(
    cache_key: str,
    *,
    symbol: str,
    user_segment: str,
    started_at: float,
    allow_stale: bool = False,
) -> dict[str, Any] | None:
    now_ts = time.time()
    with _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE_LOCK:
        cached = _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.get(cache_key)
        if cached is None:
            return None
        stale_after_ts, expires_at_ts, payload = cached
        if expires_at_ts <= now_ts:
            _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.pop(cache_key, None)
            return None
        if stale_after_ts <= now_ts:
            if not allow_stale:
                logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s source=memory reason=stale_after", symbol, user_segment)
                return None
            cache_state = "stale_hit"
        else:
            cache_state = "hit"
        result = copy.deepcopy(payload)
        if not _ticker_context_bundle_cache_payload_is_complete(result):
            _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.pop(cache_key, None)
            logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s source=memory reason=incomplete_payload", symbol, user_segment)
            return None

    logger.info(
        "ticker_bundle_cache_%s symbol=%s user_segment=%s source=memory duration_ms=%.1f",
        cache_state,
        symbol,
        user_segment,
        (perf_counter() - started_at) * 1000,
    )
    return result


def _ticker_context_bundle_memory_cache_set(
    cache_key: str,
    *,
    payload: dict[str, Any],
    stale_after: datetime,
    expires_at: datetime,
) -> None:
    stale_after_ts = _ticker_context_bundle_datetime_to_ts(stale_after)
    expires_at_ts = _ticker_context_bundle_datetime_to_ts(expires_at)
    now_ts = time.time()
    with _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE_LOCK:
        expired_keys = [
            key
            for key, (_stale_ts, cache_expires_at_ts, _payload) in _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.items()
            if cache_expires_at_ts <= now_ts
        ]
        for key in expired_keys:
            _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.pop(key, None)
        max_entries = _ticker_context_bundle_memory_cache_max_entries()
        while len(_TICKER_CONTEXT_BUNDLE_MEMORY_CACHE) >= max_entries:
            oldest_key = min(
                _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE,
                key=lambda key: _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE[key][1],
            )
            _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE.pop(oldest_key, None)
        _TICKER_CONTEXT_BUNDLE_MEMORY_CACHE[cache_key] = (
            stale_after_ts,
            expires_at_ts,
            copy.deepcopy(payload),
        )


def _ticker_context_bundle_segment(
    *,
    entitlements: Any,
    authenticated: bool,
    user: Any,
) -> str:
    tier = str(getattr(entitlements, "tier", "") or "").strip().lower()
    if tier == "admin" or getattr(user, "role", None) == "admin":
        return "admin"
    rank = _ticker_context_tier_rank(entitlements)
    if rank >= 20:
        return "pro"
    if rank >= 10 or _ticker_context_has_feature(entitlements, "signals"):
        return "premium"
    return "free" if authenticated else "logged_out"


def _ticker_context_bundle_cache_key(
    symbol: str,
    *,
    user_segment: str,
    side: str,
    limit: int,
    lookback_days: int,
) -> str:
    return (
        f"ticker-context-bundle:v{_TICKER_CONTEXT_BUNDLE_VERSION}:"
        f"{symbol}:{lookback_days}:{side}:{limit}:{user_segment}"
    )


def _ticker_context_bundle_cache_get(
    db: Session,
    cache_key: str,
    *,
    symbol: str,
    user_segment: str,
    started_at: float,
    allow_stale: bool = False,
    strict_read: bool = False,
    lookup: PublicTickerLookup | None = None,
) -> dict[str, Any] | None:
    memory_cached = _ticker_context_bundle_memory_cache_get(
        cache_key,
        symbol=symbol,
        user_segment=user_segment,
        started_at=started_at,
        allow_stale=allow_stale,
    )
    if memory_cached is not None:
        return memory_cached

    try:
        row = db.get(TickerContextBundleCache, cache_key)
    except Exception:
        db.rollback()
        if strict_read:
            raise
        logger.debug("ticker_bundle_cache_lookup_failed symbol=%s user_segment=%s", symbol, user_segment, exc_info=True)
        return None
    if row is None:
        if strict_read and lookup is not None:
            lookup.absent_bundle_key = cache_key
        logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s", symbol, user_segment)
        return None

    now = datetime.now(timezone.utc)
    expires_at = row.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    if expires_at <= now:
        logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s reason=expired", symbol, user_segment)
        return None
    try:
        payload = json.loads(row.payload_json)
    except Exception:
        logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s reason=invalid_payload", symbol, user_segment)
        return None
    if not isinstance(payload, dict):
        logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s reason=non_object_payload", symbol, user_segment)
        return None
    if not _ticker_context_bundle_cache_payload_is_complete(payload):
        logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s reason=incomplete_payload", symbol, user_segment)
        return None

    stale_after = row.stale_after
    if stale_after.tzinfo is None:
        stale_after = stale_after.replace(tzinfo=timezone.utc)
    if stale_after <= now:
        if not allow_stale:
            logger.info("ticker_bundle_cache_miss symbol=%s user_segment=%s reason=stale_after", symbol, user_segment)
            return None
        cache_state = "stale_hit"
    else:
        cache_state = "hit"
    logger.info(
        "ticker_bundle_cache_%s symbol=%s user_segment=%s duration_ms=%.1f",
        cache_state,
        symbol,
        user_segment,
        (perf_counter() - started_at) * 1000,
    )
    _ticker_context_bundle_memory_cache_set(
        cache_key,
        payload=payload,
        stale_after=stale_after,
        expires_at=expires_at,
    )
    return payload


def _ticker_context_bundle_build_inflight_start(cache_key: str, *, symbol: str, user_segment: str) -> tuple[dict[str, Any], bool]:
    now = perf_counter()
    with _TICKER_CONTEXT_BUNDLE_INFLIGHT_LOCK:
        state = _TICKER_CONTEXT_BUNDLE_INFLIGHT.get(cache_key)
        if state is not None:
            logger.info(
                "ticker_bundle_build_coalesce_wait symbol=%s user_segment=%s age_ms=%.1f",
                symbol,
                user_segment,
                (now - float(state.get("started_at") or now)) * 1000,
            )
            return state, False
        state = {"event": threading.Event(), "result": None, "started_at": now}
        _TICKER_CONTEXT_BUNDLE_INFLIGHT[cache_key] = state
        return state, True


def _ticker_context_bundle_build_inflight_finalize(
    cache_key: str,
    state: dict[str, Any] | None,
    *,
    leader: bool,
    payload: dict[str, Any] | None,
) -> None:
    if not leader or state is None:
        return
    if payload is not None:
        state["result"] = copy.deepcopy(payload)
    event = state.get("event")
    if isinstance(event, threading.Event):
        event.set()
    with _TICKER_CONTEXT_BUNDLE_INFLIGHT_LOCK:
        _TICKER_CONTEXT_BUNDLE_INFLIGHT.pop(cache_key, None)


def _ticker_context_bundle_build_inflight_wait(
    db: Session,
    cache_key: str,
    state: dict[str, Any],
    *,
    symbol: str,
    user_segment: str,
    started_at: float,
) -> dict[str, Any] | None:
    event = state.get("event")
    if not isinstance(event, threading.Event):
        return None
    # A refresh is already running. A complete, short-lived stale bundle lets
    # concurrent page loads render immediately without duplicating its expensive
    # source-card queries; the in-flight leader replaces it when finished.
    stale_cached = _ticker_context_bundle_cache_get(
        db,
        cache_key,
        symbol=symbol,
        user_segment=user_segment,
        started_at=started_at,
        allow_stale=True,
    )
    if stale_cached is not None:
        return stale_cached
    if not event.wait(timeout=_ticker_context_bundle_coalesce_wait_seconds()):
        logger.info("ticker_bundle_build_coalesce_timeout symbol=%s user_segment=%s", symbol, user_segment)
        if not event.wait(timeout=_ticker_context_bundle_strict_coalesce_wait_seconds()):
            logger.info("ticker_bundle_build_strict_coalesce_timeout symbol=%s user_segment=%s", symbol, user_segment)
            return None
    result = state.get("result")
    if isinstance(result, dict):
        logger.info(
            "ticker_bundle_build_coalesce_hit symbol=%s user_segment=%s duration_ms=%.1f",
            symbol,
            user_segment,
            (perf_counter() - started_at) * 1000,
        )
        return copy.deepcopy(result)
    return _ticker_context_bundle_cache_get(
        db,
        cache_key,
        symbol=symbol,
        user_segment=user_segment,
        started_at=started_at,
    )


def _ticker_context_bundle_cache_set(
    db: Session,
    cache_key: str,
    *,
    symbol: str,
    user_segment: str,
    payload: dict[str, Any],
) -> None:
    # Preparation freshness and market observation freshness are independent.
    # Preserve dated research through market closures; ordinary quote reads still
    # reject stale quotes, and the prepared reader retains its 24-hour bound.
    # Never change the quote timestamp/stale flag or other source evidence dates.
    if not _ticker_context_bundle_cache_payload_is_complete(payload, allow_stale_quote=True):
        logger.info("ticker_bundle_cache_write_skipped symbol=%s user_segment=%s reason=incomplete_payload", symbol, user_segment)
        return
    now = datetime.now(timezone.utc)
    ttl = _ticker_context_bundle_cache_ttl_seconds()
    stale_ttl = _ticker_context_bundle_stale_ttl_seconds()
    stale_after = now + timedelta(seconds=ttl)
    expires_at = now + timedelta(seconds=max(ttl, stale_ttl))
    try:
        row = db.get(TickerContextBundleCache, cache_key)
        payload_json = json.dumps(payload, default=str, separators=(",", ":"))
        if row is None:
            row = TickerContextBundleCache(
                cache_key=cache_key,
                symbol=symbol,
                user_segment=user_segment,
                payload_json=payload_json,
                generated_at=now,
                stale_after=stale_after,
                expires_at=expires_at,
            )
            db.add(row)
        else:
            row.symbol = symbol
            row.user_segment = user_segment
            row.payload_json = payload_json
            row.generated_at = now
            row.stale_after = stale_after
            row.expires_at = expires_at
        db.commit()
        _ticker_context_bundle_memory_cache_set(
            cache_key,
            payload=payload,
            stale_after=stale_after,
            expires_at=expires_at,
        )
    except Exception:
        db.rollback()
        logger.debug("ticker_bundle_cache_write_failed symbol=%s user_segment=%s", symbol, user_segment, exc_info=True)


def _ticker_context_bundle_quote(db: Session, symbol: str, profile_ticker: dict[str, Any]) -> dict[str, Any]:
    has_local_identity = any(
        _shell_text(profile_ticker.get(key))
        for key in ("exchange", "exchange_short_name", "sector", "industry", "country")
    )
    profile_name = _shell_text(profile_ticker.get("name"))
    if profile_name and profile_name.upper() != symbol.upper():
        has_local_identity = True
    cached_profile_price = _parse_numeric(profile_ticker.get("current_price") or profile_ticker.get("price"))
    if not has_local_identity and cached_profile_price is None:
        logger.info("ticker_context_bundle_quote_live_fetch_without_identity symbol=%s", symbol)
    quote_rows = get_current_prices_meta_db(
        db,
        [symbol],
        allow_cache_write=True,
        lane="ticker_context_bundle_quote",
        allow_live_user_fetch=not massive_stocks_selected(),
        release_connection_before_fetch=True,
        stale_while_revalidate=False,
        coalesce_wait_seconds=1.0,
        force_quote_endpoint=not massive_stocks_selected(),
        bypass_miss_cache=True,
    )
    quote = quote_rows.get(symbol) if isinstance(quote_rows, dict) else None
    current_price = None
    change = None
    change_percent = None
    as_of = None
    stale = massive_stocks_selected()
    if isinstance(quote, dict):
        try:
            current_price = float(quote["price"]) if quote.get("price") is not None else None
        except (TypeError, ValueError):
            current_price = None
        try:
            change = float(quote["change"]) if quote.get("change") is not None else None
        except (TypeError, ValueError):
            change = None
        try:
            change_percent = float(quote["change_percent"]) if quote.get("change_percent") is not None else None
        except (TypeError, ValueError):
            change_percent = None
        raw_as_of = quote.get("asof_ts") or quote.get("cached_at")
        as_of = _dt_iso(raw_as_of)
        stale = bool(quote.get("is_stale"))
    if current_price is None:
        current_price = _parse_numeric(profile_ticker.get("current_price") or profile_ticker.get("price"))
        as_of = _dt_iso(profile_ticker.get("quote_as_of"))
    return {
        "current_price": current_price,
        "change": change,
        "change_percent": change_percent,
        "volume": _parse_numeric((quote or {}).get("volume") if isinstance(quote, dict) else None)
        or _parse_numeric(profile_ticker.get("volume")),
        "avg_volume": _parse_numeric(profile_ticker.get("avg_volume")),
        "market_cap": _parse_numeric((quote or {}).get("market_cap") if isinstance(quote, dict) else None)
        or _parse_numeric(profile_ticker.get("market_cap")),
        "as_of": as_of,
        "stale": stale,
        **(public_quote_metadata(quote if isinstance(quote, dict) and quote.get("price") is not None else profile_ticker)
           if massive_stocks_selected() else {}),
    }


def _ticker_context_bundle_public_payload(value: Any) -> Any:
    if isinstance(value, dict):
        hidden_keys = {"provider", "source_provider", "vendor", "cache", "cache_key", "cache_status"}
        return {
            key: _ticker_context_bundle_public_payload(item)
            for key, item in value.items()
            if str(key).lower() not in hidden_keys
        }
    if isinstance(value, list):
        return [_ticker_context_bundle_public_payload(item) for item in value]
    return value


def _ticker_context_bundle_cache_payload_is_complete(payload: dict[str, Any] | None, *, allow_stale_quote: bool = False) -> bool:
    if not isinstance(payload, dict):
        return False
    if payload.get("status") in {"lightweight", "skipped"}:
        return False
    from app.services.confirmation_score import CONFIRMATION_SCORING_VERSION
    bundle = payload.get("confirmation_score_bundle")
    if not isinstance(bundle, dict) or bundle.get("scoring_version") != CONFIRMATION_SCORING_VERSION:
        return False
    quote = payload.get("quote")
    if not isinstance(quote, dict) or _parse_numeric(quote.get("current_price")) is None:
        return False
    if bool(quote.get("stale")) and not allow_stale_quote:
        return False
    source_cards = payload.get("source_cards")
    required_cards = {"price_volume", "fundamentals", "insiders", "congress", "government_contracts"}
    if not isinstance(source_cards, dict) or any(card not in source_cards for card in required_cards):
        return False
    return True


def _normalize_ticker_source_contexts(symbol: str, source_contexts: dict[str, Any]) -> dict[str, Any]:
    normalized_symbol = normalize_symbol(symbol) or str(symbol or "").strip().upper()
    source_contexts.setdefault("price_volume", {"status": "unavailable", "symbol": normalized_symbol})
    source_contexts.setdefault("fundamentals", unavailable_fundamentals_summary(normalized_symbol))
    source_contexts.setdefault("insiders", None)
    source_contexts.setdefault("congress", None)
    source_contexts.setdefault("government_contracts", None)
    source_contexts.setdefault("signals", None)
    source_contexts.setdefault("macro_positioning", unavailable_macro_positioning_summary(normalized_symbol, status="unavailable"))
    return source_contexts


def _ticker_context_bundle_cached_for_segment(
    db: Session,
    *,
    symbol: str,
    user_segment: str,
    side: str,
    limit: int,
    lookback_days: int,
    started_at: float,
    public_snapshot: bool = False,
    strict_read: bool = False,
    lookup: PublicTickerLookup | None = None,
) -> dict[str, Any] | None:
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        return None
    cache_key = _ticker_context_bundle_cache_key(
        normalized_symbol,
        user_segment=user_segment,
        side="all",
        limit=max(1, min(int(limit or 3), 3)),
        lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS,
    )
    if public_snapshot and strict_read and not db.in_transaction():
        # A live reader may already be finishing this exact canonical build.
        # Wait only before checkout. Never use another reader's private result.
        with _TICKER_CONTEXT_BUNDLE_INFLIGHT_LOCK:
            state = _TICKER_CONTEXT_BUNDLE_INFLIGHT.get(cache_key)
            event = state.get("event") if state else None
        if isinstance(event, threading.Event):
            event.wait(timeout=0.75)
    cached = _ticker_context_bundle_cache_get(
        db,
        cache_key,
        symbol=normalized_symbol,
        user_segment=user_segment,
        started_at=started_at,
        strict_read=strict_read,
        lookup=lookup,
    )
    # A proven absent key cannot supply a dated bundle. Avoid reading it twice.
    if lookup is not None and lookup.absent_bundle_key == cache_key:
        return None
    if cached is not None or not public_snapshot:
        return cached
    from app.services.public_ticker_snapshot import prepared_snapshot
    try:
        payload = prepared_snapshot(db.get(TickerContextBundleCache, cache_key),
                                    symbol=normalized_symbol, now=datetime.now(timezone.utc))
    except Exception:
        db.rollback()
        if strict_read:
            raise
        logger.debug("public_ticker_snapshot_read_failed symbol=%s", normalized_symbol, exc_info=True)
        return None
    if payload is not None and _ticker_context_bundle_cache_payload_is_complete(payload, allow_stale_quote=True):
        return payload
    return None


def _ticker_context_bundle_bot_payload(symbol: str) -> dict[str, Any]:
    normalized_symbol = normalize_symbol(symbol) or str(symbol or "").strip().upper()
    now = _dt_iso(datetime.now(timezone.utc))
    source_entitlements = _ticker_context_source_entitlements(None, authenticated=False)
    signals_summary = {
        "symbol": normalized_symbol,
        "status": "skipped",
        "lookback_days": CONFIRMATION_SIGNAL_WINDOW_DAYS,
        "effective_window_days": CONFIRMATION_SIGNAL_WINDOW_DAYS,
        "updated_at": now,
        "price_volume": None,
        "fundamentals": unavailable_fundamentals_summary(normalized_symbol),
        "insiders": None,
        "congress": None,
        "signals": {
            "status": "premium_locked",
            "direction": "neutral",
            "title": "Premium feature",
            "subtitle": "Signal stack unlocks with Premium.",
            "recent_count": 0,
            "latest_score": None,
        },
        "government_contracts": None,
        "macro_positioning": locked_macro_positioning_summary(normalized_symbol),
        "source_entitlements": source_entitlements,
        "confirmation_score_bundle": None,
        "signal_freshness": None,
        "latest_signal_score": None,
        "recent_count": 0,
        "recent_signal_count": 0,
        "rows": [],
        "items": [],
    }
    return {
        "symbol": normalized_symbol,
        "status": "skipped",
        "bundle_version": _TICKER_CONTEXT_BUNDLE_VERSION,
        "generated_at": now,
        "ticker": {
            "symbol": normalized_symbol,
            "name": normalized_symbol,
            "asset_class": "Equity",
        },
        "identity": {"symbol": normalized_symbol, "company_name": normalized_symbol},
        "quote": None,
        "top_members": [],
        "trades": [],
        "confirmation_score_bundle": None,
        "options_flow_summary": None,
        "why_now": None,
        "signal_freshness": None,
        "technical_indicators": None,
        "source_entitlements": source_entitlements,
        "source_cards": {},
        "decision_layer": build_ticker_decision_layer(
            normalized_symbol,
            confirmation_bundle=None,
            source_contexts={},
            generated_at=now,
        ),
        "signals_summary": signals_summary,
    }


def _ticker_context_bundle_lightweight_payload(symbol: str, *, retry_after: int = 60) -> dict[str, Any]:
    payload = _ticker_context_bundle_bot_payload(symbol)
    payload["status"] = "lightweight"
    payload["retry_after"] = retry_after
    signals_summary = payload.get("signals_summary")
    if isinstance(signals_summary, dict):
        signals_summary["status"] = "lightweight"
        signals_summary["retry_after"] = retry_after
    return payload


def _is_direct_context_bundle_cached_only_request(request: Request) -> bool:
    user_agent_class = _classify_user_agent(request)
    source = _request_source(request, user_agent_class)
    if source == "ssr":
        auth_state, _plan_tier = _request_auth_state(request)
        referer_host, _referer_path = _sanitize_referer(request.headers.get("referer"))
        active_marker = str(request.headers.get("x-walnut-active-user") or "").strip().lower()
        if active_marker in {"1", "true", "yes", "browser"}:
            return False
        if auth_state == "logged_out" and referer_host == "none":
            return True
    if source == "monitor_probe":
        return _is_logged_out_direct_api_request(request)
    return False


def _dated_public_research(db: Session, symbol: str, *, lookup: PublicTickerLookup | None = None) -> dict[str, Any] | None:
    """A saved public page is not a context bundle. Require matching dated evidence."""
    row = get_seo_snapshot(db, "ticker", symbol, allow_disclosure=True, lookup=lookup)
    if (not row or row.get("indexable") is not True or row.get("entity_type") != "ticker"
            or row.get("entity_key") != symbol):
        return None
    content = row.get("payload")
    if not isinstance(content, dict) or content.get("symbol") != symbol:
        return None
    try:
        stamp = datetime.fromisoformat(row["data_as_of"])
    except (KeyError, ValueError, TypeError):
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    if stamp > datetime.now(timezone.utc):
        return None
    name, sections = content.get("company_name"), content.get("sections")
    if not isinstance(name, str) or not name.strip() or not isinstance(sections, list):
        return None
    if not sections or not all(isinstance(s, dict) and all(
            isinstance(s.get(k), str) and s[k].strip() for k in ("heading", "body")) for s in sections):
        return None
    return row


def _ticker_context_bundle_cached_or_live_response(
    request: Request,
    db: Session,
    *,
    symbol: str,
    side: str,
    limit: int,
    lookback_days: int,
    reason: str,
    cached_only: bool = False,
) -> Any:
    started_at = perf_counter()
    normalized_symbol = normalize_symbol(symbol) or symbol
    snapshot_allowed = cached_only and _accepts_public_snapshot(request)
    lookup = PublicTickerLookup() if snapshot_allowed and limit == 3 else None
    cached = _ticker_context_bundle_cached_for_segment(
        db,
        symbol=symbol,
        user_segment="canonical",
        side=side,
        limit=limit,
        lookback_days=lookback_days,
        started_at=started_at,
        public_snapshot=cached_only,
        strict_read=snapshot_allowed,
        lookup=lookup,
    )
    if cached is not None:
        projected = _project_ticker_context_bundle_for_entitlements(
            cached,
            symbol=normalized_symbol,
            source_entitlements=_ticker_context_source_entitlements(None, authenticated=False),
            db=db,
        )
        logger.info(
            "api_cached_only_response endpoint=ticker_context_bundle symbol=%s reason=%s request_source=%s duration_ms=%.1f",
            normalized_symbol,
            reason,
            _request_source(request, _classify_user_agent(request)),
            (perf_counter() - started_at) * 1000,
        )
        return projected
    if cached_only:
        # Only callers that understand the dated alternative may receive it.
        # The standard context endpoint and monitoring probes still require a bundle.
        if snapshot_allowed and normalize_symbol(symbol):
            try:
                snapshot = _dated_public_research(db, normalized_symbol, lookup=lookup)
            except AmbiguousPublicInstrument:
                raise HTTPException(status_code=404, detail="ambiguous_public_instrument",
                                    headers={"Cache-Control": "no-store"}) from None
            if snapshot is not None:
                # The application cache should prefer a newly prepared bundle on the next read.
                request.state.dated_public_research = True
                logger.info("public_ticker_snapshot_served symbol=%s", normalized_symbol)
                return {"kind": "public_ticker_snapshot", "snapshot": snapshot}
            if lookup and lookup.absent_bundle_key and lookup.absent_disclosure:
                # Never turn invalid evidence, a build in progress or a read
                # failure into a missing profile. This is not a delisting.
                with _TICKER_CONTEXT_BUNDLE_INFLIGHT_LOCK:
                    building = lookup.absent_bundle_key in _TICKER_CONTEXT_BUNDLE_INFLIGHT
                if not building:
                    raise HTTPException(status_code=404, detail="public_profile_not_found",
                                        headers={"Cache-Control": "no-store"})
        # Anonymous page rendering must not fan out into a full research build.
        # The frontend can render the dated public SEO snapshot on a cache miss.
        raise HTTPException(status_code=503, detail="public_context_cache_miss", headers={"Retry-After": "60"})
    logger.info(
        "api_live_response endpoint=ticker_context_bundle symbol=%s reason=%s request_source=%s duration_ms=%.1f",
        normalized_symbol,
        reason,
        _request_source(request, _classify_user_agent(request)),
        (perf_counter() - started_at) * 1000,
    )
    return _build_ticker_context_bundle(
        request=request,
        symbol=symbol,
        side=side,
        limit=limit,
        lookback_days=lookback_days,
        db=db,
    )


def _project_ticker_context_bundle_for_entitlements(
    canonical_payload: dict[str, Any],
    *,
    symbol: str,
    source_entitlements: dict[str, dict[str, Any]],
    db: Session | None = None,
) -> dict[str, Any]:
    """Create a tier-safe response from the private canonical ticker cache.

    The canonical cache is never returned directly. Each response is copied and
    redacted before it leaves the API, so an expensive Pro-level build can warm
    the shared computation without exposing Pro data to lower tiers.
    """
    payload = copy.deepcopy(canonical_payload)
    if db is not None:
        payload = _apply_selected_ticker_identity(payload, db, symbol)
    canonical_bundle = payload.get("confirmation_score_bundle")
    confirmation_bundle = _redact_locked_ticker_confirmation_sources(
        canonical_bundle if isinstance(canonical_bundle, dict) else {},
        source_entitlements,
    )
    payload["confirmation_score_bundle"] = confirmation_bundle
    payload["source_entitlements"] = source_entitlements

    signals_summary = payload.get("signals_summary")
    if not isinstance(signals_summary, dict):
        signals_summary = {}
    signals_summary["source_entitlements"] = source_entitlements
    signals_locked = bool((source_entitlements.get("signals") or {}).get("locked"))
    if signals_locked:
        signals_summary["signals"] = {
            "status": "premium_locked",
            "direction": "neutral",
            "title": "Premium feature",
            "subtitle": "Signal stack unlocks with Premium.",
            "recent_count": 0,
            "latest_score": None,
        }
        signals_summary["rows"] = []
        signals_summary["items"] = []
        signals_summary["recent_count"] = 0
        signals_summary["recent_signal_count"] = 0
        signals_summary["latest_signal_score"] = None

    source_cards = payload.get("source_cards")
    if not isinstance(source_cards, dict):
        source_cards = {}
    source_cards["signals"] = signals_summary.get("signals")
    sources = confirmation_bundle.get("sources") if isinstance(confirmation_bundle.get("sources"), dict) else {}
    source_cards["institutional_activity"] = sources.get("institutional_activity")
    pro_context_locked = bool((source_entitlements.get("options_flow") or {}).get("locked"))
    if pro_context_locked:
        # These cards live alongside public evidence in the canonical cache.
        # Replace them here instead of relying on a client-side gate so their
        # underlying Pro data never reaches a lower-tier response.
        lookback_days = max(
            1,
            min(int(confirmation_bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365),
        )
        locked_options_flow = unavailable_options_flow_summary(
            symbol,
            lookback_days,
            provider="access",
            reason="pro_locked",
        )
        locked_options_flow.update(
            {
                "locked": True,
                "required_plan": "pro",
                "title": "Options Flow",
                "subtitle": "Included with Walnut Pro.",
            }
        )
        source_cards["options_flow"] = locked_options_flow
        source_cards["macro_positioning"] = locked_macro_positioning_summary(symbol)
        payload["options_flow_summary"] = locked_options_flow
        signals_summary["macro_positioning"] = source_cards["macro_positioning"]
    payload["source_cards"] = source_cards
    payload["signals_summary"] = signals_summary

    if signals_locked:
        payload["cross_source_divergence"] = {"access": {"locked": True, "required_plan": "premium"}}
        payload["similar_historical_setups"] = {"access": {"locked": True, "required_plan": "premium"}}
    else:
        allowed_divergence_sources = {
            source_key
            for source_key, entitlement in source_entitlements.items()
            if not bool((entitlement or {}).get("locked"))
        }
        raw_divergence = build_cross_source_divergence(canonical_bundle) if isinstance(canonical_bundle, dict) and cross_source_divergence_enabled() else None
        payload["cross_source_divergence"] = (
            public_cross_source_divergence(raw_divergence, allowed_source_keys=allowed_divergence_sources)
            if raw_divergence is not None
            else None
        )

    slim_confirmation = slim_confirmation_score_bundle(confirmation_bundle)
    payload["signal_freshness"] = slim_confirmation["signal_freshness"]
    signals_summary["confirmation_score_bundle"] = confirmation_bundle
    signals_summary["signal_freshness"] = slim_confirmation["signal_freshness"]
    decision_source_contexts = {
        key: source_cards.get(key)
        for key in (
            "price_volume",
            "fundamentals",
            "insiders",
            "congress",
            "signals",
            "government_contracts",
            "macro_positioning",
        )
    }
    payload["decision_layer"] = build_ticker_decision_layer(
        symbol,
        confirmation_bundle=confirmation_bundle,
        source_contexts=decision_source_contexts,
        generated_at=str(payload.get("generated_at") or _dt_iso(datetime.now(timezone.utc))),
        freshness_window=f"{max(1, min(int(confirmation_bundle.get('lookback_days') or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365))}d",
    )
    return _ticker_context_bundle_public_payload(payload)


def _build_ticker_context_bundle(
    *,
    request: Request,
    symbol: str,
    side: str,
    limit: int,
    lookback_days: int,
    db: Session,
) -> dict[str, Any]:
    started_at = perf_counter()
    user = current_user(db, request, required=False)
    is_authenticated = user is not None
    viewer_entitlements = current_entitlements(request, db) if is_authenticated else None
    viewer_source_entitlements = _ticker_context_source_entitlements(viewer_entitlements, authenticated=is_authenticated)
    # Build and store the most complete internal evidence once. The response is
    # projected back to the actual viewer tier immediately before returning.
    entitlements = ENTITLEMENTS["admin"]
    source_entitlements = _ticker_context_source_entitlements(entitlements, authenticated=True)
    user_segment = "canonical"
    viewer_segment = _ticker_context_bundle_segment(
        entitlements=viewer_entitlements,
        authenticated=is_authenticated,
        user=user,
    )
    can_view_signal_details = not bool(source_entitlements["signals"]["locked"])
    viewer_can_view_signal_details = not bool(viewer_source_entitlements["signals"]["locked"])
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    bounded_limit = max(1, min(int(limit or 3), 3))
    requested_lookback_days = max(1, min(int(lookback_days or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365))
    effective_window_days = CONFIRMATION_SIGNAL_WINDOW_DAYS
    # Signal details are the only side-sensitive source. Locked viewers share
    # the canonical all-side build because their projection never exposes it.
    cache_side = side if viewer_can_view_signal_details else "all"
    cache_key = _ticker_context_bundle_cache_key(
        normalized_symbol,
        user_segment=user_segment,
        side=cache_side,
        limit=bounded_limit,
        lookback_days=effective_window_days,
    )
    cached = _ticker_context_bundle_cache_get(
        db,
        cache_key,
        symbol=normalized_symbol,
        user_segment=user_segment,
        started_at=started_at,
    )
    if cached is not None:
        return _project_ticker_context_bundle_for_entitlements(
            cached,
            symbol=normalized_symbol,
            source_entitlements=viewer_source_entitlements,
            db=db,
        )

    inflight_state, inflight_leader = _ticker_context_bundle_build_inflight_start(
        cache_key,
        symbol=normalized_symbol,
        user_segment=user_segment,
    )
    if not inflight_leader:
        coalesced = _ticker_context_bundle_build_inflight_wait(
            db,
            cache_key,
            inflight_state,
            symbol=normalized_symbol,
            user_segment=user_segment,
            started_at=started_at,
        )
        if coalesced is not None:
            return _project_ticker_context_bundle_for_entitlements(
                coalesced,
                symbol=normalized_symbol,
                source_entitlements=viewer_source_entitlements,
                db=db,
            )

    build_started_at = perf_counter()
    payload: dict[str, Any] | None = None
    build_slot_acquired = False
    try:
        build_slot_started_at = perf_counter()
        build_slot_acquired = _TICKER_CONTEXT_BUNDLE_BUILD_SEMAPHORE.acquire(
            timeout=_ticker_context_bundle_build_slot_timeout_seconds()
        )
        if not build_slot_acquired:
            logger.warning(
                "ticker_bundle_build_slot_wait_timeout symbol=%s user_segment=%s waited_ms=%.1f",
                normalized_symbol,
                user_segment,
                (perf_counter() - build_slot_started_at) * 1000,
            )
            _TICKER_CONTEXT_BUNDLE_BUILD_SEMAPHORE.acquire()
            build_slot_acquired = True
        build_slot_wait_ms = (perf_counter() - build_slot_started_at) * 1000

        profile_started_at = perf_counter()
        profile_payload = _ticker_profile_response(normalized_symbol, db)
        profile_ms = (perf_counter() - profile_started_at) * 1000
        profile_ticker = profile_payload.get("ticker") if isinstance(profile_payload.get("ticker"), dict) else {}

        quote_started_at = perf_counter()
        quote = _ticker_context_bundle_quote(db, normalized_symbol, profile_ticker)
        quote_ms = (perf_counter() - quote_started_at) * 1000

        rows: list[dict[str, Any]] = []
        signals_ms = 0.0
        if can_view_signal_details:
            signals_started_at = perf_counter()
            items = _query_unified_signals(
                db=db,
                mode="all",
                sort="smart",
                limit=bounded_limit,
                offset=0,
                baseline_days=365,
                congress_recent_days=effective_window_days,
                insider_recent_days=effective_window_days,
                congress_min_baseline_count=CONGRESS_SIGNAL_DEFAULTS["min_baseline_count"],
                insider_min_baseline_count=INSIDER_DEFAULTS["min_baseline_count"],
                congress_multiple=CONGRESS_SIGNAL_DEFAULTS["multiple"],
                insider_multiple=INSIDER_DEFAULTS["multiple"],
                congress_min_amount=CONGRESS_SIGNAL_DEFAULTS["min_amount"],
                insider_min_amount=INSIDER_DEFAULTS["min_amount"],
                min_smart_score=None,
                side=cache_side,
                symbol=normalized_symbol,
            )
            rows = [_public_signal_row(item) for item in items[:bounded_limit]]
            signals_ms = (perf_counter() - signals_started_at) * 1000

        latest_score = next(
            (
                row.get("smart_score")
                for row in sorted(rows, key=lambda row: str(row.get("ts") or ""), reverse=True)
                if isinstance(row.get("smart_score"), (int, float))
            ),
            None,
        )
        source_context_started_at = perf_counter()
        source_contexts = build_ticker_signals_summary_contexts_from_cache(
            normalized_symbol,
            window_days=effective_window_days,
            db=db,
            signal_rows=rows,
            latest_signal_score=latest_score,
        )
        source_contexts = _normalize_ticker_source_contexts(normalized_symbol, source_contexts)
        source_context_ms = (perf_counter() - source_context_started_at) * 1000
        if not can_view_signal_details:
            source_contexts["signals"] = {
                "status": "premium_locked",
                "direction": "neutral",
                "title": "Premium feature",
                "subtitle": "Signal stack unlocks with Premium.",
                "recent_count": 0,
                "latest_score": None,
            }

        confirmation_started_at = perf_counter()
        confirmation_context = _ticker_confirmation_context(db, normalized_symbol)
        confirmation_score_bundle = confirmation_context["confirmation_score_bundle"]
        confirmation_score_bundle = _merge_authorized_signal_context_into_confirmation_bundle(
            confirmation_score_bundle,
            source_contexts.get("signals"),
            source_entitlements,
        )
        confirmation_score_bundle = _mark_institutional_unavailable_in_confirmation_bundle(
            confirmation_score_bundle,
            confirmation_context.get("institutional_activity_summary"),
            source_entitlements,
        )
        # Keep matching and divergence anchored to the canonical, unredacted
        # evidence state. The viewer-specific bundle below is display-only.
        canonical_evidence_bundle = copy.deepcopy(confirmation_score_bundle)
        raw_divergence = build_cross_source_divergence(canonical_evidence_bundle) if cross_source_divergence_enabled() else None
        raw_similar_setups = (
            build_similar_historical_setups(
                db,
                symbol=normalized_symbol,
                confirmation_bundle=canonical_evidence_bundle,
                sector=profile_ticker.get("sector") if isinstance(profile_ticker.get("sector"), str) else None,
            )
            if similar_historical_setups_enabled()
            else None
        )
        confirmation_score_bundle = _redact_locked_ticker_confirmation_sources(
            confirmation_score_bundle,
            source_entitlements,
        )
        if can_view_signal_details:
            allowed_divergence_sources = {
                source_key
                for source_key, entitlement in source_entitlements.items()
                if not bool((entitlement or {}).get("locked"))
            }
            divergence = (
                public_cross_source_divergence(raw_divergence, allowed_source_keys=allowed_divergence_sources)
                if raw_divergence is not None
                else None
            )
            similar_historical_setups = (
                public_similar_historical_setups(raw_similar_setups, include_details=True)
                if raw_similar_setups is not None
                else None
            )
        else:
            # Confirmation/interpretation data is Premium-only. Returning a
            # partial payload would still leak protected labels and metrics.
            divergence = {"access": {"locked": True, "required_plan": "premium"}}
            similar_historical_setups = {"access": {"locked": True, "required_plan": "premium"}}
        confirmation_ms = (perf_counter() - confirmation_started_at) * 1000
        slim_confirmation = slim_confirmation_score_bundle(confirmation_score_bundle)
        signal_freshness = slim_confirmation["signal_freshness"]
        has_canonical_activity = int(slim_confirmation.get("confirmation_source_count") or 0) > 0
        signals_summary = {
            "symbol": normalized_symbol,
            "status": "ok" if rows or has_canonical_activity else "no_data",
            "lookback_days": effective_window_days,
            "effective_window_days": effective_window_days,
            "updated_at": _dt_iso(datetime.now(timezone.utc)),
            "price_volume": source_contexts["price_volume"],
            "fundamentals": source_contexts["fundamentals"],
            "insiders": source_contexts["insiders"],
            "congress": source_contexts["congress"],
            "signals": source_contexts["signals"],
            "government_contracts": source_contexts["government_contracts"],
            "macro_positioning": source_contexts["macro_positioning"],
            "source_entitlements": source_entitlements,
            "confirmation_score_bundle": confirmation_score_bundle,
            "cross_source_divergence": divergence,
            "similar_historical_setups": similar_historical_setups,
            "signal_freshness": signal_freshness,
            "latest_signal_score": latest_score,
            "recent_count": len(rows),
            "recent_signal_count": len(rows),
            "rows": rows,
            "items": rows,
        }
        generated_at = _dt_iso(datetime.now(timezone.utc))
        decision_layer = build_ticker_decision_layer(
            normalized_symbol,
            confirmation_bundle=confirmation_score_bundle,
            source_contexts={
                "price_volume": source_contexts["price_volume"],
                "fundamentals": source_contexts["fundamentals"],
                "insiders": source_contexts["insiders"],
                "congress": source_contexts["congress"],
                "signals": source_contexts["signals"],
                "government_contracts": source_contexts["government_contracts"],
                "macro_positioning": source_contexts["macro_positioning"],
            },
            generated_at=generated_at,
            freshness_window=f"{effective_window_days}d",
        )
        payload = {
            "symbol": normalized_symbol,
            "status": profile_payload.get("status") or signals_summary["status"],
            "bundle_version": _TICKER_CONTEXT_BUNDLE_VERSION,
            "generated_at": generated_at,
            "ticker": profile_ticker,
            "identity": {
                "symbol": normalized_symbol,
                "company_name": profile_ticker.get("name"),
                "exchange": profile_ticker.get("exchange") or profile_ticker.get("exchange_short_name"),
                "sector": profile_ticker.get("sector"),
                "industry": profile_ticker.get("industry"),
                "country": profile_ticker.get("country"),
                "market_cap": quote.get("market_cap") or profile_ticker.get("market_cap"),
            },
            "quote": quote,
            "top_members": profile_payload.get("top_members") if isinstance(profile_payload.get("top_members"), list) else [],
            "trades": profile_payload.get("trades") if isinstance(profile_payload.get("trades"), list) else [],
            "confirmation_score_bundle": confirmation_score_bundle,
            "cross_source_divergence": divergence,
            "similar_historical_setups": similar_historical_setups,
            "options_flow_summary": confirmation_context.get("options_flow_summary"),
            "why_now": profile_payload.get("why_now"),
            "signal_freshness": signal_freshness,
            "technical_indicators": profile_payload.get("technical_indicators"),
            "source_entitlements": source_entitlements,
            "source_cards": {
                "price_volume": source_contexts["price_volume"],
                "fundamentals": source_contexts["fundamentals"],
                "insiders": source_contexts["insiders"],
                "congress": source_contexts["congress"],
                "government_contracts": source_contexts["government_contracts"],
                "macro_positioning": source_contexts["macro_positioning"],
                "signals": source_contexts["signals"],
                "institutional_activity": (confirmation_score_bundle.get("sources") or {}).get("institutional_activity")
                if isinstance(confirmation_score_bundle.get("sources"), dict)
                else None,
                "options_flow": confirmation_context.get("options_flow_summary"),
            },
            "decision_layer": decision_layer,
            "signals_summary": signals_summary,
        }
        payload = _ticker_context_bundle_public_payload(payload)
        _ticker_context_bundle_cache_set(
            db,
            cache_key,
            symbol=normalized_symbol,
            user_segment=user_segment,
            payload=payload,
        )
        build_duration_ms = (perf_counter() - build_started_at) * 1000
        total_duration_ms = (perf_counter() - started_at) * 1000
        # Application INFO logs are not enabled by uvicorn's access-log config.
        # Retain stage evidence for slow builds without increasing normal log volume.
        logger.log(
            logging.WARNING if total_duration_ms >= 2000 else logging.INFO,
            "ticker_bundle_build_duration_ms symbol=%s cache_segment=%s viewer_segment=%s duration_ms=%.1f total_duration_ms=%.1f profile_ms=%.1f quote_ms=%.1f signals_ms=%.1f source_context_ms=%.1f confirmation_ms=%.1f build_slot_wait_ms=%.1f",
            normalized_symbol,
            user_segment,
            viewer_segment,
            build_duration_ms,
            total_duration_ms,
            profile_ms,
            quote_ms,
            signals_ms,
            source_context_ms,
            confirmation_ms,
            build_slot_wait_ms,
        )
        return _project_ticker_context_bundle_for_entitlements(
            payload,
            symbol=normalized_symbol,
            source_entitlements=viewer_source_entitlements,
            db=db,
        )
    finally:
        if build_slot_acquired:
            _TICKER_CONTEXT_BUNDLE_BUILD_SEMAPHORE.release()
        _ticker_context_bundle_build_inflight_finalize(
            cache_key,
            inflight_state,
            leader=inflight_leader,
            payload=payload,
        )


@app.get("/api/tickers/{symbol}/context-bundle")
def ticker_context_bundle(
    request: Request,
    symbol: str,
    side: str = Query("all", pattern="^(all|buy|sell|buy_or_sell|award|inkind|exempt)$"),
    limit: int = Query(3, ge=1, le=3),
    lookback_days: int = Query(30, ge=1, le=365),
    cached_only: bool = Query(False),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_context_bundle")
    if prefetch_response is not None:
        return prefetch_response
    if cached_only is True:
        return _ticker_context_bundle_cached_or_live_response(
            request, db, symbol=symbol, side=side, limit=limit,
            lookback_days=lookback_days, reason="public_render", cached_only=True,
        )
    if _is_inactive_logged_out_api_request(request):
        return _ticker_context_bundle_cached_or_live_response(
            request,
            db,
            symbol=symbol,
            side=side,
            limit=limit,
            lookback_days=lookback_days,
            reason="inactive_or_bot",
        )
    if _is_direct_context_bundle_cached_only_request(request):
        return _ticker_context_bundle_cached_or_live_response(
            request,
            db,
            symbol=symbol,
            side=side,
            limit=limit,
            lookback_days=lookback_days,
            reason="logged_out_direct_api",
        )
    return _build_ticker_context_bundle(
        request=request,
        symbol=symbol,
        side=side,
        limit=limit,
        lookback_days=lookback_days,
        db=db,
    )


def _selected_ticker_identity(db: Session, symbol: str) -> dict | None:
    from app.services import sec_directory, sec_metadata
    if not sec_directory.selected():
        return None
    value = sec_metadata.ticker_metadata(db, [symbol], enqueue=False).get(symbol) or {}
    industry = value.get("industry")
    exchange = value.get("exchange")
    return {"name": value.get("company_name") or symbol,
            "sector": None, "industry": industry, "country": None,
            "exchange": exchange, "exchange_short_name": exchange,
            "classification": value.get("classification"),
            "metadata_source": value.get("source"), "metadata_as_of": value.get("source_as_of"),
            "display_market_chain": " / ".join(v for v in [f"SEC SIC: {industry}" if industry else None, exchange] if v) or None,
            "identity_status": "ok" if industry and exchange else "partial" if value else "unknown"}


def _apply_selected_ticker_identity(payload: dict, db: Session, symbol: str) -> dict:
    selected = _selected_ticker_identity(db, symbol)
    if selected is None:
        return payload
    # Overlay a copy even for persisted legacy context bundles. Quotes, scores,
    # access projection and historical evidence keep their own provenance.
    payload = copy.deepcopy(payload)
    if isinstance(payload.get("ticker"), dict):
        payload["ticker"].update(selected)
    if isinstance(payload.get("identity"), dict):
        payload["identity"].update({**selected, "company_name": selected["name"]})
    return payload


def _ticker_profile_response(symbol: str, db: Session) -> dict:
    started_at = perf_counter()
    sym = normalize_symbol(symbol)
    if not sym:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    cache_key = f"profile:{os.getenv('COMPANY_METADATA_PROVIDER', 'fmp')}:{sym}"
    cached = _ticker_response_cache_get(_TICKER_PROFILE_RESPONSE_CACHE, cache_key)
    if cached is not None:
        _log_ticker_endpoint_payload(symbol=sym, endpoint="profile", payload={**cached, "status": cached.get("status", "ok")}, started_at=started_at)
        logger.info("ticker_profile_timing endpoint=profile symbol=%s duration_ms=%.1f cache_hit=true", sym, (perf_counter() - started_at) * 1000)
        return cached
    payload = _build_ticker_shell_profile(sym, db)
    _log_ticker_endpoint_payload(symbol=sym, endpoint="profile", payload={**payload, "status": payload.get("status", "ok")}, started_at=started_at)
    logger.info("ticker_profile_timing endpoint=profile symbol=%s duration_ms=%.1f cache_hit=false", sym, (perf_counter() - started_at) * 1000)
    return _ticker_response_cache_set(_TICKER_PROFILE_RESPONSE_CACHE, cache_key, payload)


def _shell_text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if cleaned.lower() in {"n/a", "na", "none", "null", "unknown", "-", "--"}:
        return None
    return cleaned


_TICKER_OPTIONAL_IDENTITY_TABLES = (
    "company_profile",
    "company_profiles",
    "company_profile_cache",
    "ticker_profile",
    "ticker_profiles",
    "ticker_profile_cache",
    "ticker_snapshot",
    "ticker_snapshots",
    "ticker_snapshot_cache",
)
_TICKER_OPTIONAL_IDENTITY_COLUMNS_CACHE: dict[tuple[str, str], tuple[str, ...] | None] = {}


def _ticker_shell_meta_row(db: Session, symbol: str) -> TickerMeta | None:
    try:
        return db.execute(
            select(TickerMeta)
            .where(func.upper(TickerMeta.symbol) == symbol)
            .limit(1)
        ).scalar_one_or_none()
    except Exception:
        db.rollback()
        logger.debug("ticker shell ticker_meta lookup failed symbol=%s", symbol, exc_info=True)
        return None


def _ticker_shell_quote_snapshot(db: Session, symbol: str, fundamentals: FundamentalsCache | None) -> dict[str, Any]:
    try:
        quote = db.get(QuoteCache, symbol)
    except Exception:
        db.rollback()
        logger.debug("ticker shell quote lookup failed symbol=%s", symbol, exc_info=True)
        quote = None
    price = float(quote.price) if quote is not None and quote.price is not None else None
    price_as_of = _dt_iso(quote.asof_ts if quote is not None else None)
    if price is None and fundamentals is not None and fundamentals.price is not None:
        price = float(fundamentals.price)
        price_as_of = _dt_iso(fundamentals.fetched_at)
    return {
        "price": price,
        "current_price": price,
        "market_cap": float(fundamentals.market_cap) if fundamentals is not None and fundamentals.market_cap is not None else None,
        "volume": float(fundamentals.volume) if fundamentals is not None and fundamentals.volume is not None else None,
        "avg_volume": float(fundamentals.avg_volume) if fundamentals is not None and fundamentals.avg_volume is not None else None,
        "beta": float(fundamentals.beta) if fundamentals is not None and fundamentals.beta is not None else None,
        "quote_as_of": price_as_of,
        **(public_quote_metadata(persisted_quote_metadata(quote) if quote is not None else {})
           if massive_stocks_selected() else {}),
    }


def _ticker_shell_company_name(
    db: Session,
    symbol: str,
    *,
    security: Security | None,
    meta: TickerMeta | None,
    fundamentals: FundamentalsCache | None,
) -> str:
    selected = _selected_ticker_identity(db, symbol)
    if selected is not None:
        return selected["name"]
    candidates = [
        _shell_text(meta.company_name if meta is not None else None),
        safe_company_identity_candidate(security.name if security is not None else None, symbol),
        _shell_text(fundamentals.company_name if fundamentals is not None else None),
    ]
    for candidate in candidates:
        if candidate and candidate.upper() != symbol:
            return candidate

    event_name, _event_sector = _event_security_fields_for_symbol(db, symbol)
    event_candidate = safe_company_identity_candidate(event_name, symbol)
    if event_candidate and event_candidate.upper() != symbol:
        return event_candidate
    return symbol


def _cached_profile_snapshot_if_available(symbol: str) -> dict[str, Any]:
    normalized = normalize_symbol(symbol)
    if not normalized:
        return {}
    cached = _TICKER_PROFILE_SNAPSHOT_CACHE.get(normalized)
    if not cached:
        return {}
    expires_at, payload = cached
    if expires_at <= time.time():
        _TICKER_PROFILE_SNAPSHOT_CACHE.pop(normalized, None)
        return {}
    return dict(payload)


def _parse_identity_payload(value: object) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str):
        return {}
    try:
        parsed = json.loads(value)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _flatten_identity_payload(row: dict[str, Any]) -> dict[str, Any]:
    flattened = dict(row)
    for key in ("payload_json", "profile_json", "raw_json", "data_json", "payload", "profile", "raw", "data"):
        payload = _parse_identity_payload(row.get(key))
        if not payload:
            continue
        flattened.update({k: v for k, v in payload.items() if k not in flattened or flattened.get(k) in (None, "")})
        for nested_key in ("profile", "company_profile", "companyProfile", "ticker", "data"):
            nested = payload.get(nested_key)
            if isinstance(nested, dict):
                flattened.update({k: v for k, v in nested.items() if k not in flattened or flattened.get(k) in (None, "")})
    return flattened


def _optional_identity_table_columns(db: Session, table_name: str) -> tuple[str, ...] | None:
    cache_key = (db.get_bind().url.render_as_string(hide_password=True), table_name)
    if cache_key in _TICKER_OPTIONAL_IDENTITY_COLUMNS_CACHE:
        return _TICKER_OPTIONAL_IDENTITY_COLUMNS_CACHE[cache_key]
    try:
        inspector = inspect(db.get_bind())
        if not inspector.has_table(table_name):
            _TICKER_OPTIONAL_IDENTITY_COLUMNS_CACHE[cache_key] = None
            return None
        columns = tuple(column["name"] for column in inspector.get_columns(table_name))
    except Exception:
        logger.debug("ticker shell optional identity table inspection failed table=%s", table_name, exc_info=True)
        columns = None
    _TICKER_OPTIONAL_IDENTITY_COLUMNS_CACHE[cache_key] = columns
    return columns


def _quoted_identifier(db: Session, identifier: str) -> str:
    return db.get_bind().dialect.identifier_preparer.quote(identifier)


def _optional_identity_row(db: Session, table_name: str, symbol: str) -> dict[str, Any] | None:
    columns = _optional_identity_table_columns(db, table_name)
    if not columns:
        return None
    symbol_column = next((column for column in columns if column.lower() == "symbol"), None)
    if not symbol_column:
        return None
    order_columns = [
        column
        for column in ("updated_at", "fetched_at", "as_of", "asof_ts", "created_at", "id")
        if column in columns
    ]
    table_sql = _quoted_identifier(db, table_name)
    symbol_sql = _quoted_identifier(db, symbol_column)
    order_sql = ", ".join(f"{_quoted_identifier(db, column)} desc" for column in order_columns)
    sql = f"select * from {table_sql} where upper({symbol_sql}) = :symbol"
    if order_sql:
        sql = f"{sql} order by {order_sql}"
    sql = f"{sql} limit 1"
    try:
        row = db.execute(text(sql), {"symbol": symbol}).mappings().first()
    except Exception:
        db.rollback()
        logger.debug("ticker shell optional identity lookup failed table=%s symbol=%s", table_name, symbol, exc_info=True)
        return None
    return _flatten_identity_payload(dict(row)) if row is not None else None


def _ticker_content_profile_identity_row(db: Session, symbol: str) -> dict[str, Any] | None:
    try:
        row = db.execute(
            select(TickerContentCache)
            .where(func.upper(TickerContentCache.symbol) == symbol)
            .where(TickerContentCache.status == "ok")
            .where(TickerContentCache.content_type.in_(("profile", "ticker_profile", "company_profile")))
            .order_by(TickerContentCache.fetched_at.desc(), TickerContentCache.id.desc())
            .limit(1)
        ).scalar_one_or_none()
    except Exception:
        db.rollback()
        logger.debug("ticker shell ticker_content profile lookup failed symbol=%s", symbol, exc_info=True)
        return None
    if row is None:
        return None
    payload = _parse_identity_payload(row.payload_json)
    return _flatten_identity_payload(payload)


def _identity_value(source: dict[str, Any] | None, *keys: str) -> object:
    if not source:
        return None
    for key in keys:
        if key in source:
            return source.get(key)
    lower = {str(k).lower(): v for k, v in source.items()}
    for key in keys:
        value = lower.get(key.lower())
        if value is not None:
            return value
    return None


def _ticker_identity_field(*candidates: tuple[object, str]) -> tuple[str | None, str | None]:
    for value, source in candidates:
        cleaned = _shell_text(value)
        if cleaned:
            return cleaned, source
    return None, None


def _ticker_shell_identity_fields(
    *,
    db: Session,
    symbol: str,
    security: Security | None,
    meta: TickerMeta | None,
    fundamentals: FundamentalsCache | None,
    profile_snapshot: dict[str, Any],
) -> dict[str, str | None]:
    selected = _selected_ticker_identity(db, symbol)
    if selected is not None:
        return {**selected, "sector_source": None, "country_source": None,
                "industry_source": "SEC SIC" if selected["industry"] else None,
                "exchange_source": selected["metadata_source"],
                "exchange_short_name_source": selected["metadata_source"]}
    optional_sources = [
        (table_name, row)
        for table_name in _TICKER_OPTIONAL_IDENTITY_TABLES
        for row in [_optional_identity_row(db, table_name, symbol)]
        if row
    ]
    ticker_content_profile = _ticker_content_profile_identity_row(db, symbol)

    def optional_candidates(*keys: str) -> list[tuple[object, str]]:
        return [
            (_identity_value(source, *keys), table_name)
            for table_name, source in optional_sources
        ]

    sector, sector_source = _ticker_identity_field(
        (meta.sector if meta is not None else None, "ticker_meta"),
        (profile_snapshot.get("sector"), "profile_cache"),
        *optional_candidates("sector", "sectorName", "gicsSector", "companySector"),
        (fundamentals.sector if fundamentals is not None else None, "fundamentals_cache"),
        (_identity_value(ticker_content_profile, "sector", "sectorName", "gicsSector", "companySector"), "ticker_content_profile"),
        (security.sector if security is not None else None, "security_master"),
    )
    industry, industry_source = _ticker_identity_field(
        (meta.industry if meta is not None else None, "ticker_meta"),
        (profile_snapshot.get("industry"), "profile_cache"),
        (profile_snapshot.get("sicDescription"), "profile_cache"),
        (profile_snapshot.get("sic_description"), "profile_cache"),
        *optional_candidates("industry", "industryName", "gicsIndustry", "sicDescription", "sic_description"),
        (fundamentals.industry if fundamentals is not None else None, "fundamentals_cache"),
        (_identity_value(ticker_content_profile, "industry", "industryName", "gicsIndustry", "sicDescription", "sic_description"), "ticker_content_profile"),
    )
    country, country_source = _ticker_identity_field(
        (meta.country if meta is not None else None, "ticker_meta"),
        (profile_snapshot.get("country"), "profile_cache"),
        *optional_candidates("country", "countryCode", "country_code"),
        (fundamentals.country if fundamentals is not None else None, "fundamentals_cache"),
        (_identity_value(ticker_content_profile, "country", "countryCode", "country_code"), "ticker_content_profile"),
    )
    exchange_short_name, exchange_short_name_source = _ticker_identity_field(
        (meta.exchange if meta is not None else None, "ticker_meta"),
        (profile_snapshot.get("exchangeShortName"), "profile_cache"),
        *optional_candidates("exchange_short_name", "exchangeShortName", "exchangeShort", "exchange"),
        (fundamentals.exchange if fundamentals is not None else None, "fundamentals_cache"),
        (_identity_value(ticker_content_profile, "exchange_short_name", "exchangeShortName", "exchangeShort", "exchange"), "ticker_content_profile"),
    )
    exchange, exchange_source = _ticker_identity_field(
        (meta.exchange if meta is not None else None, "ticker_meta"),
        (profile_snapshot.get("exchangeShortName"), "profile_cache"),
        (profile_snapshot.get("exchange"), "profile_cache"),
        (profile_snapshot.get("stockExchange"), "profile_cache"),
        *optional_candidates("exchange", "exchange_short_name", "exchangeShortName", "stockExchange", "stock_exchange"),
        (fundamentals.exchange if fundamentals is not None else None, "fundamentals_cache"),
        (_identity_value(ticker_content_profile, "exchange", "exchange_short_name", "exchangeShortName", "stockExchange", "stock_exchange"), "ticker_content_profile"),
    )
    exchange_short_name = exchange_short_name or exchange
    exchange = exchange or exchange_short_name
    display_market_chain = " / ".join(value for value in (sector, industry, country, exchange_short_name or exchange) if value)
    return {
        "sector": sector,
        "industry": industry,
        "country": country,
        "exchange": exchange,
        "exchange_short_name": exchange_short_name,
        "display_market_chain": display_market_chain or None,
        "sector_source": sector_source,
        "industry_source": industry_source,
        "country_source": country_source,
        "exchange_source": exchange_source,
        "exchange_short_name_source": exchange_short_name_source,
    }


_OPTION_CONTRACT_SYMBOL_RE = re.compile(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$")
_STANDARD_LISTED_TICKER_RE = re.compile(r"^[A-Z]{1,6}(?:[./-][A-Z])?$")
_ETF_PROFILE_NAME_RE = re.compile(
    r"\b(etf|exchange[-\s]+traded fund|mutual fund|index fund|closed[-\s]+end fund)\b",
    re.IGNORECASE,
)

_TICKER_HEADER_EQUITY_ASSET_VALUES = {
    "common_equity",
    "common_stock",
    "common_shares",
    "equity",
    "equities",
    "ordinary_shares",
    "public_equity",
    "public_stock",
    "share",
    "shares",
    "stock",
    "stocks",
}
_TICKER_HEADER_ETF_ASSET_VALUES = {
    "closed_end_fund",
    "etf",
    "etf_fund",
    "exchange_traded_fund",
    "fund",
    "index_fund",
    "mutual_fund",
}
_TICKER_HEADER_OPTION_ASSET_VALUES = {
    "option",
    "options",
    "stock_option",
    "stock_options",
}


def _ticker_asset_value_token(value: object) -> str | None:
    cleaned = _shell_text(value)
    if not cleaned:
        return None
    token = re.sub(r"[^a-z0-9]+", "_", cleaned.lower()).strip("_")
    return token or None


def _ticker_header_asset_label_from_value(value: object) -> str | None:
    token = _ticker_asset_value_token(value)
    if not token:
        return None
    if token in _TICKER_HEADER_OPTION_ASSET_VALUES or "option" in token:
        return "OPTION"
    if (
        token in _TICKER_HEADER_ETF_ASSET_VALUES
        or "exchange_traded_fund" in token
        or token.endswith("_etf")
        or "_etf_" in f"_{token}_"
    ):
        return "ETF"
    if (
        token in _TICKER_HEADER_EQUITY_ASSET_VALUES
        or "common_stock" in token
        or "common_equity" in token
        or token.endswith("_stock")
        or token.endswith("_equity")
    ):
        return "STOCK"
    return None


def _ticker_profile_bool(source: dict[str, Any] | None, *keys: str) -> bool:
    value = _identity_value(source, *keys)
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return False


def _ticker_profile_source_exists(source: dict[str, Any] | None) -> bool:
    if not source:
        return False
    return any(
        _shell_text(_identity_value(source, *keys))
        for keys in (
            ("company_name", "companyName", "name"),
            ("exchange", "exchangeShortName", "stockExchange"),
            ("sector", "industry", "country"),
        )
    )


def _ticker_header_asset_label_from_profile_source(source: dict[str, Any] | None) -> str | None:
    if not source:
        return None
    if _ticker_profile_bool(source, "isEtf", "isETF", "is_etf", "etf", "isFund", "is_fund"):
        return "ETF"
    for keys in (
        ("asset_class", "assetClass"),
        ("asset_type", "assetType"),
        ("security_type", "securityType"),
        ("instrument_type", "instrumentType"),
        ("quoteType", "quote_type"),
        ("type",),
    ):
        label = _ticker_header_asset_label_from_value(_identity_value(source, *keys))
        if label:
            return label
    for keys in (("company_name", "companyName", "name"),):
        name = _shell_text(_identity_value(source, *keys))
        if name and _ETF_PROFILE_NAME_RE.search(name):
            return "ETF"
    return None


def _is_option_contract_symbol(symbol: str | None) -> bool:
    return bool(symbol and _OPTION_CONTRACT_SYMBOL_RE.match(symbol))


def _is_standard_listed_ticker(symbol: str | None) -> bool:
    return bool(symbol and not symbol.startswith("^") and _STANDARD_LISTED_TICKER_RE.match(symbol))


def _ticker_fundamentals_identity_source(fundamentals: FundamentalsCache | None) -> dict[str, Any] | None:
    if fundamentals is None:
        return None
    return {
        "company_name": fundamentals.company_name,
        "exchange": fundamentals.exchange,
        "sector": fundamentals.sector,
        "industry": fundamentals.industry,
        "country": fundamentals.country,
    }


def _resolve_ticker_header_asset_class(
    db: Session,
    symbol: str,
    *,
    security: Security | None = None,
    metadata: dict[str, Any] | None = None,
    profile_snapshot: dict[str, Any] | None = None,
    fundamentals: FundamentalsCache | None = None,
) -> str:
    sym = normalize_symbol(symbol) or ""
    option_symbol = _is_option_contract_symbol(sym)
    security_label = _ticker_header_asset_label_from_value(security.asset_class if security is not None else None)
    if security_label == "OPTION" and option_symbol:
        return "OPTION"

    profile_sources = [
        profile_snapshot or {},
        metadata or {},
        _ticker_fundamentals_identity_source(fundamentals),
        _ticker_content_profile_identity_row(db, sym),
        *(
            _optional_identity_row(db, table_name, sym)
            for table_name in _TICKER_OPTIONAL_IDENTITY_TABLES
        ),
    ]
    profile_label = next(
        (
            label
            for source in profile_sources
            for label in [_ticker_header_asset_label_from_profile_source(source)]
            if label and (label != "OPTION" or option_symbol)
        ),
        None,
    )
    if profile_label == "ETF":
        return "ETF"
    if security_label == "ETF":
        return "ETF"
    if security_label == "STOCK":
        return "STOCK"
    if profile_label == "STOCK":
        return "STOCK"

    if option_symbol:
        return "OPTION"
    if _is_standard_listed_ticker(sym):
        return "STOCK"
    return "SECURITY"


def _enqueue_ticker_identity_enrichment_if_sparse(
    symbol: str,
    *,
    sector: str | None,
    industry: str | None,
    country: str | None,
) -> None:
    if sector or industry or country:
        return
    for job_type in ("ticker_meta", "profile"):
        try:
            enqueue_data_enrichment_job(
                job_type=job_type,
                symbol=symbol,
                source="ticker_profile_shell",
                reason="missing_profile_identity",
                priority=35,
                max_attempts=3,
            )
        except Exception:
            logger.debug("ticker identity enrichment enqueue failed symbol=%s job_type=%s", symbol, job_type, exc_info=True)


def _ticker_identity_status(
    *,
    symbol: str,
    name: str,
    exchange: str | None,
    sector: str | None,
    industry: str | None,
    country: str | None,
    security: Security | None,
    quote_available: bool,
) -> str:
    has_name = bool(name and name.upper() != symbol)
    if has_name and exchange and (sector or industry or country):
        return "ok"
    if has_name or exchange or sector or industry or country or security is not None:
        return "partial"
    if quote_available:
        return "loading"
    return "unknown"


def _build_ticker_shell_profile(symbol: str, db: Session) -> dict:
    sym = normalize_symbol(symbol)
    if not sym:
        raise LookupError("Ticker not found")

    security = db.execute(
        select(Security).where(func.upper(Security.symbol) == sym).limit(1)
    ).scalar_one_or_none()
    meta = _ticker_shell_meta_row(db, sym)
    fundamentals = _latest_fundamentals_row(db, sym)
    profile_snapshot = _cached_profile_snapshot_if_available(sym)
    quote_snapshot = _ticker_shell_quote_snapshot(db, sym, fundamentals)
    limited_history_metadata = _ticker_limited_history_metadata(db, sym)
    ticker_name = _ticker_shell_company_name(db, sym, security=security, meta=meta, fundamentals=fundamentals)
    identity_fields = _ticker_shell_identity_fields(
        db=db,
        symbol=sym,
        security=security,
        meta=meta,
        fundamentals=fundamentals,
        profile_snapshot=profile_snapshot,
    )
    sector = identity_fields["sector"]
    industry = identity_fields["industry"]
    country = identity_fields["country"]
    exchange = identity_fields["exchange"]
    exchange_short_name = identity_fields["exchange_short_name"]
    asset_class = _resolve_ticker_header_asset_class(
        db,
        sym,
        security=security,
        metadata={
            "company_name": ticker_name,
            "sector": sector,
            "industry": industry,
            "country": country,
            "exchange": exchange,
            "exchange_short_name": exchange_short_name,
        },
        profile_snapshot=profile_snapshot,
        fundamentals=fundamentals,
    )
    _enqueue_ticker_identity_enrichment_if_sparse(sym, sector=sector, industry=industry, country=country)
    metadata_available = bool(ticker_name and ticker_name != sym) or bool(exchange or sector or industry or country)
    quote_available = quote_snapshot["current_price"] is not None
    identity_status = _ticker_identity_status(
        symbol=sym,
        name=ticker_name,
        exchange=exchange,
        sector=sector,
        industry=industry,
        country=country,
        security=security,
        quote_available=quote_available,
    )
    status = "ok" if metadata_available or quote_available or security is not None else "partial"
    logger.info(
        "ticker_identity_response symbol=%s has_name=%s has_sector=%s has_industry=%s sector_source=%s industry_source=%s",
        sym,
        bool(ticker_name and ticker_name.upper() != sym),
        bool(sector),
        bool(industry),
        identity_fields["sector_source"],
        identity_fields["industry_source"],
    )

    return {
        "status": status,
        "ticker": {
            "symbol": sym,
            "name": ticker_name,
            "asset_class": asset_class,
            "sector": sector,
            "industry": industry,
            "country": country,
            "exchange": exchange,
            "exchange_short_name": exchange_short_name,
            "display_market_chain": identity_fields["display_market_chain"],
            "classification": identity_fields.get("classification"),
            "metadata_source": identity_fields.get("metadata_source"),
            "metadata_as_of": identity_fields.get("metadata_as_of"),
            **quote_snapshot,
            **limited_history_metadata,
            "profile_status": status,
            "metadata_status": "available" if metadata_available else "loading",
            "quote_status": "available" if quote_available else "loading",
            "identity_status": identity_status,
        },
        "top_members": [],
        "trades": [],
        "confirmation_score_bundle": None,
        "options_flow_summary": None,
        "why_now": None,
        "signal_freshness": None,
        "technical_indicators": None,
    }


@app.get("/api/tickers/{symbol}/hydration-status")
def ticker_hydration_status_endpoint(symbol: str, db: Session = Depends(get_db)):
    return ticker_hydration_status(db, symbol)


@app.post("/api/tickers/{symbol}/hydration-request")
def ticker_hydration_request_endpoint(
    symbol: str,
    reason: str = Query("ticker_page_view"),
    priority: int = Query(25, ge=1, le=200),
    live: bool = Query(False),
    db: Session = Depends(get_db),
):
    return request_ticker_hydration(db, symbol, reason=reason, priority=priority, live=live)


def _dt_iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _latest_fundamentals_row(db: Session, symbol: str) -> FundamentalsCache | None:
    try:
        return db.execute(
            select(FundamentalsCache)
            .where(FundamentalsCache.symbol == symbol)
            .where(FundamentalsCache.provider == selected_fundamentals_provider())
            .where(FundamentalsCache.status == "ok")
            .order_by(FundamentalsCache.fetched_at.desc())
            .limit(1)
        ).scalar_one_or_none()
    except Exception:
        db.rollback()
        logger.debug("ticker shell fundamentals lookup failed symbol=%s", symbol, exc_info=True)
        return None


def _ticker_debug_profile_status(db: Session, symbol: str) -> dict[str, Any]:
    security = db.execute(
        select(Security).where(func.upper(Security.symbol) == symbol).limit(1)
    ).scalar_one_or_none()
    meta = db.execute(
        select(TickerMeta).where(func.upper(TickerMeta.symbol) == symbol).limit(1)
    ).scalar_one_or_none()
    return {
        "security_row": security is not None,
        "ticker_meta_row": meta is not None,
        "company_name": (security.name if security is not None else None) or (meta.company_name if meta is not None else None),
        "exchange": meta.exchange if meta is not None else None,
        "ticker_meta_updated_at": _dt_iso(meta.updated_at if meta is not None else None),
    }


def _ticker_debug_quote_fundamentals_status(db: Session, symbol: str) -> dict[str, Any]:
    quote = db.get(QuoteCache, symbol)
    fundamentals = _latest_fundamentals_row(db, symbol)
    return {
        "quote": {
            "present": quote is not None,
            "price_present": quote is not None and quote.price is not None,
            "as_of": _dt_iso(quote.asof_ts if quote is not None else None),
        },
        "fundamentals": {
            "present": fundamentals is not None,
            "status": fundamentals.status if fundamentals is not None else None,
            "fetched_at": _dt_iso(fundamentals.fetched_at if fundamentals is not None else None),
            "price_present": fundamentals is not None and fundamentals.price is not None,
            "volume_present": fundamentals is not None and fundamentals.volume is not None,
            "market_cap_present": fundamentals is not None and fundamentals.market_cap is not None,
        },
    }


def _ticker_debug_technical_status(db: Session, symbol: str) -> dict[str, Any]:
    today = date.today()
    start_90d = (today - timedelta(days=89)).isoformat()
    rows = db.execute(
        select(PriceCache.date, PriceCache.close, PriceCache.volume, PriceCache.day_volume)
        .where(PriceCache.symbol == symbol)
        .where(PriceCache.date >= start_90d)
        .order_by(PriceCache.date.desc())
    ).all()
    price_points = len(rows)
    volume_points = sum(1 for row in rows if row.volume is not None or row.day_volume is not None)
    return {
        "price_points_90d": price_points,
        "volume_points_90d": volume_points,
        "latest_price_date": str(rows[0].date) if rows else None,
        "has_price_volume_inputs": price_points >= 35 and volume_points > 0,
        "price_volume": _ticker_price_volume_summary(db, symbol),
    }


def _ticker_debug_financials_status(db: Session, symbol: str) -> dict[str, Any]:
    from app.services import sec_financial_statements
    from app.services.provider_usage import fmp_provider_disabled
    missing = {"present": False, "sections_present": [], "status": None, "fetched_at": None}
    if sec_financial_statements.selected():
        payload = sec_financial_statements.cached_payload(db, symbol)
        if payload is None:
            return missing
        from app.models import InsightsSnapshot
        row = db.get(InsightsSnapshot, f'sec-financials:{symbol}:v1')
        status = payload.get('status')
    elif fmp_provider_disabled():
        return missing
    else:
        row = db.get(TickerFinancialsCache, symbol)
        if row is None:
            return missing
        status = row.status
        try:
            payload = json.loads(row.payload_json or "{}")
        except Exception:
            payload = {}
    sections = payload.get("sections") if isinstance(payload, dict) else {}
    sections_present = []
    if isinstance(sections, dict):
        sections_present = [
            str(key)
            for key, value in sections.items()
            if str(value or "").lower() in {"ok", "partial", "limited"}
        ]
    return {
        "present": True,
        "status": status,
        "fetched_at": _dt_iso(row.fetched_at),
        "sections_present": sections_present,
    }


def _ticker_debug_recent_jobs(db: Session, symbol: str) -> list[dict[str, Any]]:
    rows = db.execute(
        select(DataEnrichmentJob)
        .where(func.upper(DataEnrichmentJob.symbol) == symbol)
        .order_by(DataEnrichmentJob.updated_at.desc(), DataEnrichmentJob.id.desc())
        .limit(30)
    ).scalars().all()
    return [
        {
            "job_type": row.job_type,
            "status": row.status,
            "reason": row.reason,
            "error": row.error,
            "source": row.source,
            "created_at": _dt_iso(row.created_at),
            "updated_at": _dt_iso(row.updated_at),
        }
        for row in rows
    ]


@app.get("/api/admin/ticker-debug/{symbol}")
def admin_ticker_debug(symbol: str, request: Request, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    hydration = ticker_hydration_status(db, normalized_symbol)
    return {
        "normalized_symbol": normalized_symbol,
        "ticker_profile_cache": _ticker_debug_profile_status(db, normalized_symbol),
        "quote_fundamentals_status": _ticker_debug_quote_fundamentals_status(db, normalized_symbol),
        "technical_price_volume_input_status": _ticker_debug_technical_status(db, normalized_symbol),
        "news_cache": ticker_content_cache_summary(db, "news", normalized_symbol),
        "press_releases_cache": ticker_content_cache_summary(db, "press_releases", normalized_symbol),
        "sec_filings_cache": ticker_content_cache_summary(db, "sec_filings", normalized_symbol),
        "financials_cache": _ticker_debug_financials_status(db, normalized_symbol),
        "hydration_status": {
            "should_request_hydration": hydration.get("should_request_hydration"),
            "missing_sections": hydration.get("missing_sections"),
            "queued_jobs_by_type": hydration.get("queued_jobs_by_type") or hydration.get("jobs_enqueued_by_type") or {},
            "queued_jobs": hydration.get("queued_jobs"),
            "critical": hydration.get("critical"),
            "optional": hydration.get("optional"),
        },
        "recent_enrichment_jobs": _ticker_debug_recent_jobs(db, normalized_symbol),
    }


@app.get("/api/admin/ticker-debug/{symbol}/fundamentals-source")
def admin_ticker_fundamentals_source_debug(symbol: str, request: Request, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    return fundamentals_source_diagnostics(normalized_symbol)


def _ticker_content_debug_payload(
    db: Session,
    content_type: str,
    symbol: str,
    *,
    limit: int,
    from_date: str | None = None,
    to_date: str | None = None,
) -> dict[str, Any]:
    cached = db_ticker_content_cache_get(
        content_type,
        symbol,
        page=0,
        limit=limit,
        from_date=from_date,
        to_date=to_date,
        session=db,
    )
    if cached is None:
        return {"items": [], "status": "no_data", "item_count": 0, "page": 0, "limit": limit, "has_next": False}
    return _normalize_ticker_items_payload(cached)


def _ticker_debug_cik_mapping(db: Session, symbol: str) -> dict[str, Any]:
    rows = db.execute(
        select(Event)
        .where(Event.symbol.is_not(None))
        .where(func.upper(Event.symbol) == symbol)
        .order_by(func.coalesce(Event.event_date, Event.ts).desc(), Event.id.desc())
        .limit(100)
    ).scalars().all()
    ciks: set[str] = set()
    for event in rows:
        try:
            payload = json.loads(event.payload_json or "{}")
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            continue
        cik = _event_payload_cik(payload)
        if cik:
            ciks.add(cik)
    names = get_cik_meta(db, sorted(ciks), allow_refresh=False) if ciks else {}
    return {
        "ciks": sorted(ciks),
        "names": names,
    }


@app.get("/api/admin/ticker-content-debug/{symbol}")
def admin_ticker_content_debug(symbol: str, request: Request, db: Session = Depends(get_db)):
    require_admin_user(db, request)
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    today = date.today()
    default_from = (today - timedelta(days=365)).isoformat()
    default_to = today.isoformat()
    news_payload = _ticker_content_debug_payload(db, "news", normalized_symbol, limit=20)
    press_payload = _ticker_content_debug_payload(db, "press_releases", normalized_symbol, limit=20)
    sec_payload = _ticker_content_debug_payload(
        db,
        "sec_filings",
        normalized_symbol,
        limit=100,
        from_date=default_from,
        to_date=default_to,
    )

    return {
        "normalized_symbol": normalized_symbol,
        "news": {
            "cache": ticker_content_cache_summary(db, "news", normalized_symbol),
            "endpoint_item_count": int(news_payload.get("item_count") or 0),
            "endpoint_status": news_payload.get("status"),
        },
        "sec_filings": {
            "cache": ticker_content_cache_summary(db, "sec_filings", normalized_symbol),
            "endpoint_item_count": int(sec_payload.get("item_count") or 0),
            "endpoint_status": sec_payload.get("status"),
        },
        "press_releases": {
            "cache": ticker_content_cache_summary(db, "press_releases", normalized_symbol),
            "endpoint_item_count": int(press_payload.get("item_count") or 0),
            "endpoint_status": press_payload.get("status"),
        },
        "recent_jobs": _ticker_debug_recent_jobs(db, normalized_symbol),
        "cik_mapping": _ticker_debug_cik_mapping(db, normalized_symbol),
    }


def _iso_utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _normalized_section_status(status: Any, *, has_items: bool = False) -> str:
    raw = str(status or "").strip().lower()
    if raw in {"ok", "partial", "limited", "unavailable", "loading", "no_data", "stale", "updating"}:
        return raw
    if raw in {"empty", "no-data"}:
        return "no_data"
    if raw in {"warming", "pending"}:
        return "loading"
    return "ok" if has_items else "no_data"


def _public_ticker_payload(payload: dict[str, Any]) -> dict[str, Any]:
    cleaned = dict(payload)
    for key in ("cache_status", "cache_age_seconds", "stale", "reason", "data", "unavailable"):
        cleaned.pop(key, None)
    return cleaned


def _normalize_ticker_items_payload(payload: dict[str, Any], *, window_days: int | None = None) -> dict[str, Any]:
    cleaned = _public_ticker_payload(payload)
    items = cleaned.get("items")
    if not isinstance(items, list):
        items = []
    status = _normalized_section_status(cleaned.get("status"), has_items=bool(items))
    cleaned["items"] = items
    cleaned["status"] = status
    cleaned["item_count"] = len(items)
    cleaned["updated_at"] = cleaned.get("updated_at") or cleaned.get("updatedAt") or _iso_utc_now()
    if window_days is not None:
        cleaned["window_days"] = window_days
    return cleaned


def _financial_sections_present(payload: dict[str, Any]) -> list[str]:
    subsections = payload.get("subsections")
    if isinstance(subsections, dict):
        present = [
            str(section)
            for section, detail in subsections.items()
            if isinstance(detail, dict) and detail.get("status") in {"ok", "limited", "partial"}
        ]
        if present:
            return present
    sections = payload.get("sections")
    if isinstance(sections, dict):
        return [
            str(section)
            for section, status in sections.items()
            if str(status or "").lower() in {"ok", "limited", "partial"}
        ]
    return []


def _normalize_ticker_financials_payload(payload: dict[str, Any]) -> dict[str, Any]:
    cleaned = _public_ticker_payload(payload)
    legacy_section_statuses = cleaned.get("sections") if isinstance(cleaned.get("sections"), dict) else {}
    sections_present = _financial_sections_present(cleaned)
    cleaned["sections_present"] = sections_present
    cleaned["updated_at"] = cleaned.get("updated_at") or cleaned.get("updatedAt") or _iso_utc_now()
    if "updatedAt" not in cleaned:
        cleaned["updatedAt"] = cleaned["updated_at"]
    cleaned["status"] = _normalized_section_status(cleaned.get("status"), has_items=bool(sections_present))
    if sections_present and cleaned["status"] in {"unavailable", "no_data"}:
        cleaned["status"] = "partial"
    if cleaned["status"] == "unavailable" and not sections_present:
        cleaned["status"] = "no_data" if cleaned.get("message") == "Financial data is not available for this ticker yet." else "unavailable"
    subsections = cleaned.get("subsections") if isinstance(cleaned.get("subsections"), dict) else {}
    summary = cleaned.get("summary") if isinstance(cleaned.get("summary"), dict) else {}
    income_subsection = subsections.get("income") if isinstance(subsections.get("income"), dict) else {}
    cash_flow_subsection = subsections.get("cash_flow") if isinstance(subsections.get("cash_flow"), dict) else {}
    earnings_subsection = subsections.get("earnings") if isinstance(subsections.get("earnings"), dict) else {}
    estimates_subsection = subsections.get("analyst_estimates") if isinstance(subsections.get("analyst_estimates"), dict) else {}
    valuation_subsection = subsections.get("valuation") if isinstance(subsections.get("valuation"), dict) else {}
    health_subsection = subsections.get("health") if isinstance(subsections.get("health"), dict) else {}
    valuation_data = valuation_subsection.get("data") if isinstance(valuation_subsection.get("data"), dict) else {}
    valuation_metrics = cleaned.get("valuation_metrics") if isinstance(cleaned.get("valuation_metrics"), dict) else None
    if valuation_metrics is None and isinstance(valuation_data.get("valuation_metrics"), dict):
        valuation_metrics = valuation_data.get("valuation_metrics")
    if valuation_metrics is None:
        forward_pe_source = summary.get("forwardPESource") if summary.get("forwardPESource") is not None else valuation_data.get("forwardPESource")
        raw_forward_pe = summary.get("forwardPE") if summary.get("forwardPE") is not None else valuation_data.get("forwardPE")
        forward_pe = raw_forward_pe if forward_pe_source in {"price_over_estimated_eps", "implied_from_forward_peg"} else None
        forward_peg = summary.get("forwardPEG") if summary.get("forwardPEG") is not None else valuation_data.get("forwardPEG")
        expected_growth = (
            summary.get("expectedEpsGrowthRatePercent")
            if summary.get("expectedEpsGrowthRatePercent") is not None
            else valuation_data.get("expectedEpsGrowthRatePercent")
        )
        valuation_metrics = {
            "forward_pe": forward_pe,
            "forward_pe_source": forward_pe_source,
            "forward_peg": forward_peg,
            "expected_eps_growth_rate_percent": expected_growth,
            "as_of": valuation_data.get("as_of"),
            "status": "ok" if any(value is not None for value in (forward_pe, forward_peg, expected_growth)) else "unavailable",
        }
    if valuation_metrics.get("forward_pe_source") not in {"price_over_estimated_eps", "implied_from_forward_peg"}:
        valuation_metrics = {**valuation_metrics, "forward_pe": None, "forward_pe_source": None}
    valuation_metrics["status"] = (
        "ok"
        if any(
            valuation_metrics.get(key) is not None
            for key in ("forward_pe", "forward_peg", "expected_eps_growth_rate_percent")
        )
        else "unavailable"
    )
    cleaned["valuation_metrics"] = valuation_metrics
    summary["forwardPE"] = valuation_metrics.get("forward_pe")
    summary["forwardPESource"] = valuation_metrics.get("forward_pe_source")
    summary["forwardPEG"] = valuation_metrics.get("forward_peg")
    summary["expectedEpsGrowthRatePercent"] = valuation_metrics.get("expected_eps_growth_rate_percent")
    cleaned["summary"] = summary
    cleaned["section_statuses"] = legacy_section_statuses
    cleaned["sections"] = {
        "income": income_subsection.get("data") or {
            "annual": cleaned.get("annual") if isinstance(cleaned.get("annual"), list) else [],
            "quarterly": cleaned.get("quarterly") if isinstance(cleaned.get("quarterly"), list) else [],
        },
        "cash_flow": cash_flow_subsection.get("data") or {"annual": [], "quarterly": []},
        "earnings": earnings_subsection.get("data") or (
            cleaned.get("earnings") if isinstance(cleaned.get("earnings"), list) else []
        ),
        "analyst_estimates": estimates_subsection.get("data") or (
            cleaned.get("forecasts") if isinstance(cleaned.get("forecasts"), dict) else {"nextQuarter": None, "nextFiscalYear": None}
        ),
        "valuation": valuation_data or {
            "trailingPE": summary.get("trailingPE"),
            "forwardPE": valuation_metrics.get("forward_pe"),
            "forwardPESource": valuation_metrics.get("forward_pe_source"),
            "forwardPEG": valuation_metrics.get("forward_peg"),
            "expectedEpsGrowthRatePercent": valuation_metrics.get("expected_eps_growth_rate_percent"),
            "valuation_metrics": valuation_metrics,
            **valuation_metrics,
        },
        "health": health_subsection.get("data") or (
            cleaned.get("health") if isinstance(cleaned.get("health"), dict) else {}
        ),
    }
    return cleaned


def _normalize_ticker_chart_payload(payload: dict[str, Any], *, requested_days: int) -> dict[str, Any]:
    cleaned = _public_ticker_payload(payload)
    prices = cleaned.get("prices")
    if not isinstance(prices, list):
        prices = []
    cleaned["prices"] = prices
    cleaned["points"] = cleaned.get("points") if isinstance(cleaned.get("points"), list) else prices
    cleaned["point_count"] = len(cleaned["points"])
    cleaned["requested_days"] = requested_days
    cleaned["updated_at"] = cleaned.get("updated_at") or cleaned.get("updatedAt") or _iso_utc_now()
    cleaned["status"] = _normalized_section_status(cleaned.get("status"), has_items=cleaned["point_count"] > 0)
    return cleaned


def _log_ticker_endpoint_payload(
    *,
    symbol: str,
    endpoint: str,
    payload: dict[str, Any],
    started_at: float,
) -> None:
    keys_present = sorted(str(key) for key, value in payload.items() if value not in (None, [], {}))
    sections_present = payload.get("sections_present")
    if not isinstance(sections_present, list):
        sections = payload.get("sections")
        if isinstance(sections, dict):
            sections_present = [
                str(key)
                for key, value in sections.items()
                if str(value or "").lower() in {"ok", "partial", "limited"}
            ]
        else:
            sections_present = []
    item_count = payload.get("item_count")
    if item_count is None:
        item_count = payload.get("point_count")
    if item_count is None:
        items = payload.get("items")
        item_count = len(items) if isinstance(items, list) else None
    first_item_keys: list[str] = []
    items = payload.get("items")
    if isinstance(items, list) and items and isinstance(items[0], dict):
        first_item_keys = sorted(str(key) for key in items[0].keys())
    context = get_request_context() or {}
    db_query_count = context.get("db_query_count")
    db_checkout_count = context.get("db_checkout_count")
    db_checkout_slow_count = context.get("db_checkout_slow_count")
    logger.info(
        "ticker_content_payload symbol=%s endpoint=%s status=%s item_count=%s keys_present=%s first_item_keys=%s window_days=%s updated_at=%s duration_ms=%.1f sections_present=%s db_query_count=%s db_checkout_count=%s db_checkout_slow_count=%s",
        symbol,
        endpoint,
        payload.get("status"),
        item_count,
        keys_present,
        first_item_keys,
        payload.get("window_days"),
        payload.get("updated_at") or payload.get("updatedAt"),
        (perf_counter() - started_at) * 1000,
        sections_present,
        db_query_count,
        db_checkout_count,
        db_checkout_slow_count,
    )
    logger.info(
        "ticker_content_endpoint_response symbol=%s endpoint=%s status=%s item_count=%s top_level_keys=%s first_item_keys=%s duration_ms=%.1f db_query_count=%s db_checkout_count=%s db_checkout_slow_count=%s",
        symbol,
        endpoint,
        payload.get("status"),
        item_count,
        keys_present,
        first_item_keys,
        (perf_counter() - started_at) * 1000,
        db_query_count,
        db_checkout_count,
        db_checkout_slow_count,
    )


_TICKER_PROFILE_RESPONSE_CACHE = ResponseMemoryCache(max_bytes=8 * 1024 * 1024)
_TICKER_SIGNALS_SUMMARY_CACHE = ResponseMemoryCache(max_bytes=8 * 1024 * 1024)
_TICKER_SIGNALS_SUMMARY_INFLIGHT: dict[str, dict[str, Any]] = {}
_TICKER_SIGNALS_SUMMARY_INFLIGHT_LOCK = threading.Lock()
_TICKER_CHART_BUNDLE_CACHE = ResponseMemoryCache(max_bytes=8 * 1024 * 1024)
_TICKER_RESPONSE_CACHE_LOCK = threading.Lock()


def _ticker_response_cache_ttl_seconds() -> int:
    try:
        return max(0, min(300, int(os.getenv("TICKER_RESPONSE_CACHE_TTL_SECONDS", "30") or 30)))
    except ValueError:
        return 30


def _ticker_signals_summary_cache_ttl_seconds() -> int:
    try:
        return max(30, min(120, int(os.getenv("TICKER_SIGNALS_SUMMARY_CACHE_TTL_SECONDS", "60") or 60)))
    except ValueError:
        return 60


def _ticker_response_cache_get(cache: dict[str, tuple[float, dict[str, Any]]], key: str) -> dict[str, Any] | None:
    now = time.time()
    with _TICKER_RESPONSE_CACHE_LOCK:
        cached = cache.get(key)
        if not cached:
            return None
        expires_at, payload = cached
        if expires_at <= now:
            cache.pop(key, None)
            return None
        return copy.deepcopy(payload)


def _ticker_response_cache_set(
    cache: dict[str, tuple[float, dict[str, Any]]],
    key: str,
    payload: dict[str, Any],
    *,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    ttl = _ticker_response_cache_ttl_seconds() if ttl_seconds is None else ttl_seconds
    if ttl <= 0:
        return payload
    with _TICKER_RESPONSE_CACHE_LOCK:
        cache[key] = (time.time() + ttl, copy.deepcopy(payload))
    return payload


def _public_signal_row(item: Any) -> dict:
    if hasattr(item, "model_dump"):
        return item.model_dump(mode="json")
    if hasattr(item, "dict"):
        return item.dict()
    return dict(item) if isinstance(item, dict) else {}


def _ticker_summary_direction(buys: int, sells: int) -> str:
    total = buys + sells
    if total <= 0:
        return "neutral"
    if buys > 0 and sells > 0 and abs(buys - sells) / total < 0.34:
        return "mixed"
    if buys > sells:
        return "bullish"
    if sells > buys:
        return "bearish"
    return "mixed"


def _ticker_summary_side(value: str | None) -> str | None:
    normalized = normalize_trade_side(value)
    if normalized == "purchase":
        return "buy"
    if normalized == "sale":
        return "sell"
    return None


def _ticker_summary_net_flow(rows: list[Any]) -> float | None:
    saw_amount = False
    net_flow = 0.0
    for row in rows:
        side = _ticker_summary_side(row.trade_type)
        amount = row.amount_max if row.amount_max is not None else row.amount_min
        if side not in {"buy", "sell"} or amount is None:
            continue
        try:
            parsed = float(amount)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(parsed) or parsed <= 0:
            continue
        saw_amount = True
        net_flow += parsed if side == "buy" else -parsed
    return round(net_flow, 2) if saw_amount else None


def _ticker_trade_activity_summary(
    db: Session,
    symbol: str,
    event_type: str,
    *,
    lookback_days: int,
    side: str,
) -> dict[str, Any]:
    cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, min(int(lookback_days or 30), 365)))
    trade_ts = func.coalesce(Event.event_date, Event.ts)
    query = (
        select(
            Event.trade_type,
            Event.amount_min,
            Event.amount_max,
            Event.member_name,
            Event.member_bioguide_id,
            Event.payload_json,
            Event.event_date,
            Event.ts,
        )
        .where(Event.symbol == symbol)
        .where(Event.event_type == event_type)
        .where(trade_ts >= cutoff)
        .where(insider_visibility_clause())
        .order_by(trade_ts.desc(), Event.id.desc())
        .limit(200)
    )
    if side == "buy":
        query = query.where(func.lower(func.trim(func.coalesce(Event.trade_type, ""))).in_(["purchase", "buy", "p-purchase"]))
    elif side == "sell":
        query = query.where(func.lower(func.trim(func.coalesce(Event.trade_type, ""))).in_(["sale", "sell", "s-sale"]))

    rows = db.execute(query).all()
    buy_count = sum(1 for row in rows if _ticker_summary_side(row.trade_type) == "buy")
    sell_count = sum(1 for row in rows if _ticker_summary_side(row.trade_type) == "sell")
    direction = _ticker_summary_direction(buy_count, sell_count)
    net_flow = _ticker_summary_net_flow(rows)
    active = buy_count + sell_count > 0
    now = datetime.now(timezone.utc)
    activity_dates: list[datetime] = []
    for row in rows:
        value = row.event_date or row.ts
        if value is None:
            continue
        if isinstance(value, datetime):
            activity_dates.append(value if value.tzinfo else value.replace(tzinfo=timezone.utc))
        else:
            activity_dates.append(datetime.combine(value, datetime.min.time(), tzinfo=timezone.utc))
    latest_activity = max(activity_dates) if activity_dates else None
    freshness_days = max((now - latest_activity.astimezone(timezone.utc)).days, 0) if latest_activity is not None else None
    if event_type == "insider_trade":
        active_title = "Insider activity active"
        inactive_title = f"No notable insider activity in the last {lookback_days} Days"
        subtitle = f"{buy_count} buys / {sell_count} sells"
        inactive_subtitle = f"No qualifying insider buys or sells found in the {lookback_days} Day context window."
    else:
        active_title = "Congress trades active"
        inactive_title = f"No notable Congress activity in the last {lookback_days} Days"
        subtitle = f"{buy_count} buys / {sell_count} sells"
        inactive_subtitle = f"No qualifying Congress trades found in the {lookback_days} Day context window."
    return {
        "status": "active" if active else "inactive",
        "direction": direction,
        "title": active_title if active else inactive_title,
        "subtitle": subtitle if active else inactive_subtitle,
        "buy_count": buy_count,
        "sell_count": sell_count,
        "net_flow": net_flow,
        "latest_date": _dt_iso(latest_activity),
        "freshness_days": freshness_days,
    }


def _ticker_signal_direction(rows: list[dict[str, Any]]) -> str:
    buys = sum(1 for row in rows if _ticker_summary_side(str(row.get("trade_type") or "")) == "buy")
    sells = sum(1 for row in rows if _ticker_summary_side(str(row.get("trade_type") or "")) == "sell")
    return _ticker_summary_direction(buys, sells)


def _normalize_price_volume_context(summary: dict[str, Any]) -> dict[str, Any]:
    status = str(summary.get("status") or "unavailable")
    if status not in {"active", "inactive", "loading", "limited", "unavailable"}:
        status = "unavailable"
    direction = str(summary.get("direction") or "neutral")
    if direction not in {"bullish", "bearish", "neutral", "mixed"}:
        direction = "neutral"
    lines = summary.get("lines") if isinstance(summary.get("lines"), list) else []
    title = _shell_text(summary.get("summary")) or (
        "Price and volume active"
        if status == "active"
        else "No strong price/volume signal in the last 30 Days"
        if status == "inactive"
        else "Limited price history"
        if status == "limited"
        else "Loading price and volume data"
        if status == "loading"
        else "Price and volume unavailable"
    )
    return {
        **summary,
        "status": status,
        "direction": direction,
        "title": title,
        "summary": title,
        "lines": [str(line) for line in lines] or [title],
    }


def _normalize_signals_context(rows: list[dict[str, Any]], latest_score: int | float | None, lookback_days: int) -> dict[str, Any]:
    recent_count = len(rows)
    direction = _ticker_signal_direction(rows)
    latest_ts: datetime | None = None
    for row in rows:
        raw_ts = row.get("ts")
        if not isinstance(raw_ts, str) or not raw_ts.strip():
            continue
        try:
            parsed = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
        except ValueError:
            continue
        parsed = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        latest_ts = parsed if latest_ts is None or parsed > latest_ts else latest_ts
    freshness_days = (
        max((datetime.now(timezone.utc) - latest_ts.astimezone(timezone.utc)).days, 0)
        if latest_ts is not None
        else None
    )
    if recent_count <= 0:
        return {
            "status": "inactive",
            "direction": "neutral",
            "title": f"No active signal stack in the last {lookback_days} Days",
            "subtitle": f"No qualifying signal entries found in the {lookback_days} Day context window.",
            "recent_count": 0,
            "latest_score": None,
            "latest_date": None,
            "freshness_days": None,
        }
    return {
        "status": "active",
        "direction": direction,
        "title": "Signal conviction active",
        "subtitle": f"{recent_count} recent signal{'s' if recent_count != 1 else ''}.",
        "recent_count": recent_count,
        "latest_score": latest_score,
        "latest_date": _dt_iso(latest_ts),
        "freshness_days": freshness_days,
    }


def _normalize_government_contracts_context(summary: dict[str, Any]) -> dict[str, Any]:
    raw_count = summary.get("contract_count")
    contract_count = int(raw_count or 0) if isinstance(raw_count, (int, float)) else 0
    raw_value = summary.get("total_award_amount")
    contract_value = float(raw_value) if isinstance(raw_value, (int, float)) else None
    latest_award_date = _shell_text(summary.get("latest_award_date"))
    freshness_days = None
    if latest_award_date:
        try:
            parsed = datetime.fromisoformat(latest_award_date.replace("Z", "+00:00"))
            parsed = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
            freshness_days = max((datetime.now(timezone.utc) - parsed.astimezone(timezone.utc)).days, 0)
        except ValueError:
            freshness_days = None
    if summary.get("status") == "unavailable" and summary.get("active") is None:
        return {
            "status": "unavailable",
            "direction": "neutral",
            "title": "Government contracts unavailable",
            "subtitle": "Government contract activity is not available.",
            "contract_count": 0,
            "contract_value": None,
            "latest_date": None,
            "freshness_days": None,
        }
    if contract_count <= 0:
        return {
            "status": "inactive",
            "direction": "neutral",
            "title": "No major government contracts",
            "subtitle": "No qualifying contracts found in the last 30 Days.",
            "contract_count": 0,
            "contract_value": None,
            "latest_date": None,
            "freshness_days": None,
        }
    return {
        "status": "active",
        "direction": "bullish",
        "title": "Government contracts active",
        "subtitle": _shell_text(summary.get("detail")) or _shell_text(summary.get("summary")) or f"{contract_count} contract awards.",
        "contract_count": contract_count,
        "contract_value": round(contract_value, 2) if contract_value is not None else None,
        "latest_date": latest_award_date,
        "freshness_days": freshness_days,
    }


def build_ticker_signals_summary_contexts_from_cache(
    symbol: str,
    *,
    window_days: int = CONFIRMATION_SIGNAL_WINDOW_DAYS,
    db: Session,
    signal_rows: list[dict[str, Any]] | None = None,
    latest_signal_score: int | float | None = None,
) -> dict[str, dict[str, Any]]:
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    effective_window_days = CONFIRMATION_SIGNAL_WINDOW_DAYS
    if window_days != CONFIRMATION_SIGNAL_WINDOW_DAYS:
        logger.debug(
            "ticker_signals_summary_window_forced symbol=%s requested_window_days=%s effective_window_days=%s",
            normalized_symbol,
            window_days,
            effective_window_days,
        )

    rows = signal_rows if signal_rows is not None else []
    # Scoring must not hydrate an incomplete row or enqueue provider work.
    # The foreground ticker/profile hydration path handles missing data.
    fundamentals_row = _latest_fundamentals_row(db, normalized_symbol)
    try:
        macro_positioning = get_macro_positioning_summary(db, normalized_symbol)
    except Exception:
        logger.debug("ticker_macro_positioning_summary_unavailable symbol=%s", normalized_symbol, exc_info=True)
        macro_positioning = unavailable_macro_positioning_summary(normalized_symbol, status="unavailable")
    return {
        "price_volume": _normalize_price_volume_context(_ticker_price_volume_summary(db, normalized_symbol)),
        "fundamentals": fundamentals_summary_from_cache_row(fundamentals_row),
        "insiders": _ticker_trade_activity_summary(
            db,
            normalized_symbol,
            "insider_trade",
            lookback_days=effective_window_days,
            side="all",
        ),
        "congress": _ticker_trade_activity_summary(
            db,
            normalized_symbol,
            "congress_trade",
            lookback_days=effective_window_days,
            side="all",
        ),
        "signals": _normalize_signals_context(rows, latest_signal_score, effective_window_days),
        "government_contracts": _normalize_government_contracts_context(
            get_government_contracts_summary(
                db,
                normalized_symbol,
                lookback_days=effective_window_days,
                min_amount=1_000_000,
            )
        ),
        "macro_positioning": macro_positioning,
    }


def _ticker_confirmation_context(db: Session, symbol: str) -> dict[str, Any]:
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    try:
        context = build_ticker_confirmation_context(db, [normalized_symbol])
        bundles = context.get("bundles") if isinstance(context.get("bundles"), dict) else {}
        options_flow_summaries = (
            context.get("options_flow_summaries")
            if isinstance(context.get("options_flow_summaries"), dict)
            else {}
        )
        government_contracts_summaries = (
            context.get("government_contracts_summaries")
            if isinstance(context.get("government_contracts_summaries"), dict)
            else {}
        )
        institutional_activity_summaries = (
            context.get("institutional_activity_summaries")
            if isinstance(context.get("institutional_activity_summaries"), dict)
            else {}
        )
        macro_positioning_summaries = (
            context.get("macro_positioning_summaries")
            if isinstance(context.get("macro_positioning_summaries"), dict)
            else {}
        )
        bundle = bundles.get(normalized_symbol)
        if not isinstance(bundle, dict):
            bundle = inactive_confirmation_score_bundle(
                normalized_symbol,
                lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS,
            )
        institutional_activity_summary = institutional_activity_summaries.get(normalized_symbol)
        if not isinstance(institutional_activity_summary, dict):
            institutional_activity_summary = None
        bundle = _mark_institutional_unavailable_in_confirmation_bundle(
            bundle,
            institutional_activity_summary,
            {"institutional_activity": {"locked": False}},
        )
        try:
            capture_live_confirmation_score_snapshot(db, normalized_symbol, bundle)
        except Exception:
            logger.info("ticker_confirmation_outcome_capture_failed symbol=%s", normalized_symbol, exc_info=True)
        bundle = with_confirmation_score_history(
            db,
            bundle,
            lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS,
            fallback_days=7,
        )
        return {
            "confirmation_score_bundle": bundle,
            "options_flow_summary": (
                options_flow_summaries.get(normalized_symbol)
                if isinstance(options_flow_summaries.get(normalized_symbol), dict)
                else unavailable_options_flow_summary(
                    normalized_symbol,
                    CONFIRMATION_SIGNAL_WINDOW_DAYS,
                    provider="massive",
                    reason="unavailable",
                )
            ),
            "government_contracts_summary": government_contracts_summaries.get(normalized_symbol)
            if isinstance(government_contracts_summaries.get(normalized_symbol), dict)
            else None,
            "institutional_activity_summary": institutional_activity_summary,
            "macro_positioning_summary": macro_positioning_summaries.get(normalized_symbol)
            if isinstance(macro_positioning_summaries.get(normalized_symbol), dict)
            else None,
        }
    except Exception:
        logger.exception("ticker_confirmation_context_failed symbol=%s", normalized_symbol)
        bundle = inactive_confirmation_score_bundle(
            normalized_symbol,
            lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS,
        )
        bundle = _mark_institutional_unavailable_in_confirmation_bundle(
            bundle,
            None,
            {"institutional_activity": {"locked": False}},
        )
        bundle = with_confirmation_score_history(
            db,
            bundle,
            lookback_days=CONFIRMATION_SIGNAL_WINDOW_DAYS,
            fallback_days=7,
        )
        return {
            "confirmation_score_bundle": bundle,
            "options_flow_summary": unavailable_options_flow_summary(
                normalized_symbol,
                CONFIRMATION_SIGNAL_WINDOW_DAYS,
                provider="massive",
                reason="provider_error",
            ),
            "government_contracts_summary": None,
            "institutional_activity_summary": None,
            "macro_positioning_summary": None,
        }


def _ticker_confirmation_score_bundle(db: Session, sym: str, *, options_flow_summary: dict | None = None) -> dict:
    return _ticker_confirmation_context(db, sym)["confirmation_score_bundle"]


def _ticker_options_flow_summary(sym: str) -> dict:
    return unavailable_options_flow_summary(
        sym,
        CONFIRMATION_SIGNAL_WINDOW_DAYS,
        provider="massive",
        reason="loaded_via_confirmation_context",
    )


def _log_ticker_signals_summary_response(
    *,
    symbol: str,
    payload: dict[str, Any],
    started_at: float,
) -> None:
    insiders = payload.get("insiders") if isinstance(payload.get("insiders"), dict) else {}
    congress = payload.get("congress") if isinstance(payload.get("congress"), dict) else {}
    signals = payload.get("signals") if isinstance(payload.get("signals"), dict) else {}
    contracts = payload.get("government_contracts") if isinstance(payload.get("government_contracts"), dict) else {}
    price_volume = payload.get("price_volume") if isinstance(payload.get("price_volume"), dict) else {}
    logger.info(
        "ticker_signals_summary_response symbol=%s duration_ms=%.1f has_price_volume=%s insider_buy_count=%s insider_sell_count=%s congress_buy_count=%s congress_sell_count=%s recent_signal_count=%s contract_count=%s",
        symbol,
        (perf_counter() - started_at) * 1000,
        bool(price_volume and price_volume.get("status") not in {None, "loading", "unavailable"}),
        int(insiders.get("buy_count") or 0),
        int(insiders.get("sell_count") or 0),
        int(congress.get("buy_count") or 0),
        int(congress.get("sell_count") or 0),
        int(signals.get("recent_count") or payload.get("recent_signal_count") or 0),
        int(contracts.get("contract_count") or 0),
    )


def _log_ticker_signals_summary_timing(
    *,
    symbol: str,
    started_at: float,
    effective_tier: str,
    is_admin: bool,
    entitlement_variant: str,
    cache_hit: bool,
    auth_ms: float,
    signals_query_ms: float = 0.0,
    source_context_ms: float = 0.0,
    confirmation_ms: float = 0.0,
    cache_ms: float = 0.0,
) -> None:
    logger.info(
        "ticker_signals_summary_timing endpoint=signals-summary symbol=%s duration_ms=%.1f effective_tier=%s is_admin=%s entitlement_variant=%s cache_hit=%s auth_ms=%.1f signals_query_ms=%.1f source_context_ms=%.1f confirmation_ms=%.1f cache_ms=%.1f",
        symbol,
        (perf_counter() - started_at) * 1000,
        effective_tier,
        is_admin,
        entitlement_variant,
        cache_hit,
        auth_ms,
        signals_query_ms,
        source_context_ms,
        confirmation_ms,
        cache_ms,
    )


def _ticker_cached_price_volume_inputs(db: Session, symbol: str, *, limit: int = 120) -> dict[str, Any]:
    normalized = normalize_symbol(symbol) or symbol.upper()
    try:
        rows = (
            db.execute(
                select(PriceCache)
                .where(PriceCache.symbol == normalized)
                .order_by(PriceCache.date.desc())
                .limit(max(1, int(limit or 120)))
            )
            .scalars()
            .all()
        )
    except Exception:
        rows = []
    rows = list(reversed(rows))
    closes: list[float] = []
    volumes: list[float] = []
    points: list[dict[str, Any]] = []
    for row in rows:
        close = _parse_numeric(row.close)
        volume = _parse_numeric(row.volume)
        if volume is None:
            volume = _parse_numeric(row.day_volume)
        if close is not None and close > 0:
            closes.append(close)
            points.append(
                {
                    "date": str(row.date) if row.date is not None else None,
                    "close": close,
                    "volume": volume if volume is not None and volume > 0 else None,
                }
            )
        if volume is not None and volume > 0:
            volumes.append(volume)
    latest_point = points[-1] if points else None
    previous_point = points[-2] if len(points) >= 2 else None
    latest_close = _parse_numeric(latest_point.get("close")) if latest_point else None
    previous_close = _parse_numeric(previous_point.get("close")) if previous_point else None
    latest_volume = _parse_numeric(latest_point.get("volume")) if latest_point else None
    latest_date = latest_point.get("date") if latest_point else None
    recent_volumes = [
        float(point["volume"])
        for point in points[-30:]
        if _parse_numeric(point.get("volume")) is not None and _parse_numeric(point.get("volume")) > 0
    ]
    average_volume_30d = sum(recent_volumes) / len(recent_volumes) if recent_volumes else None
    fundamentals_volume = None
    fundamentals_avg_volume = None
    try:
        fundamentals = _latest_fundamentals_row(db, normalized)
        if fundamentals is not None:
            fundamentals_volume = _parse_numeric(fundamentals.volume)
            fundamentals_avg_volume = _parse_numeric(fundamentals.avg_volume)
    except Exception:
        logger.info("ticker price-volume fundamentals fallback failed symbol=%s", normalized, exc_info=True)
    intraday = {}
    if _is_public_api_request_context():
        intraday = (_ticker_massive_price_volume_snapshot(db, normalized) if massive_stocks_selected()
                    else _ticker_intraday_price_volume_snapshot(normalized))
    intraday_price = _parse_numeric(intraday.get("price")) if isinstance(intraday, dict) else None
    intraday_volume = _parse_numeric(intraday.get("day_volume")) if isinstance(intraday, dict) else None
    intraday_date = str(intraday.get("date") or "")[:10] if isinstance(intraday, dict) and intraday.get("date") else None
    intraday_replaced_latest = False
    if intraday_price is not None:
        if latest_date and intraday_date and str(latest_date)[:10] > intraday_date:
            if intraday.get("source") == "massive_minute_snapshot":
                intraday = {}
        elif latest_date and intraday_date and str(latest_date)[:10] < intraday_date:
            previous_close = latest_close
            latest_close = intraday_price
            latest_date = intraday_date
            intraday_replaced_latest = True
        else:
            latest_close = intraday_price
            latest_date = intraday_date or latest_date
            intraday_replaced_latest = intraday_volume is not None and intraday_volume > 0
    selected_minute = intraday.get("source") == "massive_minute_snapshot"
    if selected_minute:
        latest_volume = intraday_volume
    elif (latest_volume is None or intraday_replaced_latest) and intraday_volume is not None and intraday_volume > 0:
        latest_volume = intraday_volume
    if latest_volume is None and not selected_minute and fundamentals_volume is not None and fundamentals_volume > 0:
        latest_volume = fundamentals_volume
    if average_volume_30d is None and fundamentals_avg_volume is not None and fundamentals_avg_volume > 0:
        average_volume_30d = fundamentals_avg_volume
    change_pct_1d = (
        round(((latest_close - previous_close) / previous_close) * 100, 4)
        if latest_close is not None and previous_close is not None and previous_close > 0
        else None
    )
    volume_vs_avg = (
        round(latest_volume / average_volume_30d, 4)
        if latest_volume is not None and average_volume_30d is not None and average_volume_30d > 0
        else None
    )
    return {
        "closes": closes,
        "volumes": volumes,
        "points": points,
        "point_count": len(closes),
        "volume_points": len(volumes),
        "has_price_series": bool(closes),
        "has_volume": bool(volumes or latest_volume is not None or average_volume_30d is not None),
        "latest_close": latest_close,
        "previous_close": previous_close,
        "change_pct_1d": change_pct_1d,
        "latest_volume": latest_volume,
        "avg_volume_20d": average_volume_30d,
        "avg_volume_30d": average_volume_30d,
        "volume_vs_avg": volume_vs_avg,
        "latest_date": latest_date,
        "latest_source": intraday.get("source") if isinstance(intraday, dict) and intraday else "daily_cache",
        **({"latest_asof": intraday.get("asof_ts"), "is_delayed": True, "delay_minutes": 15}
           if intraday.get("source") == "massive_minute_snapshot" else {}),
        "last_volume": latest_volume,
        "average_volume": average_volume_30d,
    }


def _ticker_price_volume_hydration_pending(db: Session, symbol: str) -> bool:
    normalized = normalize_symbol(symbol) or symbol.upper()
    try:
        count = db.execute(
            select(func.count(DataEnrichmentJob.id))
            .where(DataEnrichmentJob.job_type.in_(("price_series", "technical_indicators")))
            .where(DataEnrichmentJob.status.in_(("queued", "running")))
            .where(func.upper(func.coalesce(DataEnrichmentJob.symbol, "")) == normalized)
        ).scalar()
    except Exception:
        logger.info("ticker_price_volume_hydration_status_failed symbol=%s", normalized, exc_info=True)
        return False
    return bool(count and int(count) > 0)


def _fallback_cached_technical_indicators(symbol: str, closes: list[float]) -> dict[str, Any]:
    rsi_value = _technical_rsi(closes, 14)
    if rsi_value is None:
        rsi = {
            "status": "unavailable",
            "signal": "unavailable",
            "message": "RSI unavailable - insufficient price history",
            "reason": "insufficient_price_history",
        }
    elif rsi_value > 55:
        rsi = {"status": "ok", "signal": "bullish", "message": "RSI above neutral", "value": round(rsi_value, 2)}
    elif rsi_value < 45:
        rsi = {"status": "ok", "signal": "bearish", "message": "RSI below neutral", "value": round(rsi_value, 2)}
    else:
        rsi = {"status": "ok", "signal": "neutral", "message": "RSI near neutral", "value": round(rsi_value, 2)}

    if len(closes) >= 35:
        ema12 = _technical_ema(closes, 12)
        ema26 = _technical_ema(closes, 26)
        macd_line = [short - long for short, long in zip(ema12, ema26)]
        signal_series = _technical_ema(macd_line, 9)
        macd_value = macd_line[-1]
        signal_value = signal_series[-1]
        if macd_value > signal_value:
            macd = {"status": "ok", "signal": "bullish", "message": "MACD bullish crossover"}
        elif macd_value < signal_value:
            macd = {"status": "ok", "signal": "bearish", "message": "MACD bearish crossover"}
        else:
            macd = {"status": "ok", "signal": "neutral", "message": "MACD mixed"}
    else:
        macd = {
            "status": "unavailable",
            "signal": "unavailable",
            "message": "MACD unavailable - insufficient price history",
            "reason": "insufficient_price_history",
        }

    if len(closes) >= 26:
        short_ema = _technical_ema(closes, 12)[-1]
        medium_ema = _technical_ema(closes, 26)[-1]
        if short_ema > medium_ema:
            ema_trend = {"status": "ok", "signal": "bullish", "message": "Short EMA above medium EMA"}
        elif short_ema < medium_ema:
            ema_trend = {"status": "ok", "signal": "bearish", "message": "Short EMA below medium EMA"}
        else:
            ema_trend = {"status": "ok", "signal": "neutral", "message": "EMA trend mixed"}
    else:
        ema_trend = {
            "status": "unavailable",
            "signal": "unavailable",
            "message": "EMA trend unavailable - insufficient price history",
            "reason": "insufficient_price_history",
        }

    return {
        "source": "cached_price_history",
        "price_points": len(closes),
        "rsi": rsi,
        "macd": macd,
        "ema_trend": ema_trend,
    }


def _log_ticker_price_volume_summary(
    *,
    symbol: str,
    status: str,
    direction: str,
    has_price_series: bool,
    has_volume: bool,
    has_technicals: bool,
    point_count: int,
    reason: str,
) -> None:
    logger.info(
        "ticker_price_volume_summary symbol=%s status=%s direction=%s has_price_series=%s has_volume=%s has_technicals=%s point_count=%s reason=%s",
        symbol,
        status,
        direction,
        has_price_series,
        has_volume,
        has_technicals,
        point_count,
        reason,
    )


def _ticker_price_action_signal(change_pct_1d: float | None, volume_vs_avg: float | None) -> dict[str, Any] | None:
    change = _parse_numeric(change_pct_1d)
    volume_ratio = _parse_numeric(volume_vs_avg)
    if change is None or volume_ratio is None:
        return None
    abs_change = abs(change)
    if abs_change < 2.0 or volume_ratio < 1.2:
        return None

    signal = "bullish" if change > 0 else "bearish"
    weight = 1
    if abs_change >= 5.0 or volume_ratio >= 1.5:
        weight = 2
    if abs_change >= 10.0 and volume_ratio >= 1.5:
        weight = 3

    move_label = "upside" if signal == "bullish" else "downside"
    return {
        "status": "ok",
        "signal": signal,
        "weight": weight,
        "message": f"High-volume {move_label} move",
    }


def _ticker_price_volume_summary(db: Session, symbol: str) -> dict[str, Any]:
    normalized = normalize_symbol(symbol) or symbol.upper()
    cached_inputs = _ticker_cached_price_volume_inputs(db, normalized)
    technicals = build_ticker_technical_indicators(db, normalized, lookback_days=90, hydrate_provider=False)
    technical_price_points = int(technicals.get("price_points") or 0)
    price_points = max(technical_price_points, int(cached_inputs["point_count"] or 0))
    if technical_price_points <= 0 and cached_inputs["point_count"]:
        technicals = _fallback_cached_technical_indicators(normalized, cached_inputs["closes"])
    indicators = [
        ("RSI", technicals.get("rsi") or {}),
        ("MACD", technicals.get("macd") or {}),
        ("EMA/SMA", technicals.get("ema_trend") or {}),
    ]
    lines = [
        f"{label}: {indicator.get('message') or 'Limited price history'}"
        for label, indicator in indicators
    ]
    available_signals = [
        str(indicator.get("signal") or "unavailable")
        for _label, indicator in indicators
        if indicator.get("status") == "ok"
    ]
    has_technicals = bool(available_signals)
    has_price_series = bool(cached_inputs["has_price_series"] or price_points > 0)
    has_volume = bool(cached_inputs["has_volume"])
    inputs = {
        "has_price_series": has_price_series,
        "has_volume": has_volume,
        "has_technicals": has_technicals,
        "point_count": price_points,
    }
    latest_close = _parse_numeric(cached_inputs.get("latest_close"))
    previous_close = _parse_numeric(cached_inputs.get("previous_close"))
    change_pct_1d = _parse_numeric(cached_inputs.get("change_pct_1d"))
    latest_volume = _parse_numeric(cached_inputs.get("latest_volume"))
    avg_volume_30d = _parse_numeric(cached_inputs.get("avg_volume_30d")) or _parse_numeric(cached_inputs.get("avg_volume_20d"))
    volume_vs_avg = _parse_numeric(cached_inputs.get("volume_vs_avg"))
    latest_date = cached_inputs.get("latest_date") if isinstance(cached_inputs.get("latest_date"), str) else None
    latest_source = str(cached_inputs.get("latest_source") or "daily_cache")
    market_fields = {
        "latest_close": latest_close,
        "previous_close": previous_close,
        "change_pct_1d": change_pct_1d,
        "latest_volume": latest_volume,
        "avg_volume_20d": avg_volume_30d,
        "avg_volume_30d": avg_volume_30d,
        "volume_vs_avg": volume_vs_avg,
        "latest_date": latest_date,
        "latest_source": latest_source,
        **({"latest_asof": cached_inputs.get("latest_asof"), "is_delayed": True, "delay_minutes": 15}
           if latest_source == "massive_minute_snapshot" else {}),
        "rsi": technicals.get("rsi") or {},
        "macd": technicals.get("macd") or {},
    }
    market_lines: list[str] = []
    if latest_close is not None:
        latest_price_label = ("Latest price (delayed 15 minutes)" if latest_source == "massive_minute_snapshot"
                              else "Latest price" if latest_source == "historical-chart/1min" else "Latest close")
        market_lines.append(f"{latest_price_label}: {latest_close:.2f}")
    if change_pct_1d is not None:
        market_lines.append(f"1D change: {change_pct_1d:+.2f}%")
    if latest_volume is not None and avg_volume_30d is not None and avg_volume_30d > 0:
        market_lines.append(f"Volume vs 30D avg: {latest_volume / avg_volume_30d:.2f}x")
    volume_line = None
    last_volume = _parse_numeric(cached_inputs.get("last_volume"))
    average_volume = _parse_numeric(cached_inputs.get("average_volume"))
    if last_volume is not None and average_volume is not None and average_volume > 0:
        volume_ratio = last_volume / average_volume
        if volume_ratio >= 1.2:
            volume_line = "Volume above 30D average"
        elif volume_ratio <= 0.8:
            volume_line = "Volume below 30D average"
        else:
            volume_line = "Volume near 30D average"
    if volume_line:
        lines.append(volume_line)

    price_action = _ticker_price_action_signal(change_pct_1d, volume_vs_avg)
    if price_action is not None:
        lines.append(str(price_action["message"]))

    directional = [signal for signal in available_signals if signal in {"bullish", "bearish"}]
    bullish = directional.count("bullish")
    bearish = directional.count("bearish")
    if price_action is not None:
        weight = int(price_action.get("weight") or 1)
        if price_action["signal"] == "bullish":
            bullish += weight
        elif price_action["signal"] == "bearish":
            bearish += weight
    has_directional_signal = bool(directional or price_action is not None)
    direction = "bullish" if bullish > bearish else "bearish" if bearish > bullish else "mixed" if directional else "neutral"
    score = min(max(bullish, bearish) * 25, 100) if has_directional_signal else 0

    if latest_close is None:
        loading = _ticker_price_volume_hydration_pending(db, normalized)
        status = "unavailable"
        title = "Updating price and volume data" if loading else "Price and volume unavailable"
        reason = "hydration_pending" if loading else "missing_price_history"
        _log_ticker_price_volume_summary(
            symbol=normalized,
            status=status,
            direction="neutral",
            has_price_series=False,
            has_volume=has_volume,
            has_technicals=False,
            point_count=price_points,
            reason=reason,
        )
        return {
            "status": status,
            "direction": "neutral",
            "title": title,
            "summary": title,
            "score": None,
            "lines": [title],
            "price_points": price_points,
            "inputs": inputs,
            **market_fields,
        }
    if latest_volume is None or avg_volume_30d is None:
        missing_volume_reason = "missing_volume" if latest_volume is None else "missing_average_volume"
        _log_ticker_price_volume_summary(
            symbol=normalized,
            status="active",
            direction=direction,
            has_price_series=has_price_series,
            has_volume=has_volume,
            has_technicals=has_technicals,
            point_count=price_points,
            reason=missing_volume_reason,
        )
        title = f"{direction.title()} tape confirmation" if has_directional_signal else "Price available"
        return {
            "status": "active",
            "direction": direction,
            "title": title,
            "summary": title,
            "score": score if directional else None,
            "lines": market_lines + lines,
            "price_points": price_points,
            "inputs": inputs,
            **market_fields,
        }
    _log_ticker_price_volume_summary(
        symbol=normalized,
        status="active",
        direction=direction,
        has_price_series=has_price_series,
        has_volume=has_volume,
        has_technicals=has_technicals,
        point_count=price_points,
        reason="cached_price_volume_available" if not directional else "directional_technicals",
    )
    title = f"{direction.title()} tape confirmation" if has_directional_signal else "Price and volume available"
    return {
        "status": "active",
        "title": title,
        "summary": title,
        "score": score,
        "lines": market_lines + lines,
        "price_points": price_points,
        "direction": direction,
        "inputs": inputs,
        **market_fields,
    }


def _ticker_context_tier_rank(entitlements: Any) -> int:
    rank = getattr(entitlements, "rank", None)
    if isinstance(rank, int):
        return rank
    tier = getattr(entitlements, "tier", None)
    if tier is None and isinstance(entitlements, dict):
        tier = entitlements.get("tier")
    return {"free": 0, "premium": 10, "pro": 20, "admin": 100}.get(str(tier or "free"), 0)


def _ticker_context_has_feature(entitlements: Any, feature: str) -> bool:
    has_feature = getattr(entitlements, "has_feature", None)
    if callable(has_feature):
        return bool(has_feature(feature))
    if isinstance(entitlements, dict):
        features = entitlements.get("features")
        return isinstance(features, (list, tuple, set, frozenset)) and feature in features
    return False


def _ticker_context_source_entitlements(entitlements: Any, *, authenticated: bool = True) -> dict[str, dict[str, Any]]:
    rank = _ticker_context_tier_rank(entitlements)
    can_view_signals = _ticker_context_has_feature(entitlements, "signals") or rank >= 10
    can_view_pro_context = rank >= 20

    def source_meta(source: str, required_plan: str | None, locked: bool, lock_state: str | None = None) -> dict[str, Any]:
        return {
            "source": source,
            "required_plan": required_plan,
            "lock_state": lock_state if locked else "available",
            "locked": locked,
            "available": not locked,
        }

    return {
        "price_volume": source_meta("price_volume", None, False),
        "fundamentals": source_meta("fundamentals", None, False),
        "analysts": source_meta("analysts", None, False),
        "insiders": source_meta("insiders", None, False),
        "congress": source_meta("congress", None, False),
        "government_contracts": source_meta("government_contracts", None, False),
        "analyst_consensus": source_meta("analyst_consensus", "premium", not can_view_signals, "premium_locked"),
        "signals": source_meta("signals", "premium", not can_view_signals, "premium_locked"),
        "institutional_activity": source_meta("institutional_activity", "pro", not can_view_pro_context, "pro_locked"),
        "options_flow": source_meta("options_flow", "pro", not can_view_pro_context, "pro_locked"),
        "macro_positioning": source_meta("macro_positioning", "pro", not can_view_pro_context, "pro_locked"),
    }


_PEER_COMPARE_CATEGORY_WEIGHTS = {
    "business_quality": 3.0,
    "valuation": 2.0,
    "price_volume": 2.0,
    "congress_activity": 1.25,
    "insider_activity": 1.25,
    "government_contracts": 1.0,
    "analyst_consensus": 1.25,
    "institutional_activity": 1.5,
    "options_flow": 1.5,
    "confirmation_score": 2.0,
}


def _peer_compare_num(value: Any) -> float | None:
    parsed = _parse_numeric(value)
    if parsed is None or not math.isfinite(parsed):
        return None
    return float(parsed)


def _peer_compare_int(value: Any) -> int:
    parsed = _peer_compare_num(value)
    return int(parsed) if parsed is not None else 0


def _peer_compare_label(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text in {"inactive", "unavailable", "no_data", "no data", "none"}:
        return "unavailable"
    if text in {"bullish", "positive", "accumulation", "active"}:
        return "bullish"
    if text in {"bearish", "negative", "distribution"}:
        return "bearish"
    if text in {"mixed", "neutral"}:
        return text
    return "unavailable" if not text else text


def _peer_compare_edge_from_metric(left: float | None, right: float | None, *, higher_better: bool = True, abs_threshold: float | None = None, rel_threshold: float = 0.1) -> str:
    if left is None or right is None:
        return "even"
    diff = left - right
    if abs_threshold is not None:
        if abs(diff) < abs_threshold:
            return "even"
    else:
        baseline = max(abs(left), abs(right), 1.0)
        if abs(diff) / baseline < rel_threshold:
            return "even"
    if diff > 0:
        return "left" if higher_better else "right"
    return "right" if higher_better else "left"


def _peer_compare_edge_from_direction(left: str | None, right: str | None) -> str:
    score = {"bullish": 1, "positive": 1, "accumulation": 1, "neutral": 0, "mixed": 0, "unavailable": 0, "bearish": -1, "negative": -1, "distribution": -1}
    left_score = score.get(str(left or "").strip().lower(), 0)
    right_score = score.get(str(right or "").strip().lower(), 0)
    if left_score == right_score:
        return "even"
    return "left" if left_score > right_score else "right"


def _peer_compare_metric(key: str, label: str, left: Any, right: Any, *, unit: str = "number", edge: str = "even") -> dict[str, Any]:
    return {
        "key": key,
        "label": label,
        "left": left,
        "right": right,
        "unit": unit,
        "edge": edge if edge in {"left", "right", "even"} else "even",
    }


def _peer_compare_indicator_signal(value: Any) -> str:
    if not isinstance(value, dict):
        return "unavailable"
    return _peer_compare_label(value.get("signal") or value.get("direction") or value.get("message"))


def _latest_compare_fundamentals_row(db: Session, symbol: str) -> FundamentalsCache | None:
    row = _cached_ticker_fundamentals_row(db, symbol)
    if row is not None:
        return row
    try:
        return _latest_fundamentals_row(db, symbol)
    except Exception:
        logger.debug("peer_compare_fundamentals_fallback_failed symbol=%s", symbol, exc_info=True)
        return None


def _peer_compare_security_row(db: Session, symbol: str) -> Security | None:
    try:
        return db.execute(select(Security).where(func.upper(Security.symbol) == symbol).limit(1)).scalar_one_or_none()
    except Exception:
        db.rollback()
        logger.debug("peer_compare_security_lookup_failed symbol=%s", symbol, exc_info=True)
        return None


def _peer_compare_ticker_meta_row(db: Session, symbol: str) -> TickerMeta | None:
    try:
        return db.execute(select(TickerMeta).where(func.upper(TickerMeta.symbol) == symbol).limit(1)).scalar_one_or_none()
    except Exception:
        db.rollback()
        logger.debug("peer_compare_meta_lookup_failed symbol=%s", symbol, exc_info=True)
        return None


def _peer_compare_identity(db: Session, symbol: str, fundamentals: FundamentalsCache | None) -> dict[str, Any]:
    selected = _selected_ticker_identity(db, symbol)
    if selected is not None:
        return {**selected, "symbol": symbol, "company_name": selected["name"]}
    meta = _peer_compare_ticker_meta_row(db, symbol)
    security = _peer_compare_security_row(db, symbol)
    name = _ticker_shell_company_name(db, symbol, security=security, meta=meta, fundamentals=fundamentals)
    return {
        "symbol": symbol,
        "company_name": name,
        "sector": _shell_text(meta.sector if meta is not None else None) or _shell_text(fundamentals.sector if fundamentals is not None else None) or _shell_text(security.sector if security is not None else None),
        "industry": _shell_text(meta.industry if meta is not None else None) or _shell_text(fundamentals.industry if fundamentals is not None else None),
        "exchange": _shell_text(meta.exchange if meta is not None else None) or _shell_text(fundamentals.exchange if fundamentals is not None else None),
    }


def _peer_compare_symbol_supported(db: Session, symbol: str, fundamentals: FundamentalsCache | None) -> bool:
    if fundamentals is not None:
        return True
    if _peer_compare_ticker_meta_row(db, symbol) is not None:
        return True
    if _peer_compare_security_row(db, symbol) is not None:
        return True
    try:
        count = db.execute(select(func.count(PriceCache.symbol)).where(PriceCache.symbol == symbol)).scalar()
        return bool(count and int(count) > 0)
    except Exception:
        db.rollback()
        return False


def _peer_compare_trade_summary(db: Session, symbol: str, event_type: str, *, lookback_days: int = 30) -> dict[str, Any]:
    cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, lookback_days))
    try:
        rows = (
            db.execute(
                select(Event)
                .where(Event.event_type == event_type)
                .where(func.upper(func.coalesce(Event.symbol, "")) == symbol)
                .where(func.coalesce(Event.event_date, Event.ts) >= cutoff)
                .limit(500)
            )
            .scalars()
            .all()
        )
    except Exception:
        db.rollback()
        logger.debug("peer_compare_trade_summary_failed symbol=%s event_type=%s", symbol, event_type, exc_info=True)
        rows = []
    buy_count = 0
    sell_count = 0
    unique_traders: set[str] = set()
    total_value = 0.0
    for row in rows:
        payload: dict[str, Any]
        try:
            payload = json.loads(row.payload_json or "{}")
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        side = None
        for raw_side in (
            row.trade_type,
            row.transaction_type,
            payload.get("trade_type"),
            payload.get("tradeType"),
            payload.get("transaction_type"),
            payload.get("transactionType"),
            payload.get("type"),
            payload.get("side"),
        ):
            if isinstance(raw_side, str):
                side = _ticker_summary_side(raw_side)
            if side:
                break
        if side == "buy":
            buy_count += 1
        elif side == "sell":
            sell_count += 1
        trader_key = (row.member_bioguide_id or row.member_name or payload.get("reporting_cik") or payload.get("insider_name") or "").strip()
        if trader_key:
            unique_traders.add(trader_key)
        total_value += float(row.amount_max or row.amount_min or 0)
    direction = "bullish" if buy_count > sell_count else "bearish" if sell_count > buy_count else "neutral"
    return {
        "status": "ok",
        "event_count": len(rows),
        "buy_count": buy_count,
        "sell_count": sell_count,
        "unique_traders": len(unique_traders),
        "total_value": total_value,
        "direction": direction,
    }


def _peer_compare_financials_fallbacks(db: Session, symbol: str) -> dict[str, Any]:
    from app.services import sec_financial_statements
    from app.services.provider_usage import fmp_provider_disabled
    try:
        if sec_financial_statements.selected():
            payload = sec_financial_statements.cached_payload(db, symbol)
        elif fmp_provider_disabled():
            return {}
        else:
            row = db.get(TickerFinancialsCache, symbol)
            payload = json.loads(row.payload_json or "{}") if row is not None else None
    except Exception:
        db.rollback()
        logger.debug("peer_compare_financials_cache_lookup_failed symbol=%s", symbol, exc_info=True)
        return {}
    if not isinstance(payload, dict):
        return {}
    normalized = _normalize_ticker_financials_payload(payload)
    summary = normalized.get("summary") if isinstance(normalized.get("summary"), dict) else {}
    valuation = normalized.get("valuation_metrics") if isinstance(normalized.get("valuation_metrics"), dict) else {}
    sections = normalized.get("sections") if isinstance(normalized.get("sections"), dict) else {}
    valuation_section = sections.get("valuation") if isinstance(sections.get("valuation"), dict) else {}
    health_section = sections.get("health") if isinstance(sections.get("health"), dict) else {}
    return {
        "revenue_ttm": _first_peer_compare_number(
            summary.get("revenueTtm"),
            summary.get("revenue_ttm"),
        ),
        "eps_ttm": _first_peer_compare_number(
            summary.get("epsTtm"),
            summary.get("eps_ttm"),
        ),
        "forward_pe": _first_peer_compare_number(
            valuation.get("forward_pe"),
            summary.get("forwardPE"),
            valuation_section.get("forwardPE"),
            valuation_section.get("forward_pe"),
        ),
        "eps_growth": _first_peer_compare_number(
            valuation.get("expected_eps_growth_rate_percent"),
            summary.get("expectedEpsGrowthRatePercent"),
            valuation_section.get("expectedEpsGrowthRatePercent"),
            valuation_section.get("expected_eps_growth_rate_percent"),
        ),
        "nav_per_share": _first_peer_compare_number(
            summary.get("navPerShare"),
            summary.get("nav_per_share"),
            valuation.get("nav_per_share"),
            valuation.get("navPerShare"),
            valuation_section.get("nav_per_share"),
            valuation_section.get("navPerShare"),
        ),
        "price_to_book": _first_peer_compare_number(
            summary.get("priceToBook"),
            summary.get("price_to_book"),
            valuation.get("price_to_book"),
            valuation.get("priceToBook"),
            valuation_section.get("price_to_book"),
            valuation_section.get("priceToBook"),
            health_section.get("price_to_book"),
            health_section.get("priceToBook"),
        ),
    }


def _first_peer_compare_number(*values: Any) -> float | None:
    for value in values:
        parsed = _peer_compare_num(value)
        if parsed is not None:
            return parsed
    return None


def _peer_compare_fundamental_value(
    fundamentals: FundamentalsCache | None,
    fallbacks: dict[str, Any] | None,
    attr: str,
) -> float | None:
    value = _peer_compare_num(getattr(fundamentals, attr, None))
    if value is not None:
        return value
    return _peer_compare_num((fallbacks or {}).get(attr))


def _peer_compare_business_category(
    left_f: FundamentalsCache | None,
    right_f: FundamentalsCache | None,
    *,
    left_fallbacks: dict[str, Any] | None = None,
    right_fallbacks: dict[str, Any] | None = None,
) -> dict[str, Any]:
    specs = [
        ("revenue_ttm", "Revenue", "currency", True, None, 0.15, 1.5),
        ("eps_ttm", "EPS", "currency_per_share", True, 0.25, 0.10, 2.0),
        ("revenue_growth", "Revenue Growth", "percent", True, 2.0, 0.10, 0.75),
        ("eps_growth", "EPS Growth", "percent", True, 2.0, 0.10, 0.75),
        ("gross_margin", "Gross Margin", "percent", True, 2.0, 0.10, 1.0),
        ("operating_margin", "Operating Margin", "percent", True, 2.0, 0.10, 2.5),
        ("roe", "ROE", "percent", True, 2.0, 0.10, 2.0),
        ("net_debt_to_ebitda", "Net Debt / EBITDA", "multiple", False, 0.25, 0.10, 1.0),
    ]
    metrics = []
    score = 0.0
    for attr, label, unit, higher_better, abs_threshold, rel_threshold, weight in specs:
        left = _peer_compare_fundamental_value(left_f, left_fallbacks, attr)
        right = _peer_compare_fundamental_value(right_f, right_fallbacks, attr)
        edge = _peer_compare_edge_from_metric(left, right, higher_better=higher_better, abs_threshold=abs_threshold, rel_threshold=rel_threshold)
        score += weight if edge == "left" else -weight if edge == "right" else 0.0
        metrics.append(_peer_compare_metric(attr, label, left, right, unit=unit, edge=edge))
    edge = "left" if score >= 1.0 else "right" if score <= -1.0 else "even"
    return {"key": "business_quality", "label": "Business Quality", "edge": edge, "score": round(score, 2), "metrics": metrics}


def _peer_compare_valuation_category(
    left_f: FundamentalsCache | None,
    right_f: FundamentalsCache | None,
    *,
    left_fallbacks: dict[str, Any] | None = None,
    right_fallbacks: dict[str, Any] | None = None,
) -> dict[str, Any]:
    specs = [
        ("forward_pe", "Forward P/E", "multiple"),
        ("trailing_pe", "Trailing P/E", "multiple"),
        ("ev_to_ebitda", "EV / EBITDA", "multiple"),
        ("price_to_sales", "Price / Sales", "multiple"),
        ("price_to_book", "Price / Book", "multiple"),
        ("fcf_yield", "FCF Yield", "percent_yield"),
        ("nav_per_share", "NAV", "currency_per_share"),
    ]
    metrics = []
    score = 0
    for attr, label, unit in specs:
        left = _peer_compare_fundamental_value(left_f, left_fallbacks, attr)
        right = _peer_compare_fundamental_value(right_f, right_fallbacks, attr)
        higher_better = attr in {"fcf_yield", "nav_per_share"}
        edge = "even" if attr == "nav_per_share" else _peer_compare_edge_from_metric(left, right, higher_better=higher_better, rel_threshold=0.1)
        score += 1 if edge == "left" else -1 if edge == "right" else 0
        metrics.append(_peer_compare_metric(attr, label, left, right, unit=unit, edge=edge))
    return {"key": "valuation", "label": "Valuation", "edge": "left" if score > 0 else "right" if score < 0 else "even", "score": score, "metrics": metrics}


def _peer_compare_price_volume_category(left_pv: dict[str, Any], right_pv: dict[str, Any]) -> dict[str, Any]:
    metrics: list[dict[str, Any]] = []
    score = 0
    for key, label, unit, threshold in (
        ("change_pct_1d", "1D Change", "percent", 0.5),
        ("volume_vs_avg", "Volume vs 30D", "ratio", 0.15),
    ):
        left = _peer_compare_num(left_pv.get(key))
        right = _peer_compare_num(right_pv.get(key))
        edge = _peer_compare_edge_from_metric(left, right, higher_better=True, abs_threshold=threshold)
        score += 1 if edge == "left" else -1 if edge == "right" else 0
        metrics.append(_peer_compare_metric(key, label, left, right, unit=unit, edge=edge))
    direction_edge = _peer_compare_edge_from_direction(left_pv.get("direction"), right_pv.get("direction"))
    score += 1 if direction_edge == "left" else -1 if direction_edge == "right" else 0
    metrics.append(_peer_compare_metric("tape", "Tape Confirmation", left_pv.get("direction"), right_pv.get("direction"), unit="text", edge=direction_edge))
    left_rsi = left_pv.get("rsi") if isinstance(left_pv.get("rsi"), dict) else {}
    right_rsi = right_pv.get("rsi") if isinstance(right_pv.get("rsi"), dict) else {}
    rsi_edge = _peer_compare_edge_from_direction(_peer_compare_indicator_signal(left_rsi), _peer_compare_indicator_signal(right_rsi))
    score += 1 if rsi_edge == "left" else -1 if rsi_edge == "right" else 0
    metrics.append(_peer_compare_metric("rsi", "RSI", _peer_compare_num(left_rsi.get("value")), _peer_compare_num(right_rsi.get("value")), unit="number", edge=rsi_edge))
    left_macd = left_pv.get("macd") if isinstance(left_pv.get("macd"), dict) else {}
    right_macd = right_pv.get("macd") if isinstance(right_pv.get("macd"), dict) else {}
    left_macd_signal = _peer_compare_indicator_signal(left_macd)
    right_macd_signal = _peer_compare_indicator_signal(right_macd)
    macd_edge = _peer_compare_edge_from_direction(left_macd_signal, right_macd_signal)
    score += 1 if macd_edge == "left" else -1 if macd_edge == "right" else 0
    metrics.append(_peer_compare_metric("macd", "MACD", left_macd_signal, right_macd_signal, unit="text", edge=macd_edge))
    return {"key": "price_volume", "label": "Price / Volume", "edge": "left" if score > 0 else "right" if score < 0 else "even", "score": score, "metrics": metrics}


def _peer_compare_trade_category(key: str, label: str, left: dict[str, Any], right: dict[str, Any]) -> dict[str, Any]:
    left_skew = _peer_compare_int(left.get("buy_count")) - _peer_compare_int(left.get("sell_count"))
    right_skew = _peer_compare_int(right.get("buy_count")) - _peer_compare_int(right.get("sell_count"))
    edge = _peer_compare_edge_from_metric(float(left_skew), float(right_skew), higher_better=True, abs_threshold=1.0)
    metrics = [
        _peer_compare_metric("buy_count", "Buys", left.get("buy_count"), right.get("buy_count"), unit="integer", edge=_peer_compare_edge_from_metric(_peer_compare_num(left.get("buy_count")), _peer_compare_num(right.get("buy_count")), higher_better=True, abs_threshold=1.0)),
        _peer_compare_metric("sell_count", "Sells", left.get("sell_count"), right.get("sell_count"), unit="integer", edge=_peer_compare_edge_from_metric(_peer_compare_num(left.get("sell_count")), _peer_compare_num(right.get("sell_count")), higher_better=False, abs_threshold=1.0)),
        _peer_compare_metric("net_skew", "Buy / Sell Skew", left_skew, right_skew, unit="integer", edge=edge),
    ]
    return {"key": key, "label": label, "edge": edge, "score": 1 if edge == "left" else -1 if edge == "right" else 0, "metrics": metrics}


def _peer_compare_government_category(left: dict[str, Any] | None, right: dict[str, Any] | None) -> dict[str, Any]:
    left = left if isinstance(left, dict) else {}
    right = right if isinstance(right, dict) else {}
    left_count = _peer_compare_num(left.get("contract_count"))
    right_count = _peer_compare_num(right.get("contract_count"))
    left_amount = _peer_compare_num(left.get("total_award_amount") or left.get("total_amount"))
    right_amount = _peer_compare_num(right.get("total_award_amount") or right.get("total_amount"))
    count_edge = _peer_compare_edge_from_metric(left_count, right_count, higher_better=True, abs_threshold=1.0)
    amount_edge = _peer_compare_edge_from_metric(left_amount, right_amount, higher_better=True, rel_threshold=0.1)
    left_amount_display: Any = "N/A" if left_count is not None and left_count <= 0 else left_amount
    right_amount_display: Any = "N/A" if right_count is not None and right_count <= 0 else right_amount
    score = (1 if count_edge == "left" else -1 if count_edge == "right" else 0) + (1 if amount_edge == "left" else -1 if amount_edge == "right" else 0)
    return {
        "key": "government_contracts",
        "label": "Government Contracts",
        "edge": "left" if score > 0 else "right" if score < 0 else "even",
        "score": score,
        "metrics": [
            _peer_compare_metric("contract_count", "Contracts", left_count, right_count, unit="integer", edge=count_edge),
            _peer_compare_metric("total_award_amount", "Award Value", left_amount_display, right_amount_display, unit="currency", edge=amount_edge),
        ],
    }


def _peer_compare_analyst_direction(value: Any) -> str:
    text = str(value or "").strip().lower().replace("_", " ")
    if not text or text in {"unavailable", "insufficient"}:
        return "unavailable"
    if "sell" in text or "bear" in text or text in {"underperform", "negative"}:
        return "bearish"
    if "buy" in text or "bull" in text or text in {"outperform", "positive"}:
        return "bullish"
    if "hold" in text or "neutral" in text:
        return "neutral"
    return _peer_compare_label(text)


def _peer_compare_analyst_summary(item: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(item, dict):
        return {}
    summary = item.get("summary") if isinstance(item.get("summary"), dict) else {}
    snapshot = item.get("currentSnapshot") if isinstance(item.get("currentSnapshot"), dict) else {}
    distribution = snapshot.get("recommendationDistribution") if isinstance(snapshot.get("recommendationDistribution"), dict) else {}
    return {
        "recommendation": summary.get("recommendationLabel"),
        "direction": _peer_compare_analyst_direction(summary.get("recommendationLabel")),
        "weighted_rating": _peer_compare_num(summary.get("weightedRatingValue")),
        "consensus_upside": _peer_compare_num(summary.get("consensusImpliedUpsidePct")),
        "dispersion": _peer_compare_num(summary.get("targetDispersionPct")),
        "rating_count": _peer_compare_num(
            distribution.get("total")
            or snapshot.get("totalRatingCount")
            or snapshot.get("ratingsTotal")
            or snapshot.get("total_rating_count")
        ),
        "availability": summary.get("availabilityStatus"),
    }


def _peer_compare_analyst_category(left: dict[str, Any] | None, right: dict[str, Any] | None, *, locked: bool) -> dict[str, Any]:
    if locked:
        return {"key": "analyst_consensus", "label": "Analysts", "locked": True, "required_plan": "premium", "edge": "even", "score": 0, "metrics": []}
    left_summary = _peer_compare_analyst_summary(left)
    right_summary = _peer_compare_analyst_summary(right)
    direction_edge = _peer_compare_edge_from_direction(left_summary.get("direction"), right_summary.get("direction"))
    upside_edge = _peer_compare_edge_from_metric(left_summary.get("consensus_upside"), right_summary.get("consensus_upside"), higher_better=True, abs_threshold=2.0)
    coverage_edge = _peer_compare_edge_from_metric(left_summary.get("rating_count"), right_summary.get("rating_count"), higher_better=True, abs_threshold=3.0)
    dispersion_edge = _peer_compare_edge_from_metric(left_summary.get("dispersion"), right_summary.get("dispersion"), higher_better=False, rel_threshold=0.15)
    sentiment_edge = _peer_compare_edge_from_metric(left_summary.get("weighted_rating"), right_summary.get("weighted_rating"), higher_better=True, abs_threshold=0.15)
    score = sum(
        1 if edge == "left" else -1 if edge == "right" else 0
        for edge in (direction_edge, upside_edge, coverage_edge, dispersion_edge, sentiment_edge)
    )
    return {
        "key": "analyst_consensus",
        "label": "Analysts",
        "edge": "left" if score > 0 else "right" if score < 0 else "even",
        "score": score,
        "metrics": [
            _peer_compare_metric("recommendation", "Recommendation", left_summary.get("direction"), right_summary.get("direction"), unit="text", edge=direction_edge),
            _peer_compare_metric("consensus_upside", "Consensus Upside", left_summary.get("consensus_upside"), right_summary.get("consensus_upside"), unit="percent", edge=upside_edge),
            _peer_compare_metric("rating_count", "Ratings", left_summary.get("rating_count"), right_summary.get("rating_count"), unit="integer", edge=coverage_edge),
            _peer_compare_metric("dispersion", "Target Dispersion", left_summary.get("dispersion"), right_summary.get("dispersion"), unit="percent", edge=dispersion_edge),
            _peer_compare_metric("weighted_rating", "Sentiment", left_summary.get("weighted_rating"), right_summary.get("weighted_rating"), unit="number", edge=sentiment_edge),
        ],
    }


def _peer_compare_institutional_category(left: dict[str, Any] | None, right: dict[str, Any] | None, *, locked: bool) -> dict[str, Any]:
    if locked:
        return {"key": "institutional_activity", "label": "Reported Institutional Activity", "locked": True, "required_plan": "pro", "edge": "even", "score": 0, "metrics": []}
    left = left if isinstance(left, dict) else {}
    right = right if isinstance(right, dict) else {}
    left_direction = _peer_compare_label(left.get("direction"))
    right_direction = _peer_compare_label(right.get("direction"))
    dir_edge = _peer_compare_edge_from_direction(left_direction, right_direction)
    net_edge = _peer_compare_edge_from_metric(_peer_compare_num(left.get("net_activity")), _peer_compare_num(right.get("net_activity")), higher_better=True, rel_threshold=0.1)
    score = sum(1 if edge == "left" else -1 if edge == "right" else 0 for edge in (dir_edge, net_edge))
    return {
        "key": "institutional_activity",
        "label": "Reported Institutional Activity",
        "edge": "left" if score > 0 else "right" if score < 0 else "even",
        "score": score,
        "metrics": [
            _peer_compare_metric("direction", "Direction", left_direction, right_direction, unit="text", edge=dir_edge),
            _peer_compare_metric("net_activity", "Net Activity", _peer_compare_num(left.get("net_activity")), _peer_compare_num(right.get("net_activity")), unit="number", edge=net_edge),
        ],
    }


def _peer_compare_options_category(left: dict[str, Any] | None, right: dict[str, Any] | None, *, locked: bool) -> dict[str, Any]:
    if locked:
        return {"key": "options_flow", "label": "Options Flow", "locked": True, "required_plan": "pro", "edge": "even", "score": 0, "metrics": []}
    left = left if isinstance(left, dict) else {}
    right = right if isinstance(right, dict) else {}
    left_direction = _peer_compare_label(left.get("direction"))
    right_direction = _peer_compare_label(right.get("direction"))
    dir_edge = _peer_compare_edge_from_direction(left_direction, right_direction)
    score_edge = _peer_compare_edge_from_metric(_peer_compare_num(left.get("score")), _peer_compare_num(right.get("score")), higher_better=True, abs_threshold=5.0)
    premium_edge = _peer_compare_edge_from_metric(_peer_compare_num(left.get("total_premium")), _peer_compare_num(right.get("total_premium")), higher_better=True, rel_threshold=0.1)
    score = sum(1 if edge == "left" else -1 if edge == "right" else 0 for edge in (dir_edge, score_edge, premium_edge))
    return {
        "key": "options_flow",
        "label": "Options Flow",
        "edge": "left" if score > 0 else "right" if score < 0 else "even",
        "score": score,
        "metrics": [
            _peer_compare_metric("direction", "Direction", left_direction, right_direction, unit="text", edge=dir_edge),
            _peer_compare_metric("score", "Flow Score", _peer_compare_num(left.get("score")), _peer_compare_num(right.get("score")), unit="integer", edge=score_edge),
            _peer_compare_metric("total_premium", "Premium", _peer_compare_num(left.get("total_premium")), _peer_compare_num(right.get("total_premium")), unit="currency", edge=premium_edge),
        ],
    }


def _peer_compare_confirmation_category(left: dict[str, Any] | None, right: dict[str, Any] | None, *, locked: bool) -> dict[str, Any]:
    if locked:
        return {"key": "confirmation_score", "label": "Confirmation Score", "locked": True, "required_plan": "premium", "edge": "even", "score": 0, "metrics": []}
    left = left if isinstance(left, dict) else {}
    right = right if isinstance(right, dict) else {}
    score_edge = _peer_compare_edge_from_metric(_peer_compare_num(left.get("score")), _peer_compare_num(right.get("score")), higher_better=True, abs_threshold=5.0)
    left_direction = _peer_compare_label(left.get("direction"))
    right_direction = _peer_compare_label(right.get("direction"))
    direction_edge = _peer_compare_edge_from_direction(left_direction, right_direction)
    score = (1 if score_edge == "left" else -1 if score_edge == "right" else 0) + (1 if direction_edge == "left" else -1 if direction_edge == "right" else 0)
    return {
        "key": "confirmation_score",
        "label": "Confirmation Score",
        "edge": "left" if score > 0 else "right" if score < 0 else "even",
        "score": score,
        "metrics": [
            _peer_compare_metric("score", "Score", _peer_compare_num(left.get("score")), _peer_compare_num(right.get("score")), unit="score", edge=score_edge),
            _peer_compare_metric("direction", "Direction", left_direction, right_direction, unit="text", edge=direction_edge),
        ],
    }


_PEER_COMPARE_TEASER_CATEGORIES = [
    ("business_quality", "Business Quality", "premium"),
    ("valuation", "Valuation", "premium"),
    ("price_volume", "Price / Volume", "premium"),
    ("congress_activity", "Congress Activity", "premium"),
    ("insider_activity", "Insider Activity", "premium"),
    ("government_contracts", "Government Contracts", "premium"),
    ("analyst_consensus", "Analysts", "premium"),
    ("confirmation_score", "Confirmation Score", "premium"),
    ("institutional_activity", "Reported Institutional Activity", "pro"),
    ("options_flow", "Options Flow", "pro"),
]


def _peer_compare_entitlement_rank(entitlements: Any, *, authenticated: bool) -> int:
    if not authenticated:
        return 0
    rank = getattr(entitlements, "rank", None)
    if isinstance(rank, int):
        return rank
    tier = str(getattr(entitlements, "tier", "") or "").strip().lower()
    return {"free": 0, "premium": 10, "pro": 20, "admin": 100}.get(tier, 0)


def _peer_compare_required_rank(required_plan: str | None) -> int:
    return {"free": 0, "premium": 10, "pro": 20, "admin": 100}.get(str(required_plan or "").strip().lower(), 10)


def _peer_compare_teaser_payload(
    db: Session,
    left: str,
    right: str,
    *,
    source_entitlements: dict[str, dict[str, Any]],
    required_plan: str,
    authenticated: bool,
    entitlements: Any = None,
) -> dict[str, Any]:
    left_f = _latest_compare_fundamentals_row(db, left)
    right_f = _latest_compare_fundamentals_row(db, right)
    unsupported = [
        symbol
        for symbol, fundamentals in ((left, left_f), (right, right_f))
        if not _peer_compare_symbol_supported(db, symbol, fundamentals)
    ]
    if unsupported:
        raise HTTPException(status_code=404, detail={"message": "Ticker symbol is not supported.", "symbols": unsupported})
    tier = str(getattr(entitlements, "tier", "") or ("free" if authenticated else "logged_out")).strip().lower()
    return {
        "status": "locked",
        "access": {
            "locked": True,
            "required_plan": required_plan,
            "authenticated": authenticated,
            "tier": tier,
        },
        "left": _peer_compare_identity(db, left, left_f),
        "right": _peer_compare_identity(db, right, right_f),
        "lookback_days": 30,
        "source_entitlements": source_entitlements,
        "call": {
            "winner": "even",
            "symbol": None,
            "score": None,
            "summary": f"Compare is a {required_plan.title()} feature.",
            "drivers": [],
            "methodology": f"Locked until {required_plan.title()}.",
        },
        "categories": [
            {
                "key": key,
                "label": label,
                "locked": True,
                "required_plan": required_plan if plan == "premium" else plan,
                "edge": "even",
                "score": None,
                "metrics": [],
            }
            for key, label, plan in _PEER_COMPARE_TEASER_CATEGORIES
        ],
        "tradeoffs": [],
        "notes": [
            f"{required_plan.title()} unlocks the full comparison, Walnut verdict, and proprietary confirmation-score analysis.",
            "Pro adds institutional activity and options-flow evidence.",
        ],
    }


def _peer_compare_call(left_symbol: str, right_symbol: str, categories: list[dict[str, Any]]) -> dict[str, Any]:
    weighted = 0.0
    used = []
    directional_contributions: list[tuple[dict[str, Any], float]] = []
    for category in categories:
        if category.get("locked"):
            continue
        edge = category.get("edge")
        if edge not in {"left", "right"}:
            continue
        weight = float(_PEER_COMPARE_CATEGORY_WEIGHTS.get(str(category.get("key")), 1.0))
        direction = 1.0 if edge == "left" else -1.0
        if category.get("key") == "confirmation_score":
            score_units = max(1.0, abs(_peer_compare_num(category.get("score")) or 0.0))
            contribution = direction * weight * score_units
        else:
            contribution = direction * weight
        weighted += contribution
        used.append(category)
        directional_contributions.append((category, contribution))
    if weighted > 0:
        winner = "left"
    elif weighted < 0:
        winner = "right"
    elif directional_contributions:
        # An exact aggregate tie should not erase the strongest material edge.
        # `max` preserves category order for equal contributions, keeping this deterministic.
        _, contribution = max(directional_contributions, key=lambda item: abs(item[1]))
        winner = "left" if contribution > 0 else "right"
    else:
        winner = "even"
    leader = left_symbol if winner == "left" else right_symbol if winner == "right" else None
    top_edges = [item for item in used if item.get("edge") == winner][:3] if winner in {"left", "right"} else []
    drivers = [str(item.get("label")) for item in top_edges]
    if winner == "even":
        summary = f"{left_symbol} and {right_symbol} are too close to call on the currently visible evidence."
    else:
        summary = f"{leader} has the cleaner setup on the currently visible evidence."
    return {
        "winner": winner,
        "symbol": leader,
        "score": round(weighted, 2),
        "summary": summary,
        "drivers": drivers,
        "methodology": "Weighted category call with materiality thresholds; any net material edge produces a call, exact offsets resolve to the strongest directional category, and gated categories are excluded until entitled.",
    }


def _build_peer_compare_payload(
    db: Session,
    left_symbol: str,
    right_symbol: str,
    *,
    entitlements: Any = None,
    authenticated: bool = False,
) -> dict[str, Any]:
    left = normalize_symbol(left_symbol)
    right = normalize_symbol(right_symbol)
    if not left or not right:
        raise HTTPException(status_code=422, detail="Both ticker symbols are required.")
    if left == right:
        raise HTTPException(status_code=422, detail="Choose two different ticker symbols.")

    source_entitlements = _ticker_context_source_entitlements(entitlements, authenticated=authenticated)
    required_plan = required_tier_for_feature(db, "peer_compare")
    if _peer_compare_entitlement_rank(entitlements, authenticated=authenticated) < _peer_compare_required_rank(required_plan):
        return _peer_compare_teaser_payload(
            db,
            left,
            right,
            source_entitlements=source_entitlements,
            required_plan=required_plan,
            authenticated=authenticated,
            entitlements=entitlements,
        )
    confirmation_locked = bool((source_entitlements.get("signals") or {}).get("locked"))
    analyst_locked = bool((source_entitlements.get("analyst_consensus") or {}).get("locked"))
    institutional_locked = bool((source_entitlements.get("institutional_activity") or {}).get("locked"))
    options_locked = bool((source_entitlements.get("options_flow") or {}).get("locked"))

    left_f = _latest_compare_fundamentals_row(db, left)
    right_f = _latest_compare_fundamentals_row(db, right)
    unsupported = [
        symbol
        for symbol, fundamentals in ((left, left_f), (right, right_f))
        if not _peer_compare_symbol_supported(db, symbol, fundamentals)
    ]
    if unsupported:
        raise HTTPException(status_code=404, detail={"message": "Ticker symbol is not supported.", "symbols": unsupported})

    left_identity = _peer_compare_identity(db, left, left_f)
    right_identity = _peer_compare_identity(db, right, right_f)
    left_financial_fallbacks = _peer_compare_financials_fallbacks(db, left)
    right_financial_fallbacks = _peer_compare_financials_fallbacks(db, right)
    left_pv = _ticker_price_volume_summary(db, left)
    right_pv = _ticker_price_volume_summary(db, right)
    left_congress = _peer_compare_trade_summary(db, left, "congress_trade", lookback_days=30)
    right_congress = _peer_compare_trade_summary(db, right, "congress_trade", lookback_days=30)
    left_insiders = _peer_compare_trade_summary(db, left, "insider_trade", lookback_days=30)
    right_insiders = _peer_compare_trade_summary(db, right, "insider_trade", lookback_days=30)
    left_gov = get_government_contracts_summary(db, left, lookback_days=30, min_amount=1_000_000)
    right_gov = get_government_contracts_summary(db, right, lookback_days=30, min_amount=1_000_000)
    analyst_items: dict[str, Any] = {}
    if not analyst_locked:
        try:
            analyst_compare = compare_consensus_payload(db, [left, right], max_symbols=2, include_details=True)
            analyst_items = analyst_compare.get("items") if isinstance(analyst_compare.get("items"), dict) else {}
        except Exception:
            db.rollback()
            logger.debug("peer_compare_analyst_consensus_failed left=%s right=%s", left, right, exc_info=True)
            analyst_items = {}

    left_confirmation = None
    right_confirmation = None
    left_institutional = None
    right_institutional = None
    left_options = None
    right_options = None
    if not (confirmation_locked and institutional_locked and options_locked):
        left_context = _ticker_confirmation_context(db, left)
        right_context = _ticker_confirmation_context(db, right)
        if not confirmation_locked:
            left_confirmation = _redact_locked_ticker_confirmation_sources(left_context.get("confirmation_score_bundle") or {}, source_entitlements)
            right_confirmation = _redact_locked_ticker_confirmation_sources(right_context.get("confirmation_score_bundle") or {}, source_entitlements)
        if not institutional_locked:
            left_institutional = left_context.get("institutional_activity_summary")
            right_institutional = right_context.get("institutional_activity_summary")
        if not options_locked:
            left_options = left_context.get("options_flow_summary")
            right_options = right_context.get("options_flow_summary")

    categories = [
        _peer_compare_business_category(left_f, right_f, left_fallbacks=left_financial_fallbacks, right_fallbacks=right_financial_fallbacks),
        _peer_compare_valuation_category(left_f, right_f, left_fallbacks=left_financial_fallbacks, right_fallbacks=right_financial_fallbacks),
        _peer_compare_price_volume_category(left_pv, right_pv),
        _peer_compare_trade_category("congress_activity", "Congress Activity", left_congress, right_congress),
        _peer_compare_trade_category("insider_activity", "Insider Activity", left_insiders, right_insiders),
        _peer_compare_government_category(left_gov, right_gov),
        _peer_compare_analyst_category(analyst_items.get(left), analyst_items.get(right), locked=analyst_locked),
        _peer_compare_institutional_category(left_institutional, right_institutional, locked=institutional_locked),
        _peer_compare_options_category(left_options, right_options, locked=options_locked),
        _peer_compare_confirmation_category(left_confirmation, right_confirmation, locked=confirmation_locked),
    ]

    notes = []
    for category in categories:
        if category.get("locked"):
            notes.append(f"{category.get('label')} is locked for this plan and excluded from the call.")
            continue
        if not category.get("metrics"):
            notes.append(f"{category.get('label')} has limited data for this comparison.")
    category_by_key = {str(category.get("key")): category for category in categories}
    analyst_edge = category_by_key.get("analyst_consensus", {}).get("edge")
    confirmation_edge = category_by_key.get("confirmation_score", {}).get("edge")
    if analyst_edge in {"left", "right"} and confirmation_edge in {"left", "right"}:
        if analyst_edge == confirmation_edge:
            notes.append("Analyst consensus agrees with Walnut confirmation on the stronger setup for this pair.")
        else:
            notes.append("Analyst consensus diverges from Walnut confirmation; review source drivers before treating either side as decisive.")
    call = _peer_compare_call(left, right, categories)
    return {
        "status": "ok",
        "left": left_identity,
        "right": right_identity,
        "lookback_days": 30,
        "source_entitlements": source_entitlements,
        "call": call,
        "categories": categories,
        "tradeoffs": [
            category.get("label")
            for category in categories
            if not category.get("locked") and category.get("edge") in {"left", "right"} and category.get("edge") != call.get("winner")
        ][:4],
        "notes": notes,
    }


@app.get("/api/compare/{left_symbol}/{right_symbol}")
def peer_compare(left_symbol: str, right_symbol: str, request: Request, db: Session = Depends(get_db)):
    user = current_user(db, request, required=False)
    entitlements = current_entitlements(request, db) if user is not None else None
    return _build_peer_compare_payload(
        db,
        left_symbol,
        right_symbol,
        entitlements=entitlements,
        authenticated=user is not None,
    )


def _redact_locked_ticker_confirmation_sources(
    bundle: dict[str, Any],
    source_entitlements: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    premium_locked = {
        source
        for source in ("signals",)
        if bool((source_entitlements.get(source) or {}).get("locked"))
    }
    pro_locked = {
        source
        for source in ("options_flow", "institutional_activity", "macro_positioning")
        if bool((source_entitlements.get(source) or {}).get("locked"))
    }
    raw_sources = bundle.get("sources") if isinstance(bundle.get("sources"), dict) else {}
    raw_macro = raw_sources.get("macro_positioning") if isinstance(raw_sources.get("macro_positioning"), dict) else {}
    if raw_macro.get("present") is not True:
        pro_locked.discard("macro_positioning")
    redacted = bundle
    if premium_locked:
        redacted = redact_confirmation_bundle_sources(
            redacted,
            premium_locked,
            lock_state="premium_locked",
            required_plan="premium",
        )
    if pro_locked:
        redacted = redact_confirmation_bundle_sources(
            redacted,
            pro_locked,
            lock_state="pro_locked",
            required_plan="pro",
        )
    return redacted


_TICKER_CONFIRMATION_SOURCE_ORDER = (
    "congress",
    "insiders",
    "signals",
    "analysts",
    "price_volume",
    "fundamentals",
    "options_flow",
    "government_contracts",
    "institutional_activity",
    "macro_positioning",
)


def _merge_authorized_signal_context_into_confirmation_bundle(
    bundle: dict[str, Any],
    signal_context: dict[str, Any] | None,
    source_entitlements: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    # A filtered/paginated signal card must not replace the shared scoring
    # evidence after scoring (or change Premium scores during redaction).
    if isinstance(bundle, dict) and bundle.get("score_context_version"):
        return bundle
    if not isinstance(bundle, dict) or not isinstance(signal_context, dict):
        return bundle
    if bool((source_entitlements.get("signals") or {}).get("locked")):
        return bundle
    if str(signal_context.get("status") or "").strip().lower() != "active":
        return bundle

    signal_bundle = confirmation_score_bundle_from_source_contexts(
        str(bundle.get("ticker") or ""),
        lookback_days=max(1, min(int(bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365)),
        source_contexts={"signals": signal_context},
    )
    signal_source = (
        signal_bundle.get("sources", {}).get("signals")
        if isinstance(signal_bundle.get("sources"), dict)
        else None
    )
    if not isinstance(signal_source, dict) or signal_source.get("present") is not True:
        return bundle

    merged = copy.deepcopy(bundle)
    sources = merged.setdefault("sources", {})
    if not isinstance(sources, dict):
        return bundle
    sources["signals"] = signal_source

    active_sources = merged.get("active_sources")
    if not isinstance(active_sources, list):
        active_sources = []
    active = {source for source in active_sources if isinstance(source, str)}
    active.add("signals")
    merged["active_sources"] = [source for source in _TICKER_CONFIRMATION_SOURCE_ORDER if source in active]

    source_details = merged.get("source_details")
    if not isinstance(source_details, dict):
        source_details = {}
    signal_detail = next(
        (
            value
            for value in (signal_source.get("detail"), signal_source.get("summary"), signal_source.get("label"))
            if isinstance(value, str) and value.strip()
        ),
        "Signal conviction active",
    )
    source_details["signals"] = signal_detail
    merged["source_details"] = source_details
    recomputed = confirmation_score_bundle_from_source_payloads(
        str(bundle.get("ticker") or ""),
        lookback_days=max(1, min(int(bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365)),
        sources_payload=sources,
    )
    return {**merged, **recomputed, "sources": {
        key: {**sources.get(key, {}), **source}
        for key, source in recomputed["sources"].items()
    }}


def _merge_fresh_public_contexts_into_confirmation_bundle(
    bundle: dict[str, Any],
    source_contexts: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if isinstance(bundle, dict) and bundle.get("score_context_version"):
        return bundle
    if not isinstance(bundle, dict) or not isinstance(source_contexts, dict):
        return bundle
    fresh_bundle = confirmation_score_bundle_from_source_contexts(
        str(bundle.get("ticker") or ""),
        lookback_days=max(1, min(int(bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365)),
        source_contexts=source_contexts,
    )
    fresh_sources = fresh_bundle.get("sources") if isinstance(fresh_bundle.get("sources"), dict) else {}
    existing_sources = bundle.get("sources") if isinstance(bundle.get("sources"), dict) else {}
    if not isinstance(existing_sources, dict):
        return bundle

    merged_sources = copy.deepcopy(existing_sources)
    for key in ("congress", "insiders", "price_volume", "fundamentals", "government_contracts"):
        source = fresh_sources.get(key) if isinstance(fresh_sources, dict) else None
        if isinstance(source, dict):
            merged_sources[key] = source
    for key in ("signals",):
        source = fresh_sources.get(key) if isinstance(fresh_sources, dict) else None
        if isinstance(source, dict) and source.get("present") is True:
            merged_sources[key] = source

    recomputed = confirmation_score_bundle_from_source_payloads(
        str(bundle.get("ticker") or ""),
        lookback_days=max(1, min(int(bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365)),
        sources_payload=merged_sources,
    )
    existing_redacted = bundle.get("redacted_sources")
    if isinstance(existing_redacted, list):
        recomputed["redacted_sources"] = existing_redacted
    return recomputed


def _institutional_summary_is_unavailable(summary: Any) -> bool:
    if not isinstance(summary, dict):
        return True
    status = str(summary.get("status") or "").strip().lower()
    return status in {"not_configured", "unavailable", "disabled", "provider_error", "error"}


def _mark_institutional_unavailable_in_confirmation_bundle(
    bundle: dict[str, Any],
    institutional_summary: Any,
    source_entitlements: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if not isinstance(bundle, dict):
        return bundle
    if bool((source_entitlements.get("institutional_activity") or {}).get("locked")):
        return bundle
    if not _institutional_summary_is_unavailable(institutional_summary):
        return bundle

    merged = copy.deepcopy(bundle)
    sources = merged.setdefault("sources", {})
    if not isinstance(sources, dict):
        return bundle
    reason = (
        str(institutional_summary.get("status") or "unavailable").strip().lower()
        if isinstance(institutional_summary, dict)
        else "unavailable"
    )
    sources["institutional_activity"] = {
        "present": False,
        "direction": "neutral",
        "strength": 0,
        "quality": 0,
        "freshness_days": None,
        "label": "Institutional Activity unavailable",
        "score_contribution": 0,
        "detail": "No institutional activity data is available.",
        "summary": "Institutional Activity is unavailable.",
        "status": "unavailable",
        "reason": reason,
    }

    active_sources = merged.get("active_sources")
    if isinstance(active_sources, list):
        merged["active_sources"] = [source for source in active_sources if source != "institutional_activity"]
    source_details = merged.get("source_details")
    if not isinstance(source_details, dict):
        source_details = {}
    source_details["institutional_activity"] = "Institutional activity is unavailable."
    merged["source_details"] = source_details
    recomputed = confirmation_score_bundle_from_source_payloads(
        str(bundle.get("ticker") or ""),
        lookback_days=max(1, min(int(bundle.get("lookback_days") or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365)),
        sources_payload=sources,
    )
    return {**merged, **recomputed, "sources": {
        key: {**sources.get(key, {}), **source}
        for key, source in recomputed["sources"].items()
    }}


@app.get("/api/tickers/{symbol}/signals-summary")
def ticker_signals_summary(
    request: Request,
    symbol: str,
    side: str = Query("all", pattern="^(all|buy|sell|buy_or_sell|award|inkind|exempt)$"),
    limit: int = Query(3, ge=1, le=3),
    lookback_days: int = Query(30, ge=1, le=365),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_signals_summary")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        normalized_symbol = normalize_symbol(symbol)
        if not normalized_symbol:
            raise HTTPException(status_code=422, detail="Ticker symbol is required")
        logger.info("api_inactive_lightweight_response endpoint=ticker_signals_summary symbol=%s", normalized_symbol)
        return _ticker_context_bundle_bot_payload(normalized_symbol)["signals_summary"]
    started_at = perf_counter()
    auth_started_at = perf_counter()
    user = current_user(db, request, required=False)
    is_authenticated = user is not None
    entitlements = current_entitlements(request, db) if is_authenticated else None
    source_entitlements = _ticker_context_source_entitlements(entitlements, authenticated=is_authenticated)
    can_view_signal_details = not bool(source_entitlements["signals"]["locked"])
    auth_ms = (perf_counter() - auth_started_at) * 1000
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    requested_lookback_days = max(1, min(int(lookback_days or CONFIRMATION_SIGNAL_WINDOW_DAYS), 365))
    effective_window_days = CONFIRMATION_SIGNAL_WINDOW_DAYS
    entitlement_variant = (
        "pro"
        if not source_entitlements["options_flow"]["locked"]
        else "premium"
        if can_view_signal_details
        else "free"
        if is_authenticated
        else "logged_out"
    )
    effective_tier = getattr(entitlements, "tier", None) if entitlements is not None else ("free" if is_authenticated else "logged_out")
    effective_tier = str(effective_tier or "free")
    effective_is_admin = effective_tier == "admin" or getattr(user, "role", None) == "admin"
    cache_key = (
        f"signals-summary:{normalized_symbol}:{effective_window_days}:{requested_lookback_days}:"
        f"{side}:{limit}:{entitlement_variant}"
    )
    cache_started_at = perf_counter()
    cached = _ticker_response_cache_get(_TICKER_SIGNALS_SUMMARY_CACHE, cache_key)
    cache_ms = (perf_counter() - cache_started_at) * 1000
    if cached is not None:
        _log_ticker_signals_summary_response(symbol=normalized_symbol, payload=cached, started_at=started_at)
        _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="signals-summary", payload=cached, started_at=started_at)
        _log_ticker_signals_summary_timing(
            symbol=normalized_symbol,
            started_at=started_at,
            effective_tier=effective_tier,
            is_admin=effective_is_admin,
            entitlement_variant=entitlement_variant,
            cache_hit=True,
            auth_ms=auth_ms,
            cache_ms=cache_ms,
        )
        return cached
    with _TICKER_SIGNALS_SUMMARY_INFLIGHT_LOCK:
        inflight_state = _TICKER_SIGNALS_SUMMARY_INFLIGHT.get(cache_key)
        if inflight_state is None:
            inflight_state = {"event": threading.Event(), "result": None, "error": None}
            _TICKER_SIGNALS_SUMMARY_INFLIGHT[cache_key] = inflight_state
            inflight_leader = True
        else:
            inflight_leader = False

    if not inflight_leader:
        wait_seconds = float(os.getenv("TICKER_SIGNALS_SUMMARY_DEDUPE_WAIT_SECONDS", "6") or 6)
        if inflight_state["event"].wait(timeout=wait_seconds):
            if inflight_state.get("error") is not None:
                raise inflight_state["error"]
            if inflight_state.get("result") is not None:
                payload = copy.deepcopy(inflight_state["result"])
                _log_ticker_signals_summary_response(symbol=normalized_symbol, payload=payload, started_at=started_at)
                _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="signals-summary", payload=payload, started_at=started_at)
                _log_ticker_signals_summary_timing(
                    symbol=normalized_symbol,
                    started_at=started_at,
                    effective_tier=effective_tier,
                    is_admin=effective_is_admin,
                    entitlement_variant=entitlement_variant,
                    cache_hit=True,
                    auth_ms=auth_ms,
                    cache_ms=cache_ms,
                )
                return payload
        logger.info("ticker_signals_summary_dedupe_timeout symbol=%s side=%s limit=%s", normalized_symbol, side, limit)

    try:
        signals_query_ms = 0.0
        if can_view_signal_details:
            signals_query_started_at = perf_counter()
            items = _query_unified_signals(
                db=db,
                mode="all",
                sort="smart",
                limit=limit,
                offset=0,
                baseline_days=365,
                congress_recent_days=effective_window_days,
                insider_recent_days=effective_window_days,
                congress_min_baseline_count=CONGRESS_SIGNAL_DEFAULTS["min_baseline_count"],
                insider_min_baseline_count=INSIDER_DEFAULTS["min_baseline_count"],
                congress_multiple=CONGRESS_SIGNAL_DEFAULTS["multiple"],
                insider_multiple=INSIDER_DEFAULTS["multiple"],
                congress_min_amount=CONGRESS_SIGNAL_DEFAULTS["min_amount"],
                insider_min_amount=INSIDER_DEFAULTS["min_amount"],
                min_smart_score=None,
                side=side,
                symbol=normalized_symbol,
            )
            signals_query_ms = (perf_counter() - signals_query_started_at) * 1000
            rows = [_public_signal_row(item) for item in items[:limit]]
        else:
            rows = []
        latest_score = next(
            (
                row.get("smart_score")
                for row in sorted(rows, key=lambda row: str(row.get("ts") or ""), reverse=True)
                if isinstance(row.get("smart_score"), (int, float))
            ),
            None,
        )
        source_context_started_at = perf_counter()
        source_contexts = build_ticker_signals_summary_contexts_from_cache(
            normalized_symbol,
            window_days=requested_lookback_days,
            db=db,
            signal_rows=rows,
            latest_signal_score=latest_score,
        )
        source_contexts = _normalize_ticker_source_contexts(normalized_symbol, source_contexts)
        source_context_ms = (perf_counter() - source_context_started_at) * 1000
        if not can_view_signal_details:
            source_contexts["signals"] = {
                "status": "premium_locked",
                "direction": "neutral",
                "title": "Premium feature",
                "subtitle": "Signal stack unlocks with Premium.",
                "recent_count": 0,
                "latest_score": None,
            }
        confirmation_started_at = perf_counter()
        if not is_authenticated:
            confirmation_score_bundle = confirmation_score_bundle_from_source_contexts(
                normalized_symbol,
                lookback_days=effective_window_days,
                source_contexts=source_contexts,
            )
            confirmation_score_bundle = _redact_locked_ticker_confirmation_sources(
                confirmation_score_bundle,
                source_entitlements,
            )
            slim_confirmation = slim_confirmation_score_bundle(confirmation_score_bundle)
            signal_freshness = slim_confirmation["signal_freshness"]
            has_canonical_activity = int(slim_confirmation.get("confirmation_source_count") or 0) > 0
        else:
            # Keep ticker confirmation aligned with the screener's lower-level score context.
            confirmation_context = _ticker_confirmation_context(db, normalized_symbol)
            confirmation_score_bundle = confirmation_context["confirmation_score_bundle"]
            confirmation_score_bundle = _merge_fresh_public_contexts_into_confirmation_bundle(
                confirmation_score_bundle,
                source_contexts,
            )
            confirmation_score_bundle = _merge_authorized_signal_context_into_confirmation_bundle(
                confirmation_score_bundle,
                source_contexts.get("signals"),
                source_entitlements,
            )
            confirmation_score_bundle = _mark_institutional_unavailable_in_confirmation_bundle(
                confirmation_score_bundle,
                confirmation_context.get("institutional_activity_summary"),
                source_entitlements,
            )
            confirmation_score_bundle = _redact_locked_ticker_confirmation_sources(
                confirmation_score_bundle,
                source_entitlements,
            )
            slim_confirmation = slim_confirmation_score_bundle(confirmation_score_bundle)
            signal_freshness = slim_confirmation["signal_freshness"]
            has_canonical_activity = int(slim_confirmation.get("confirmation_source_count") or 0) > 0
        confirmation_ms = (perf_counter() - confirmation_started_at) * 1000
        payload = {
            "symbol": normalized_symbol,
            "status": "ok" if rows or has_canonical_activity else "no_data",
            "lookback_days": effective_window_days,
            "effective_window_days": effective_window_days,
            "updated_at": _dt_iso(datetime.now(timezone.utc)),
            "price_volume": source_contexts["price_volume"],
            "fundamentals": source_contexts["fundamentals"],
            "insiders": source_contexts["insiders"],
            "congress": source_contexts["congress"],
            "signals": source_contexts["signals"],
            "government_contracts": source_contexts["government_contracts"],
            "macro_positioning": source_contexts["macro_positioning"],
            "source_entitlements": source_entitlements,
            "confirmation_score_bundle": confirmation_score_bundle,
            "signal_freshness": signal_freshness,
            "latest_signal_score": latest_score,
            "recent_count": len(rows),
            "recent_signal_count": len(rows),
            "rows": rows,
            "items": rows,
        }
        _log_ticker_signals_summary_response(symbol=normalized_symbol, payload=payload, started_at=started_at)
        _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="signals-summary", payload=payload, started_at=started_at)
        _log_ticker_signals_summary_timing(
            symbol=normalized_symbol,
            started_at=started_at,
            effective_tier=effective_tier,
            is_admin=effective_is_admin,
            entitlement_variant=entitlement_variant,
            cache_hit=False,
            auth_ms=auth_ms,
            signals_query_ms=signals_query_ms,
            source_context_ms=source_context_ms,
            confirmation_ms=confirmation_ms,
            cache_ms=cache_ms,
        )
        payload = _ticker_response_cache_set(
            _TICKER_SIGNALS_SUMMARY_CACHE,
            cache_key,
            payload,
            ttl_seconds=_ticker_signals_summary_cache_ttl_seconds(),
        )
        if inflight_leader:
            inflight_state["result"] = copy.deepcopy(payload)
        return payload
    except Exception as exc:
        if inflight_leader:
            inflight_state["error"] = exc
        raise
    finally:
        if inflight_leader:
            inflight_state["event"].set()
            with _TICKER_SIGNALS_SUMMARY_INFLIGHT_LOCK:
                _TICKER_SIGNALS_SUMMARY_INFLIGHT.pop(cache_key, None)


@app.get("/api/ticker/{symbol}/macro-positioning")
def ticker_macro_positioning(
    request: Request,
    symbol: str,
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_macro_positioning")
    if prefetch_response is not None:
        return prefetch_response
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    user = current_user(db, request, required=False)
    entitlements = current_entitlements(request, db) if user is not None else None
    source_entitlements = _ticker_context_source_entitlements(entitlements, authenticated=user is not None)
    if bool((source_entitlements.get("macro_positioning") or {}).get("locked")):
        summary = get_macro_positioning_summary(db, normalized_symbol)
        if summary.get("active") is True:
            return locked_macro_positioning_summary(normalized_symbol)
        return unavailable_macro_positioning_summary(normalized_symbol, status=str(summary.get("status") or "unavailable"))
    summary = get_macro_positioning_summary(db, normalized_symbol)
    if summary.get("status") == "unavailable":
        return unavailable_macro_positioning_summary(normalized_symbol, status="unavailable")
    return summary


@app.get("/api/tickers/{symbol}/government-contracts")
def ticker_government_contracts(
    request: Request,
    symbol: str,
    lookback_days: int = Query(365, ge=1, le=1095),
    min_amount: float = Query(1_000_000, ge=0),
    limit: int = Query(10, ge=1, le=100),
    page: int = Query(0, ge=0, le=1000),
    db: Session = Depends(get_db),
):
    normalized_symbol = normalize_symbol(symbol)
    bounded_limit = max(1, min(int(limit or 10), 100))
    bounded_page = max(0, int(page or 0))
    bounded_lookback_days = max(1, min(int(lookback_days or 365), 1095))
    minimum_amount = max(float(min_amount or 0), 0.0)
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_government_contracts")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=ticker_government_contracts symbol=%s", normalized_symbol or symbol)
        return {
            "symbol": normalized_symbol,
            "status": "skipped",
            "source_status": "skipped",
            "lookback_days": bounded_lookback_days,
            "cutoff_date": (date.today() - timedelta(days=bounded_lookback_days)).isoformat(),
            "min_amount": minimum_amount,
            "page": bounded_page,
            "limit": bounded_limit,
            "total": 0,
            "has_next": False,
            "contract_count": 0,
            "total_award_amount": 0.0,
            "largest_award_amount": None,
            "latest_award_date": None,
            "top_agency": None,
            "items": [],
        }
    acquired = _TICKER_WIDGET_SEMAPHORE.acquire(timeout=max(_HEAVY_ROUTE_WAIT_SECONDS, 0))
    if not acquired:
        logger.warning(
            "api_degraded endpoint=/api/tickers/%s/government-contracts error=heavy_route_saturated",
            normalized_symbol or symbol,
        )
        return {
            "symbol": normalized_symbol,
            "status": "unavailable",
            "source_status": "busy",
            "lookback_days": bounded_lookback_days,
            "cutoff_date": (date.today() - timedelta(days=bounded_lookback_days)).isoformat(),
            "min_amount": minimum_amount,
            "page": bounded_page,
            "limit": bounded_limit,
            "total": 0,
            "has_next": False,
            "contract_count": 0,
            "total_award_amount": 0.0,
            "largest_award_amount": None,
            "latest_award_date": None,
            "top_agency": None,
            "items": [],
        }
    try:
        return get_government_contracts_for_symbol(
            db,
            symbol,
            lookback_days=lookback_days,
            min_amount=min_amount,
            limit=limit,
            page=page,
        )
    finally:
        _TICKER_WIDGET_SEMAPHORE.release()


@app.get("/api/departments")
def government_departments(db: Session = Depends(get_db)):
    return list_departments(db)


@app.get("/api/departments/{slug}")
def government_department_profile(
    slug: str,
    limit: int = Query(10, ge=1, le=50),
    db: Session = Depends(get_db),
):
    profile = get_department_profile(db, slug, limit=limit)
    if profile is None:
        raise HTTPException(status_code=404, detail="Department not found")
    return profile


def _ticker_chart_date_key(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    raw = str(value).strip()
    if not raw:
        return None
    day = raw[:10]
    try:
        parsed = datetime.strptime(day, "%Y-%m-%d")
    except ValueError:
        return None
    return parsed.strftime("%Y-%m-%d")


def _ticker_chart_payload(event: Event) -> dict:
    try:
        parsed = json.loads(event.payload_json or "{}")
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _ticker_chart_text(*values) -> str | None:
    for value in values:
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _ticker_chart_numeric(*values) -> float | None:
    for value in values:
        if isinstance(value, (int, float)):
            parsed = float(value)
            if parsed == parsed:
                return parsed
        if isinstance(value, str):
            cleaned = value.replace("$", "").replace(",", "").strip()
            if not cleaned:
                continue
            try:
                parsed = float(cleaned)
            except ValueError:
                continue
            if parsed == parsed:
                return parsed
    return None


def _ticker_chart_contract_details(payload: dict) -> tuple[str | None, float | None, str | None]:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    nested_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
    agency = _ticker_chart_text(
        payload.get("awarding_agency"),
        payload.get("awardingAgency"),
        nested_payload.get("awarding_agency"),
        nested_payload.get("awardingAgency"),
        payload.get("agency"),
        nested_payload.get("agency"),
        raw.get("awarding_agency"),
        raw.get("awardingAgency"),
        raw.get("agency"),
    )
    amount = _ticker_chart_numeric(
        payload.get("obligated_amount"),
        payload.get("obligatedAmount"),
        payload.get("transaction_obligated_amount"),
        payload.get("transactionObligatedAmount"),
        payload.get("award_amount"),
        payload.get("awardAmount"),
        nested_payload.get("award_amount"),
        nested_payload.get("awardAmount"),
        payload.get("amount"),
        nested_payload.get("amount"),
        raw.get("award_amount"),
        raw.get("awardAmount"),
        raw.get("amount"),
    )
    description = _ticker_chart_text(
        payload.get("description"),
        nested_payload.get("description"),
        payload.get("summary"),
        nested_payload.get("summary"),
        payload.get("title"),
        nested_payload.get("title"),
        raw.get("description"),
        raw.get("summary"),
        raw.get("title"),
    )
    return agency, amount, description


def _ticker_chart_contract_day(event: Event, payload: dict) -> str | None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    nested_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
    for value in (
        payload.get("action_date"),
        payload.get("actionDate"),
        nested_payload.get("action_date"),
        nested_payload.get("actionDate"),
        raw.get("action_date"),
        raw.get("actionDate"),
        payload.get("report_date"),
        payload.get("reportDate"),
        nested_payload.get("report_date"),
        nested_payload.get("reportDate"),
        raw.get("report_date"),
        raw.get("reportDate"),
        payload.get("award_date"),
        payload.get("awardDate"),
        nested_payload.get("award_date"),
        nested_payload.get("awardDate"),
        raw.get("award_date"),
        raw.get("awardDate"),
        payload.get("period_start"),
        payload.get("periodStart"),
        nested_payload.get("period_start"),
        nested_payload.get("periodStart"),
        raw.get("period_start"),
        raw.get("periodStart"),
        event.event_date,
        event.ts,
    ):
        day = _ticker_chart_date_key(value)
        if day:
            return day
    return None


def _ticker_chart_event_day(event: Event, payload: dict) -> str | None:
    if event.event_type in GOVERNMENT_CONTRACT_EVENT_TYPES:
        return _ticker_chart_contract_day(event, payload)
    if event.event_type == "congress_trade":
        raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
        nested_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
        for value in (
            payload.get("trade_date"),
            payload.get("tradeDate"),
            payload.get("transaction_date"),
            payload.get("transactionDate"),
            nested_payload.get("trade_date"),
            nested_payload.get("tradeDate"),
            nested_payload.get("transaction_date"),
            nested_payload.get("transactionDate"),
            raw.get("trade_date"),
            raw.get("tradeDate"),
            raw.get("transaction_date"),
            raw.get("transactionDate"),
        ):
            day = _ticker_chart_date_key(value)
            if day:
                return day
    return ticker_event_date_key(event)


def _ticker_chart_report_day(event: Event, payload: dict) -> str | None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    nested_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
    for value in (
        payload.get("report_date"),
        payload.get("reportDate"),
        payload.get("filing_date"),
        payload.get("filingDate"),
        payload.get("disclosure_date"),
        payload.get("disclosureDate"),
        nested_payload.get("report_date"),
        nested_payload.get("reportDate"),
        nested_payload.get("filing_date"),
        nested_payload.get("filingDate"),
        nested_payload.get("disclosure_date"),
        nested_payload.get("disclosureDate"),
        raw.get("report_date"),
        raw.get("reportDate"),
        raw.get("filing_date"),
        raw.get("filingDate"),
        raw.get("disclosure_date"),
        raw.get("disclosureDate"),
        event.event_date,
        event.ts,
    ):
        day = _ticker_chart_date_key(value)
        if day:
            return day
    return None


def _ticker_chart_insider_actor(event: Event, payload: dict) -> str:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    insider = payload.get("insider") if isinstance(payload.get("insider"), dict) else {}
    return (
        _ticker_chart_text(
            payload.get("insider_name"),
            insider.get("name"),
            raw.get("reportingName"),
            raw.get("reportingOwnerName"),
            raw.get("ownerName"),
            event.member_name,
        )
        or "Unknown insider"
    )


def _ticker_chart_marker_side(trade_type: str | None) -> str | None:
    normalized = normalize_trade_side(trade_type)
    if normalized == "purchase":
        return "buy"
    if normalized == "sale":
        return "sell"
    return normalized


def _ticker_chart_event_marker(event: Event, *, start_key: str, end_key: str) -> dict | None:
    if event.event_type not in {"congress_trade", "insider_trade", *GOVERNMENT_CONTRACT_EVENT_TYPES}:
        return None
    payload = _ticker_chart_payload(event)
    day = _ticker_chart_event_day(event, payload)
    if not day or day < start_key or day > end_key:
        return None

    if event.event_type in GOVERNMENT_CONTRACT_EVENT_TYPES:
        agency, amount, description = _ticker_chart_contract_details(payload)
        is_funding_action = (
            payload.get("event_subtype") == "funding_action"
            or payload.get("modification_number") is not None
            or payload.get("action_date") is not None
        )
        marker_amount = amount
        if marker_amount is None and event.amount_max is not None:
            marker_amount = float(event.amount_max)
        if marker_amount is None and event.amount_min is not None:
            marker_amount = float(event.amount_min)
        return {
            "id": f"government-contract-{event.id}",
            "event_id": event.id,
            "kind": "government_contract",
            "date": day,
            "actor": agency or "Government Contract",
            "action": "funding action" if is_funding_action else "contract award",
            "side": None,
            "amount_min": marker_amount,
            "amount_max": marker_amount,
            "detail": agency,
            "score": None,
            "band": None,
            "label": "Government Contract Funding" if is_funding_action else "Government Contract Award",
            "meta": {
                "agency": agency,
                "amount": marker_amount,
                "description": description,
                "event_subtype": "funding_action" if is_funding_action else "award",
                "report_date": payload.get("report_date") or payload.get("action_date"),
                "modification_number": payload.get("modification_number"),
                "action_type": payload.get("action_type"),
            },
        }

    side = _ticker_chart_marker_side(event.trade_type)
    action = (event.trade_type or "").strip() or "trade"
    kind = "congress" if event.event_type == "congress_trade" else "insider"
    actor = event.member_name or "Unknown member"
    if kind == "insider":
        actor = _ticker_chart_insider_actor(event, payload)

    return {
        "id": f"{kind}-{event.id}",
        "event_id": event.id,
        "kind": kind,
        "date": day,
        "actor": actor,
        "action": action,
        "side": side,
        "amount_min": event.amount_min,
        "amount_max": event.amount_max,
        "detail": event.source,
        "score": None,
        "band": None,
        "label": None,
        "meta": {
            "trade_date": day,
            "transaction_date": day,
            "report_date": _ticker_chart_report_day(event, payload),
        } if kind == "congress" else None,
    }


def _ticker_chart_signal_marker(signal, *, start_key: str, end_key: str) -> dict | None:
    kind = getattr(signal, "kind", None)
    trade_day = None
    if kind == "congress":
        trade_day = _ticker_chart_date_key(
            getattr(signal, "trade_date", None)
            or getattr(signal, "transaction_date", None)
        )
    day = trade_day or _ticker_chart_date_key(getattr(signal, "ts", None))
    if not day or day < start_key or day > end_key:
        return None
    event_id = getattr(signal, "event_id", None)
    actor = (
        _ticker_chart_text(getattr(signal, "who", None), getattr(signal, "symbol", None))
        or "Signal"
    )
    band = getattr(signal, "smart_band", None)
    score = getattr(signal, "smart_score", None)
    action = f"{band} signal" if band else "signal"
    return {
        "id": f"signal-{event_id}-{day}-{score or ''}",
        "event_id": event_id,
        "kind": "signals",
        "date": day,
        "actor": actor,
        "action": action,
        "side": _ticker_chart_marker_side(getattr(signal, "trade_type", None)),
        "amount_min": getattr(signal, "amount_min", None),
        "amount_max": getattr(signal, "amount_max", None),
        "detail": getattr(signal, "source", None),
        "score": score,
        "band": band,
        "label": None,
        "meta": {
            "trade_date": trade_day,
            "transaction_date": trade_day,
            "report_date": _ticker_chart_date_key(getattr(signal, "report_date", None)) or _ticker_chart_date_key(getattr(signal, "ts", None)),
            "signal_score": score,
            "signal_label": action,
            "source_event_id": event_id,
        } if kind == "congress" else None,
    }


def _quote_snapshot_from_fmp(symbol: str) -> dict:
    normalized = normalize_symbol(symbol)
    if not normalized:
        return {}
    cached = _TICKER_QUOTE_SNAPSHOT_CACHE.get(normalized)
    if cached and time.time() < cached[0]:
        record_cache_hit(category="ticker:quote-snapshot", symbol=normalized)
        return dict(cached[1])

    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        record_fallback(category="ticker:quote-snapshot", symbol=normalized, reason="provider_disabled")
        enqueue_data_enrichment_job(job_type="quote", symbol=normalized, source="page_load", reason="missing_api_key", priority=20)
        return {}

    try:
        ensure_fmp_live_allowed(category="ticker:quote-snapshot", symbol=normalized)
        today = datetime.now(timezone.utc).date()
        timeout_s = float(os.getenv("FMP_SNAPSHOT_TIMEOUT_SECONDS", "3") or 3)
        payload = None
        for endpoint, params in (
            (
                "historical-chart/1min",
                {
                    "symbol": normalized,
                    "from": (today - timedelta(days=7)).isoformat(),
                    "to": today.isoformat(),
                    "apikey": api_key,
                },
            ),
            ("historical-price-eod/light", {"symbol": normalized, "apikey": api_key}),
        ):
            response = requests.get(
                f"{FMP_BASE_URL}/{endpoint}",
                params=params,
                timeout=timeout_s,
            )
            record_provider_response(category="ticker:quote-snapshot", symbol=normalized, status_code=response.status_code)
            if response.status_code != 200:
                continue
            candidate_payload = response.json()
            candidate_row = _first_payload_row(candidate_payload)
            if candidate_row.get("close") is not None or candidate_row.get("price") is not None:
                payload = candidate_payload
                break
        if payload is None:
            return {}
    except ProviderUnavailable as exc:
        record_fallback(category="ticker:quote-snapshot", symbol=normalized, reason=reason_from_exception(exc))
        enqueue_data_enrichment_job(
            job_type="quote",
            symbol=normalized,
            source="page_load",
            reason=reason_from_exception(exc),
            priority=20,
        )
        return {}
    except Exception:
        logger.info("ticker_chart quote snapshot failed symbol=%s", normalized, exc_info=True)
        record_fallback(category="ticker:quote-snapshot", symbol=normalized, reason="provider_unavailable")
        return {}

    row: dict = {}
    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        row = payload[0]
    elif isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list) and data and isinstance(data[0], dict):
            row = data[0]
        else:
            row = payload

    if row:
        _TICKER_QUOTE_SNAPSHOT_CACHE[normalized] = (time.time() + 15 * 60, dict(row))
    return row


def _first_payload_row(payload) -> dict:
    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        return payload[0]
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list) and data and isinstance(data[0], dict):
            return data[0]
        return payload
    return {}


def _ticker_intraday_row_datetime(row: dict[str, Any]) -> datetime | None:
    raw = row.get("date") or row.get("datetime") or row.get("timestamp")
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw
    text_value = str(raw).strip()
    if not text_value:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text_value[:19] if " " in text_value else text_value[:10], fmt)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(text_value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed.tzinfo else parsed


def _ticker_massive_price_volume_snapshot(db: Session, symbol: str) -> dict[str, Any]:
    """Reuse a source-bound prepared minute quote; never fetch on this page path."""
    from zoneinfo import ZoneInfo
    meta = get_current_prices_meta_db(db, [symbol], cache_only=True, allow_cache_write=False).get(symbol) or {}
    observed = meta.get("asof_ts")
    if isinstance(observed, datetime):
        observed = (observed.replace(tzinfo=timezone.utc) if observed.tzinfo is None
                    else observed.astimezone(timezone.utc))
    price = _parse_numeric(meta.get("price"))
    now = datetime.now(timezone.utc)
    if (meta.get("source") != "massive_minute_snapshot" or meta.get("is_stale")
            or not isinstance(observed, datetime) or not 0 <= (now - observed).total_seconds() <= 1800
            or price is None or not math.isfinite(price) or price <= 0):
        enqueue_data_enrichment_job(job_type="quote", symbol=symbol, source="page_load",
                                    reason="massive_quote_stale_or_missing", priority=20)
        return {}
    volume = _parse_numeric(meta.get("volume"))
    return {"price": price, "date": observed.astimezone(ZoneInfo("America/New_York")).date().isoformat(),
            "asof_ts": observed.isoformat(), "day_volume": volume if volume is not None and math.isfinite(volume) and volume >= 0 else None,
            "source": "massive_minute_snapshot"}


def _ticker_intraday_price_volume_snapshot(symbol: str) -> dict[str, Any]:
    # A retained legacy cache must not bypass the selected provider either.
    if massive_stocks_selected():
        return {}
    normalized = normalize_symbol(symbol)
    if not normalized:
        return {}
    cached = _TICKER_INTRADAY_PRICE_VOLUME_CACHE.get(normalized)
    if cached and time.time() < cached[0]:
        record_cache_hit(category="ticker:intraday-price-volume", symbol=normalized)
        return dict(cached[1])

    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        record_fallback(category="ticker:intraday-price-volume", symbol=normalized, reason="provider_disabled")
        return {}

    try:
        ttl_seconds = max(15, min(int(os.getenv("TICKER_INTRADAY_PRICE_VOLUME_TTL_SECONDS", "60") or 60), 900))
    except ValueError:
        ttl_seconds = 60
    try:
        lookback_days = max(1, min(int(os.getenv("TICKER_INTRADAY_PRICE_VOLUME_LOOKBACK_DAYS", "7") or 7), 14))
    except ValueError:
        lookback_days = 7
    today = datetime.now(timezone.utc).date()
    params = {
        "symbol": normalized,
        "from": (today - timedelta(days=lookback_days)).isoformat(),
        "to": today.isoformat(),
        "apikey": api_key,
    }
    try:
        ensure_fmp_live_allowed(category="ticker:intraday-price-volume", symbol=normalized, allow_user_request=True)
        response = requests.get(
            f"{FMP_BASE_URL}/historical-chart/1min",
            params=params,
            timeout=float(os.getenv("FMP_SNAPSHOT_TIMEOUT_SECONDS", "3") or 3),
        )
        record_provider_response(category="ticker:intraday-price-volume", symbol=normalized, status_code=response.status_code)
        if response.status_code != 200:
            return {}
        payload = response.json()
    except ProviderUnavailable as exc:
        record_fallback(category="ticker:intraday-price-volume", symbol=normalized, reason=reason_from_exception(exc))
        return {}
    except Exception:
        logger.info("ticker intraday price-volume snapshot failed symbol=%s", normalized, exc_info=True)
        record_fallback(category="ticker:intraday-price-volume", symbol=normalized, reason="provider_unavailable")
        return {}

    rows = payload if isinstance(payload, list) else payload.get("data") if isinstance(payload, dict) else []
    if not isinstance(rows, list):
        return {}
    valid_rows: list[tuple[datetime, dict[str, Any]]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        price = _parse_numeric(row.get("close")) or _parse_numeric(row.get("price"))
        row_dt = _ticker_intraday_row_datetime(row)
        if price is not None and price > 0 and row_dt is not None:
            valid_rows.append((row_dt, row))
    if not valid_rows:
        return {}

    latest_dt, latest_row = max(valid_rows, key=lambda item: item[0])
    latest_price = _parse_numeric(latest_row.get("close")) or _parse_numeric(latest_row.get("price"))
    latest_day = latest_dt.date()
    session_volume = 0.0
    for row_dt, row in valid_rows:
        if row_dt.date() != latest_day:
            continue
        volume = _parse_numeric(row.get("volume"))
        if volume is not None and volume > 0:
            session_volume += volume
    snapshot = {
        "price": latest_price,
        "date": latest_dt.strftime("%Y-%m-%d"),
        "asof_ts": latest_dt.isoformat(),
        "day_volume": session_volume if session_volume > 0 else None,
        "source": "historical-chart/1min",
    }
    _TICKER_INTRADAY_PRICE_VOLUME_CACHE[normalized] = (time.time() + ttl_seconds, dict(snapshot))
    return snapshot


def _is_public_api_request_context() -> bool:
    route = str((get_request_context() or {}).get("path") or "")
    return route.startswith("/api/") and not route.startswith("/api/admin/")


def _cached_fmp_symbol_row(
    *,
    symbol: str,
    endpoint: str,
    cache: dict[str, tuple[float, dict]],
    log_name: str,
    ttl_seconds: int = 6 * 60 * 60,
    allow_user_request: bool = False,
) -> dict:
    normalized = normalize_symbol(symbol)
    if not normalized:
        return {}
    cached = cache.get(normalized)
    if cached and time.time() < cached[0]:
        record_cache_hit(category=f"ticker:{endpoint}", symbol=normalized)
        return dict(cached[1])
    user_api_request = _is_public_api_request_context()
    if user_api_request and not allow_user_request:
        record_cache_miss(category=f"ticker:{endpoint}", symbol=normalized)
        record_fallback(category=f"ticker:{endpoint}", symbol=normalized, reason="page_fetch_blocked")
        enqueue_data_enrichment_job(
            job_type="fundamentals" if endpoint in {"ratios-ttm", "key-metrics-ttm", "market-capitalization"} else "profile",
            symbol=normalized,
            source="page_load",
            reason="cache_miss",
            priority=40,
            payload={"endpoint": endpoint},
        )
        return {}

    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        reason = "provider_disabled" if user_api_request else "background_provider_disabled"
        record_fallback(category=f"ticker:{endpoint}", symbol=normalized, reason=reason)
        enqueue_data_enrichment_job(
            job_type="fundamentals" if endpoint in {"ratios-ttm", "key-metrics-ttm", "market-capitalization"} else "profile",
            symbol=normalized,
            source="page_load" if user_api_request else "background",
            reason="missing_api_key",
            priority=40,
            payload={"endpoint": endpoint},
        )
        return {}

    try:
        ensure_fmp_live_allowed(category=f"ticker:{endpoint}", symbol=normalized, allow_user_request=allow_user_request)
        response = requests.get(
            f"{FMP_BASE_URL}/{endpoint}",
            params={"symbol": normalized, "apikey": api_key},
            timeout=float(os.getenv("FMP_SNAPSHOT_TIMEOUT_SECONDS", "3") or 3),
        )
        record_provider_response(category=f"ticker:{endpoint}", symbol=normalized, status_code=response.status_code)
        if response.status_code != 200:
            return {}
        row = _first_payload_row(response.json())
    except ProviderUnavailable as exc:
        reason = reason_from_exception(exc)
        record_fallback(category=f"ticker:{endpoint}", symbol=normalized, reason=reason)
        enqueue_data_enrichment_job(
            job_type="fundamentals" if endpoint in {"ratios-ttm", "key-metrics-ttm", "market-capitalization"} else "profile",
            symbol=normalized,
            source="page_load" if user_api_request else "background",
            reason=reason,
            priority=40,
            payload={"endpoint": endpoint},
        )
        return {}
    except requests.Timeout:
        logger.info("ticker_chart %s snapshot timeout symbol=%s", log_name, normalized)
        record_fallback(category=f"ticker:{endpoint}", symbol=normalized, reason="provider_timeout")
        if not user_api_request:
            from app.services.data_enrichment_queue import RetryableProviderTimeout

            raise RetryableProviderTimeout()
        return {}
    except Exception:
        logger.info("ticker_chart %s snapshot failed symbol=%s", log_name, normalized, exc_info=True)
        record_fallback(category=f"ticker:{endpoint}", symbol=normalized, reason="provider_unavailable")
        return {}

    if row:
        cache[normalized] = (time.time() + ttl_seconds, dict(row))
    return row


def _ratios_ttm_from_fmp(symbol: str) -> dict:
    return _cached_fmp_symbol_row(
        symbol=symbol,
        endpoint="ratios-ttm",
        cache=_TICKER_RATIOS_TTM_CACHE,
        log_name="ratios_ttm",
    )


def _company_profile_snapshot_from_fmp(symbol: str) -> dict:
    return _cached_fmp_symbol_row(
        symbol=symbol,
        endpoint="profile",
        cache=_TICKER_PROFILE_SNAPSHOT_CACHE,
        log_name="profile",
    )


def _company_profile_snapshot_from_fmp_for_user_request(symbol: str) -> dict:
    return _cached_fmp_symbol_row(
        symbol=symbol,
        endpoint="profile",
        cache=_TICKER_PROFILE_SNAPSHOT_CACHE,
        log_name="profile",
        ttl_seconds=60 * 60,
        allow_user_request=True,
    )


def _market_cap_snapshot_from_fmp_for_user_request(symbol: str) -> dict:
    return _cached_fmp_symbol_row(
        symbol=symbol,
        endpoint="market-capitalization",
        cache=_TICKER_MARKET_CAP_SNAPSHOT_CACHE,
        log_name="market_capitalization",
        ttl_seconds=60 * 60,
        allow_user_request=True,
    )


def _quote_float(row: dict, *keys: str) -> float | None:
    for key in keys:
        value = row.get(key)
        parsed = _parse_numeric(value)
        if parsed is not None:
            return parsed
    return None


def _average_last_volumes(volume_by_day: dict[str, float], limit: int = 30) -> float | None:
    values = [
        float(value)
        for _, value in sorted(volume_by_day.items(), reverse=True)[:limit]
        if isinstance(value, (int, float)) and value > 0
    ]
    if not values:
        return None
    return sum(values) / len(values)


def _cached_average_volume(db: Session, symbol: str, limit: int = 30) -> float | None:
    rows = (
        db.execute(
            select(PriceCache.volume, PriceCache.day_volume)
            .where(PriceCache.symbol == symbol)
            .order_by(PriceCache.date.desc())
            .limit(limit)
        )
        .all()
    )
    values: list[float] = []
    for volume, day_volume in rows:
        raw = volume if volume is not None else day_volume
        if isinstance(raw, (int, float)) and raw > 0:
            values.append(float(raw))
    return sum(values) / len(values) if values else None


def _ticker_chart_volume_and_candles(db: Session, symbol: str, price_points: list[dict]) -> tuple[list[dict], list[dict]]:
    if not price_points:
        return [], []
    dates = [str(point.get("date") or "") for point in price_points if point.get("date")]
    if not dates:
        return [], []
    rows = (
        db.execute(
            select(PriceCache.date, PriceCache.volume, PriceCache.day_volume)
            .where(PriceCache.symbol == symbol)
            .where(PriceCache.date.in_(dates))
        )
        .all()
    )
    volume_by_date: dict[str, float] = {}
    for day, volume, day_volume in rows:
        raw_volume = volume if volume is not None else day_volume
        parsed_volume = _parse_numeric(raw_volume)
        if parsed_volume is not None and parsed_volume >= 0:
            volume_by_date[str(day)] = parsed_volume

    volumes: list[dict] = []
    candles: list[dict] = []
    previous_close: float | None = None
    for point in price_points:
        day = str(point.get("date") or "")
        close = _parse_numeric(point.get("close"))
        if not day or close is None:
            continue
        volume = volume_by_date.get(day)
        if volume is not None:
            volumes.append({"date": day, "volume": volume})
        open_price = previous_close if previous_close is not None and previous_close > 0 else close
        candles.append(
            {
                "date": day,
                "open": open_price,
                "high": max(open_price, close),
                "low": min(open_price, close),
                "close": close,
                "volume": volume,
            }
        )
        previous_close = close
    return volumes, candles


def _enqueue_chart_volume_backfill_if_needed(
    symbol: str,
    start_key: str,
    end_key: str,
    price_points: list[dict],
    volume_points: list[dict],
) -> None:
    if not price_points or len(volume_points) >= len(price_points):
        return
    request_path = str((get_request_context() or {}).get("path") or "")
    if not request_path or request_path == "background":
        return
    enqueue_data_enrichment_job(
        job_type="price_series",
        symbol=symbol,
        source="page_load",
        reason="incomplete_chart_volume",
        window_key=f"{start_key}:{end_key}",
        priority=30,
    )


def _allow_chart_volume_provider_fallback() -> bool:
    if (get_request_context() or {}).get("path"):
        return False
    return os.getenv("TICKER_CHART_VOLUME_PROVIDER_FALLBACK", "0").strip().lower() in {"1", "true", "yes"}


def _explicit_average_volume_30d(quote_row: dict, profile_row: dict) -> float | None:
    thirty_day_keys = (
        "avgVolume30D",
        "avgVolume30d",
        "averageVolume30D",
        "averageVolume30d",
        "volumeAvg30D",
        "volumeAvg30d",
        "thirtyDayAverageVolume",
        "averageDailyVolume30Day",
        "averageDailyVolume30d",
        "avgDailyVolume30Day",
    )
    return _quote_float(quote_row, *thirty_day_keys) or _quote_float(profile_row, *thirty_day_keys)


def _ticker_fundamentals_cache_age_seconds(row: FundamentalsCache) -> float | None:
    fetched_at = row.fetched_at
    if fetched_at is None:
        return None
    if fetched_at.tzinfo is None:
        fetched_at = fetched_at.replace(tzinfo=timezone.utc)
    return max((datetime.now(timezone.utc) - fetched_at).total_seconds(), 0)


def _ticker_fundamentals_cache_ttl_seconds() -> int:
    try:
        return max(300, int(os.getenv("TICKER_FUNDAMENTALS_CACHE_TTL_SECONDS", str(24 * 60 * 60)) or 24 * 60 * 60))
    except ValueError:
        return 24 * 60 * 60


def _ticker_fundamentals_incomplete_refresh_cooldown_seconds() -> int:
    try:
        return max(0, int(os.getenv("TICKER_FUNDAMENTALS_INCOMPLETE_REFRESH_COOLDOWN_SECONDS", "900") or 900))
    except ValueError:
        return 900


def _ticker_fundamentals_row_complete_for_upper_card(row: FundamentalsCache) -> bool:
    values = (
        row.revenue_growth,
        row.roe,
        row.ev_to_ebitda,
        row.operating_margin_expansion,
        row.net_debt_to_ebitda,
    )
    return sum(1 for value in values if _parse_numeric(value) is not None) >= 3


def _ticker_fundamentals_row_should_refresh_incomplete(row: FundamentalsCache) -> bool:
    if _ticker_fundamentals_row_complete_for_upper_card(row):
        return False
    age_seconds = _ticker_fundamentals_cache_age_seconds(row)
    if age_seconds is None:
        return True
    return age_seconds >= _ticker_fundamentals_incomplete_refresh_cooldown_seconds()


def _fetch_and_cache_ticker_fundamentals_row(db: Session, symbol: str) -> FundamentalsCache | None:
    try:
        result = fetch_fundamentals_for_symbol(symbol)
        if result.status != "ok" or not result.values:
            logger.info(
                "ticker_chart fundamentals sync fetch returned no usable values symbol=%s status=%s error=%s",
                symbol,
                result.status,
                result.error,
            )
            return None
        if not upsert_fundamentals_cache(db, result.values):
            return None
        db.commit()
        return (
            db.execute(
                select(FundamentalsCache)
                .where(FundamentalsCache.symbol == symbol)
                .where(FundamentalsCache.provider == selected_fundamentals_provider())
                .where(FundamentalsCache.status == "ok")
                .order_by(FundamentalsCache.fetched_at.desc())
                .limit(1)
            ).scalar_one_or_none()
        )
    except Exception:
        db.rollback()
        logger.info("ticker_chart fundamentals sync fetch failed symbol=%s", symbol, exc_info=True)
        return None


def _refresh_incomplete_ticker_fundamentals_row(
    db: Session,
    symbol: str,
    row: FundamentalsCache,
) -> FundamentalsCache:
    # Unsupported SEC metrics are coverage gaps, not a reason for page-load
    # acquisition. The caller already queues bounded background refresh.
    if selected_fundamentals_provider() != "fmp":
        return row
    if not _ticker_fundamentals_row_should_refresh_incomplete(row):
        return row
    return _fetch_and_cache_ticker_fundamentals_row(db, symbol) or row


def _cached_ticker_fundamentals_row(db: Session, symbol: str) -> FundamentalsCache | None:
    normalized = normalize_symbol(symbol)
    if not normalized:
        return None
    try:
        row = db.execute(
            select(FundamentalsCache)
            .where(FundamentalsCache.symbol == normalized)
            .where(FundamentalsCache.provider == selected_fundamentals_provider())
            .where(FundamentalsCache.status == "ok")
            .order_by(FundamentalsCache.fetched_at.desc())
            .limit(1)
        ).scalar_one_or_none()
    except Exception:
        logger.info("ticker_chart fundamentals cache read failed symbol=%s", normalized, exc_info=True)
        return None

    if row is None:
        record_cache_miss(category="ticker:fundamentals", symbol=normalized)
        enqueue_data_enrichment_job(
            job_type="fundamentals",
            symbol=normalized,
            source="page_load",
            reason="cache_miss",
            priority=35,
        )
        return None

    age_seconds = _ticker_fundamentals_cache_age_seconds(row)
    if age_seconds is not None:
        record_cache_hit(category="ticker:fundamentals", symbol=normalized, cache_age_seconds=age_seconds)
        if not _ticker_fundamentals_row_complete_for_upper_card(row):
            enqueue_data_enrichment_job(
                job_type="fundamentals",
                symbol=normalized,
                source="page_load",
                reason="incomplete_upper_card_metrics",
                priority=60,
            )
            if not massive_stocks_selected():
                row = _refresh_incomplete_ticker_fundamentals_row(db, normalized, row)
        elif age_seconds > _ticker_fundamentals_cache_ttl_seconds():
            enqueue_data_enrichment_job(
                job_type="fundamentals",
                symbol=normalized,
                source="page_load",
                reason="stale_cache",
                priority=45,
            )
    else:
        record_cache_hit(category="ticker:fundamentals", symbol=normalized)
        if not _ticker_fundamentals_row_complete_for_upper_card(row):
            enqueue_data_enrichment_job(
                job_type="fundamentals",
                symbol=normalized,
                source="page_load",
                reason="incomplete_upper_card_metrics",
                priority=60,
            )
            if not massive_stocks_selected():
                row = _refresh_incomplete_ticker_fundamentals_row(db, normalized, row)
    return row


def _build_ticker_chart_quote(
    db: Session,
    symbol: str,
    price_points: list[dict],
    *,
    resolution: str = "daily",
) -> dict:
    fundamentals_row = _cached_ticker_fundamentals_row(db, symbol)
    user_api_request = bool((get_request_context() or {}).get("path"))
    selected_prices = massive_stocks_selected()
    if user_api_request or selected_prices:
        row = {}
        ratios_row = {}
        profile_row = {}
        if fundamentals_row is None or fundamentals_row.price is None:
            enqueue_data_enrichment_job(
                job_type="quote",
                symbol=symbol,
                source="page_load",
                reason="cache_miss",
                priority=20,
            )
    else:
        row = _quote_snapshot_from_fmp(symbol)
        ratios_row = _ratios_ttm_from_fmp(symbol)
        profile_row = _company_profile_snapshot_from_fmp(symbol)
    row_price = _quote_float(row, "price", "close")
    fundamentals_price = fundamentals_row.price if fundamentals_row is not None and not selected_prices else None
    quote_meta = (
        {}
        if row_price is not None or fundamentals_price is not None or (selected_prices and price_points and price_points[-1].get("close") is not None)
        else get_current_prices_meta_db(
            db,
            [symbol],
            lane="ticker_quote",
            allow_live_user_fetch=not selected_prices,
        )
    )
    cached_quote = quote_meta.get(symbol) if isinstance(quote_meta, dict) else None
    cached_price = (
        float(cached_quote["price"])
        if isinstance(cached_quote, dict) and cached_quote.get("price") is not None
        else None
    )
    latest_close = price_points[-1]["close"] if price_points else None
    prior_close = price_points[-2]["close"] if len(price_points) >= 2 else None
    latest_date = price_points[-1].get("date") if price_points else None
    latest_series_volume = _parse_numeric(price_points[-1].get("volume")) if price_points else None
    if latest_series_volume is None and latest_date:
        try:
            cached_latest_point = db.execute(
                select(PriceCache)
                .where(PriceCache.symbol == symbol)
                .where(PriceCache.date == latest_date)
                .limit(1)
            ).scalar_one_or_none()
            if cached_latest_point is not None:
                latest_series_volume = _parse_numeric(cached_latest_point.volume) or _parse_numeric(cached_latest_point.day_volume)
        except Exception:
            logger.info("ticker_chart latest volume cache read failed symbol=%s date=%s", symbol, latest_date, exc_info=True)

    current_price = latest_close
    if current_price is None:
        current_price = row_price
    if current_price is None and fundamentals_price is not None:
        current_price = fundamentals_price
    if current_price is None and cached_price is not None:
        current_price = float(cached_price)
    previous_close = prior_close
    if previous_close is None:
        previous_close = _quote_float(row, "previousClose", "previous_close", "prevClose")
    quote_change = cached_quote.get("change") if isinstance(cached_quote, dict) else None
    quote_change_pct = cached_quote.get("change_percent") if isinstance(cached_quote, dict) else None
    quote_volume = cached_quote.get("volume") if isinstance(cached_quote, dict) else None
    quote_market_cap = cached_quote.get("market_cap") if isinstance(cached_quote, dict) else None

    day_change = None
    if latest_close is None or prior_close in (None, 0):
        day_change = _quote_float(row, "change", "dayChange", "changes") or quote_change
    if day_change is None and current_price is not None and previous_close not in (None, 0):
        day_change = current_price - previous_close
    day_change_pct = None
    if latest_close is None or prior_close in (None, 0):
        day_change_pct = _quote_float(row, "changesPercentage", "changePercentage", "changePercent") or quote_change_pct
    if day_change_pct is None and day_change is not None and previous_close not in (None, 0):
        day_change_pct = (day_change / previous_close) * 100

    market_cap = (
        _quote_float(row, "marketCap", "market_cap", "mktCap", "marketCapitalization")
        or quote_market_cap
        or (fundamentals_row.market_cap if fundamentals_row is not None else None)
    )
    beta = _quote_float(profile_row, "beta") or (fundamentals_row.beta if fundamentals_row is not None else None)
    if market_cap is None and user_api_request and not selected_prices:
        market_cap_row = _market_cap_snapshot_from_fmp_for_user_request(symbol)
        market_cap = _quote_float(market_cap_row, "marketCap", "market_cap", "mktCap", "marketCapitalization")
    if beta is None and user_api_request and not selected_prices:
        beta_row = _company_profile_snapshot_from_fmp_for_user_request(symbol)
        beta = _quote_float(beta_row, "beta")

    session_returns = {}
    if resolution == "1min" and price_points:
        from app.services.chart_session_returns import intraday_session_returns
        session_returns = intraday_session_returns(db, symbol, price_points[-1], selected_massive=selected_prices)

    return {
        "current_price": current_price,
        "latest_close": latest_close,
        "previous_close": previous_close,
        "day_change": day_change,
        "day_change_pct": day_change_pct,
        "market_cap": market_cap,
        "day_volume": latest_series_volume or _quote_float(row, "volume") or quote_volume or (fundamentals_row.volume if fundamentals_row is not None else None),
        "average_volume": _explicit_average_volume_30d(row, profile_row)
        or (fundamentals_row.avg_volume if fundamentals_row is not None else None)
        or _cached_average_volume(db, symbol),
        "trailing_pe": _quote_float(
            ratios_row,
            "priceToEarningsRatioTTM",
            "priceEarningsRatioTTM",
            "priceEarningsRatio",
            "peRatioTTM",
            "peRatio",
            "trailingPE",
            "trailing_pe",
        )
        or (fundamentals_row.trailing_pe if fundamentals_row is not None else None),
        "beta": beta,
        **(({'price_kind': 'minute_close' if resolution == '1min' else 'daily_close',
             'is_delayed': True if resolution == '1min' else None,
             'delay_minutes': 15 if resolution == '1min' else None}
            if latest_close is not None else public_quote_metadata(cached_quote or row))
           if selected_prices else {}),
        "asof": latest_date or (_dt_iso(cached_quote.get("asof_ts")) if selected_prices and isinstance(cached_quote, dict) else None) or _ticker_chart_date_key(
            row.get("timestamp")
            or row.get("date")
            or row.get("earningsAnnouncement")
            or (cached_quote.get("asof_ts") if isinstance(cached_quote, dict) else None)
            or (fundamentals_row.fetched_at if fundamentals_row is not None else None)
        ),
        "source_freshness": {
            "price_source": ("minute_series" if resolution == "1min" else "daily_series") if latest_close is not None else "quote_fallback",
            "latest_date": latest_date,
        },
        **session_returns,
    }


def _chart_freshness_payload(freshness: dict[str, Any]) -> dict[str, Any]:
    latest_date = freshness.get("latest_date")
    expected_date = freshness.get("expected_latest_date")
    is_stale = bool(freshness.get("is_stale"))
    if is_stale:
        status = "stale" if latest_date else "unavailable"
        message = "Latest market data is temporarily unavailable."
    else:
        status = "ok"
        message = f"Updated through {latest_date}." if latest_date else "Latest market data is temporarily unavailable."
    return {
        "status": status,
        "is_stale": is_stale,
        "latest_date": latest_date,
        "expected_latest_date": expected_date,
        "refresh_attempted": bool(freshness.get("refresh_attempted")),
        "message": message,
    }


def _chart_payload_status(freshness_payload: dict[str, Any], price_points: list[dict]) -> str:
    if freshness_payload.get("is_stale"):
        return "stale" if price_points else "unavailable"
    return "ok" if price_points else "no_data"


def _chart_payload_message(freshness_payload: dict[str, Any], price_points: list[dict]) -> str | None:
    if freshness_payload.get("is_stale"):
        latest_date = freshness_payload.get("latest_date")
        return (
            f"Price chart updating. Updated through {latest_date}."
            if latest_date
            else "Latest market data is temporarily unavailable."
        )
    if not price_points:
        return "No daily price history available."
    return freshness_payload.get("message") if isinstance(freshness_payload.get("message"), str) else None


def _chart_recent_refresh_lookback_days() -> int:
    try:
        return max(5, min(45, int(os.getenv("PRICE_HISTORY_RECENT_REFRESH_TRADING_DAYS", "15") or 15)))
    except ValueError:
        return 15


def _intraday_chart_start_date(end_date: date, days: int) -> date:
    calendar_padding = 7 if days <= 1 else 10
    return end_date - timedelta(days=max(days + calendar_padding, days - 1, 0))


def _intraday_chart_payload_points(
    provider_points: list[dict[str, Any]],
) -> tuple[list[dict], list[dict], list[dict]]:
    prices: list[dict] = []
    volumes: list[dict] = []
    candles: list[dict] = []
    for point in provider_points:
        timestamp = str(point.get("date") or "").strip()
        close = _parse_numeric(point.get("close"))
        if not timestamp or close is None:
            continue
        prices.append({"date": timestamp, "close": close})
        volume = _parse_numeric(point.get("volume"))
        if volume is not None and volume >= 0:
            volumes.append({"date": timestamp, "volume": volume})
        open_price = _parse_numeric(point.get("open")) or close
        high_price = _parse_numeric(point.get("high")) or max(open_price, close)
        low_price = _parse_numeric(point.get("low")) or min(open_price, close)
        candles.append(
            {
                "date": timestamp,
                "open": open_price,
                "high": max(high_price, open_price, close),
                "low": min(low_price, open_price, close),
                "close": close,
                "volume": volume,
            }
        )
    return prices, volumes, candles


def _intraday_chart_freshness_payload(
    provider_points: list[dict[str, Any]],
    *,
    expected_latest_date: date,
) -> dict[str, Any]:
    if not provider_points:
        return {
            "status": "unavailable",
            "is_stale": True,
            "latest_date": None,
            "expected_latest_date": expected_latest_date.isoformat(),
            "refresh_attempted": True,
            "message": "Latest market data is temporarily unavailable.",
        }
    latest_ts = str(provider_points[-1].get("date") or "")
    latest_day = latest_ts[:10] if latest_ts else None
    is_stale = bool(latest_day and latest_day < expected_latest_date.isoformat())
    return {
        "status": "stale" if is_stale else "ok",
        "is_stale": is_stale,
        "latest_date": latest_ts or latest_day,
        "expected_latest_date": expected_latest_date.isoformat(),
        "refresh_attempted": True,
        "message": f"Updated through {latest_ts}." if latest_ts else "Latest market data is temporarily unavailable.",
    }


def _build_ticker_chart_bundle(symbol: str, days: int, db: Session) -> dict:
    sym = normalize_symbol(symbol)
    if not sym:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    expected_latest_date = get_expected_latest_market_date()
    request_context = get_request_context() or {}
    request_path = str(request_context.get("path") or "")
    foreground_request = bool(request_path and request_path != "background")
    if foreground_request:
        ticker_freshness = ensure_fresh_price_history(
            db,
            sym,
            expected_date=expected_latest_date,
            lookback_days=_chart_recent_refresh_lookback_days(),
        )
        benchmark_freshness = ensure_fresh_price_history(
            db,
            _TICKER_BENCHMARK_SYMBOL,
            expected_date=expected_latest_date,
            lookback_days=_chart_recent_refresh_lookback_days(),
        )
    else:
        ticker_freshness = is_price_history_stale(db, sym, expected_date=expected_latest_date)
        benchmark_freshness = is_price_history_stale(db, _TICKER_BENCHMARK_SYMBOL, expected_date=expected_latest_date)

    end_date = max(datetime.now(timezone.utc).date(), expected_latest_date)
    start_date = end_date - timedelta(days=max(days - 1, 0))
    start_key = start_date.isoformat()
    end_key = end_date.isoformat()

    resolution = "daily"
    price_points: list[dict] = []
    volume_points: list[dict] = []
    candle_points: list[dict] = []
    benchmark_points: list[dict] = []
    if days <= 5:
        intraday_start_key = _intraday_chart_start_date(end_date, days).isoformat()
        ticker_intraday = get_intraday_chart_series_with_fallback(
            sym,
            intraday_start_key,
            end_key,
            limit_days=days,
            allow_user_request=foreground_request,
        )
        if ticker_intraday:
            benchmark_intraday = get_intraday_chart_series_with_fallback(
                _TICKER_BENCHMARK_SYMBOL,
                intraday_start_key,
                end_key,
                limit_days=days,
                allow_user_request=foreground_request,
            )
            price_points, volume_points, candle_points = _intraday_chart_payload_points(ticker_intraday)
            benchmark_points, _, _ = _intraday_chart_payload_points(benchmark_intraday)
            resolution = "1min"
            start_key = str(price_points[0]["date"])[:10] if price_points else start_key
            end_key = str(price_points[-1]["date"])[:10] if price_points else end_key
            ticker_freshness = _intraday_chart_freshness_payload(ticker_intraday, expected_latest_date=expected_latest_date)
            benchmark_freshness = (
                _intraday_chart_freshness_payload(benchmark_intraday, expected_latest_date=expected_latest_date)
                if benchmark_intraday
                else benchmark_freshness
            )

    if not price_points:
        live_fetch_allowed = not foreground_request
        series_loader = get_daily_close_series_with_fallback if live_fetch_allowed else get_eod_close_series
        ticker_map = series_loader(db, sym, start_key, end_key)
        benchmark_map = series_loader(db, _TICKER_BENCHMARK_SYMBOL, start_key, end_key)
        if live_fetch_allowed:
            ticker_freshness = is_price_history_stale(db, sym, expected_date=expected_latest_date)
            benchmark_freshness = is_price_history_stale(db, _TICKER_BENCHMARK_SYMBOL, expected_date=expected_latest_date)
        price_points = [{"date": day, "close": close} for day, close in sorted(ticker_map.items())]
        volume_points, candle_points = _ticker_chart_volume_and_candles(db, sym, price_points)
        _enqueue_chart_volume_backfill_if_needed(sym, start_key, end_key, price_points, volume_points)
        benchmark_points = [{"date": day, "close": close} for day, close in sorted(benchmark_map.items())]

    start_dt = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    events = select_visible_ticker_events(db, symbol=sym, since=start_dt, limit=500)
    markers = [
        marker
        for marker in (
            _ticker_chart_event_marker(event, start_key=start_key, end_key=end_key)
            for event in events
        )
        if marker is not None
    ]
    has_contract_action_markers = any(
        marker.get("kind") == "government_contract"
        and (marker.get("meta") or {}).get("event_subtype") == "funding_action"
        for marker in markers
    )
    if has_contract_action_markers:
        markers = [
            marker
            for marker in markers
            if marker.get("kind") != "government_contract"
            or (marker.get("meta") or {}).get("event_subtype") == "funding_action"
        ]

    try:
        signals = _query_unified_signals(
            db=db,
            mode="all",
            sort="smart",
            limit=150,
            offset=0,
            baseline_days=365,
            congress_recent_days=CONGRESS_SIGNAL_DEFAULTS["recent_days"],
            insider_recent_days=INSIDER_DEFAULTS["recent_days"],
            congress_min_baseline_count=CONGRESS_SIGNAL_DEFAULTS["min_baseline_count"],
            insider_min_baseline_count=INSIDER_DEFAULTS["min_baseline_count"],
            congress_multiple=CONGRESS_SIGNAL_DEFAULTS["multiple"],
            insider_multiple=INSIDER_DEFAULTS["multiple"],
            congress_min_amount=CONGRESS_SIGNAL_DEFAULTS["min_amount"],
            insider_min_amount=INSIDER_DEFAULTS["min_amount"],
            min_smart_score=None,
            side="all",
            symbol=sym,
        )
    except Exception:
        logger.info("ticker_chart signal markers unavailable symbol=%s", sym, exc_info=True)
        signals = []

    seen_marker_ids = {marker["id"] for marker in markers}
    for signal in signals:
        marker = _ticker_chart_signal_marker(signal, start_key=start_key, end_key=end_key)
        if marker is None or marker["id"] in seen_marker_ids:
            continue
        markers.append(marker)
        seen_marker_ids.add(marker["id"])

    markers.sort(key=lambda marker: (marker["date"], marker["kind"], str(marker["id"])))

    quote = _build_ticker_chart_quote(db, sym, price_points, resolution=resolution)
    if quote.get("average_volume") is None and _allow_chart_volume_provider_fallback():
        volume_by_day = get_daily_volume_series_from_provider(sym, start_key, end_key)
        quote["average_volume"] = _average_last_volumes(volume_by_day, 30)

    freshness_payload = _chart_freshness_payload(ticker_freshness)
    benchmark_freshness_payload = _chart_freshness_payload(benchmark_freshness)
    return {
        "symbol": sym,
        "resolution": resolution,
        "days": days,
        "start_date": start_key,
        "end_date": end_key,
        "benchmark": {
            "symbol": _TICKER_BENCHMARK_SYMBOL,
            "label": _TICKER_BENCHMARK_LABEL,
            "points": benchmark_points,
        },
        "prices": price_points,
        "volumes": volume_points,
        "candles": candle_points,
        "markers": markers,
        "quote": quote,
        "freshness": freshness_payload,
        "benchmark_freshness": benchmark_freshness_payload,
        "status": _chart_payload_status(freshness_payload, price_points),
        "message": _chart_payload_message(freshness_payload, price_points),
    }


def _insider_stock_chart_marker(event: Event, payload: dict, *, start_key: str, end_key: str) -> dict | None:
    day = _ticker_chart_date_key(
        payload.get("transaction_date")
        or payload.get("trade_date")
        or ((payload.get("raw") or {}).get("transactionDate") if isinstance(payload.get("raw"), dict) else None)
        or event.event_date
        or event.ts
    )
    if not day or day < start_key or day > end_key:
        return None

    row = _insider_trade_row(event, payload)
    side = _ticker_chart_marker_side(row.get("trade_type"))
    filing_date = _ticker_chart_date_key(row.get("filing_date") or _insider_filing_date(event, payload))
    trade_value = row.get("trade_value")
    amount_min = row.get("amount_min")
    amount_max = row.get("amount_max")
    if trade_value is not None:
        amount_min = trade_value
        amount_max = trade_value

    signal_score = row.get("smart_score")
    signal_label = row.get("smart_band")
    return {
        "id": f"insider-{event.id}",
        "event_id": event.id,
        "kind": "insider",
        "date": day,
        "actor": row.get("insider_name") or _ticker_chart_insider_actor(event, payload),
        "action": row.get("trade_type") or event.trade_type or "trade",
        "side": side,
        "amount_min": amount_min,
        "amount_max": amount_max,
        "detail": row.get("company_name") or event.source,
        "score": signal_score,
        "band": signal_label,
        "label": "Insider Buy" if side == "buy" else "Insider Sell" if side == "sell" else "Insider Trade",
        "meta": {
            "transaction_date": day,
            "filing_date": filing_date,
            "shares": row.get("shares"),
            "value": trade_value,
            "price": row.get("price"),
            "signal_score": signal_score,
            "signal_label": signal_label,
            "source_event_id": event.id,
        },
    }


def _build_insider_stock_chart_bundle(
    reporting_cik: str,
    *,
    days: int,
    symbol: str | None,
    db: Session,
) -> dict:
    matched = _load_insider_events_for_cik(
        db,
        reporting_cik,
        days,
        include_non_market_activity=True,
        issuer=symbol,
    )
    symbols: dict[str, int] = {}
    for event, payload in matched:
        event_symbol = _event_payload_symbol(event, payload)
        if event_symbol:
            symbols[event_symbol] = symbols.get(event_symbol, 0) + 1

    requested_symbol = (symbol or "").strip().upper()
    resolved_symbol = requested_symbol or (max(symbols.items(), key=lambda item: item[1])[0] if symbols else None)
    if not resolved_symbol:
        return {
            "symbol": None,
            "company_name": None,
            "resolution": "daily",
            "days": days,
            "start_date": None,
            "end_date": None,
            "benchmark": {"symbol": _TICKER_BENCHMARK_SYMBOL, "label": _TICKER_BENCHMARK_LABEL, "points": []},
            "prices": [],
            "volumes": [],
            "candles": [],
            "markers": [],
            "quote": {
                "current_price": None,
                "day_change": None,
                "day_change_pct": None,
                "market_cap": None,
                "day_volume": None,
                "average_volume": None,
                "trailing_pe": None,
                "beta": None,
                "asof": None,
            },
            "available_symbols": [],
        }

    scoped = [(event, payload) for event, payload in matched if _event_payload_symbol(event, payload) == resolved_symbol]
    end_date = datetime.now(timezone.utc).date()
    start_date = end_date - timedelta(days=max(days - 1, 0))
    start_key = start_date.isoformat()
    end_key = end_date.isoformat()
    live_fetch_allowed = not (get_request_context() or {}).get("path")
    series_loader = get_daily_close_series_with_fallback if live_fetch_allowed else get_eod_close_series
    ticker_map = series_loader(db, resolved_symbol, start_key, end_key)
    benchmark_map = series_loader(db, _TICKER_BENCHMARK_SYMBOL, start_key, end_key)
    price_points = [{"date": day, "close": close} for day, close in sorted(ticker_map.items())]
    benchmark_points = [{"date": day, "close": close} for day, close in sorted(benchmark_map.items())]

    markers = [
        marker
        for marker in (
            _insider_stock_chart_marker(event, payload, start_key=start_key, end_key=end_key)
            for event, payload in scoped
        )
        if marker is not None
    ]
    markers.sort(key=lambda marker: (marker["date"], str(marker["id"])))

    company_name = None
    if scoped:
        symbol_meta = _ticker_meta_with_security_names(db, [resolved_symbol])
        cik_values = sorted({cik for _, payload in scoped for cik in [_event_payload_cik(payload)] if cik})
        cik_names = get_cik_meta(db, cik_values, allow_refresh=False) if cik_values else {}
        enriched_payload = _enrich_event_payload_company_name(scoped[0][0], dict(scoped[0][1]), symbol_meta, cik_names)
        company_name = _insider_trade_row(scoped[0][0], enriched_payload).get("company_name")

    quote = _build_ticker_chart_quote(db, resolved_symbol, price_points)
    volume_points, candle_points = _ticker_chart_volume_and_candles(db, resolved_symbol, price_points)
    _enqueue_chart_volume_backfill_if_needed(resolved_symbol, start_key, end_key, price_points, volume_points)
    if quote.get("average_volume") is None and _allow_chart_volume_provider_fallback():
        volume_by_day = get_daily_volume_series_from_provider(resolved_symbol, start_key, end_key)
        quote["average_volume"] = _average_last_volumes(volume_by_day, 30)

    return {
        "symbol": resolved_symbol,
        "company_name": company_name,
        "resolution": "daily",
        "days": days,
        "start_date": start_key,
        "end_date": end_key,
        "benchmark": {
            "symbol": _TICKER_BENCHMARK_SYMBOL,
            "label": _TICKER_BENCHMARK_LABEL,
            "points": benchmark_points,
        },
        "prices": price_points,
        "volumes": volume_points,
        "candles": candle_points,
        "markers": markers,
        "quote": quote,
        "available_symbols": sorted(symbols),
    }


def _chart_unavailable_payload(symbol: str | None, days: int, *, reason: str = "provider_unavailable") -> dict:
    sym = (symbol or "").upper().strip() or None
    freshness = {
        "status": "unavailable",
        "is_stale": True,
        "latest_date": None,
        "expected_latest_date": get_expected_latest_market_date().isoformat(),
        "refresh_attempted": False,
        "message": "Latest market data is temporarily unavailable.",
    }
    return {
        "symbol": sym,
        "resolution": "daily",
        "days": days,
        "start_date": None,
        "end_date": None,
        "benchmark": {"symbol": _TICKER_BENCHMARK_SYMBOL, "label": _TICKER_BENCHMARK_LABEL, "points": []},
        "prices": [],
        "markers": [],
        "quote": {
            "current_price": None,
            "day_change": None,
            "day_change_pct": None,
            "market_cap": None,
            "day_volume": None,
            "average_volume": None,
            "trailing_pe": None,
            "beta": None,
            "asof": None,
        },
        "freshness": freshness,
        "status": "unavailable",
        "message": freshness["message"],
    }


def _cached_ticker_chart_fallback(symbol: str, days: int, db: Session, *, status: str = "warming") -> dict:
    sym = normalize_symbol(symbol) or ""
    end_date = datetime.now(timezone.utc).date()
    start_date = end_date - timedelta(days=max(days - 1, 0))
    start_key = start_date.isoformat()
    end_key = end_date.isoformat()
    ticker_map = get_eod_close_series(db, sym, start_key, end_key)
    benchmark_map = get_eod_close_series(db, _TICKER_BENCHMARK_SYMBOL, start_key, end_key)
    prices = [{"date": day, "close": close} for day, close in sorted(ticker_map.items())]
    benchmark_points = [{"date": day, "close": close} for day, close in sorted(benchmark_map.items())]
    quote = _build_ticker_chart_quote(db, sym, prices)
    freshness = _chart_freshness_payload(is_price_history_stale(db, sym))
    payload = {
        "symbol": sym,
        "resolution": "daily",
        "days": days,
        "start_date": start_key,
        "end_date": end_key,
        "benchmark": {
            "symbol": _TICKER_BENCHMARK_SYMBOL,
            "label": _TICKER_BENCHMARK_LABEL,
            "points": benchmark_points,
        },
        "prices": prices,
        "markers": [],
        "quote": quote,
        "freshness": freshness,
        "status": _chart_payload_status(freshness, prices),
        "message": _chart_payload_message(freshness, prices),
    }
    if not prices:
        payload["status"] = status
        payload["message"] = "Loading price and volume data."
    return payload


def _coalesced_ticker_chart_bundle(symbol: str, days: int, db: Session) -> dict:
    sym = normalize_symbol(symbol)
    if not sym:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    key = f"{sym}:{int(days)}"
    with _TICKER_CHART_INFLIGHT_LOCK:
        state = _TICKER_CHART_INFLIGHT.get(key)
        if state is None:
            state = {"event": threading.Event(), "result": None, "error": None}
            _TICKER_CHART_INFLIGHT[key] = state
            leader = True
        else:
            leader = False

    if not leader:
        event = state["event"]
        if event.wait(timeout=float(os.getenv("TICKER_CHART_DEDUPE_WAIT_SECONDS", "8") or 8)):
            if state.get("error") is not None:
                raise state["error"]
            if state.get("result") is not None:
                return copy.deepcopy(state["result"])

    if not leader:
        logger.info("ticker_chart_dedupe_timeout symbol=%s days=%s", sym, days)

    with _heavy_route_slot("ticker_chart_bundle", _TICKER_CHART_SEMAPHORE):
        try:
            result = _build_ticker_chart_bundle(symbol, days, db)
            if leader:
                state["result"] = copy.deepcopy(result)
            return result
        except Exception as exc:
            if leader:
                state["error"] = exc
            raise
        finally:
            if leader:
                state["event"].set()
                with _TICKER_CHART_INFLIGHT_LOCK:
                    _TICKER_CHART_INFLIGHT.pop(key, None)


@app.get("/api/tickers/{symbol}/chart-bundle", dependencies=[Depends(rate_limit_provider_backed)])
def ticker_chart_bundle(
    request: Request,
    symbol: str,
    days: int = Query(365, ge=1, le=365),
    db: Session = Depends(get_db),
):
    started_at = perf_counter()
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_chart_bundle")
    if prefetch_response is not None:
        return prefetch_response
    sym = normalize_symbol(symbol)
    if not sym:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=ticker_chart_bundle symbol=%s", sym)
        return _normalize_ticker_chart_payload(_chart_unavailable_payload(sym, days, reason="inactive_request"), requested_days=days)
    cache_key = f"chart-bundle:{sym}:{int(days)}"
    cached = _ticker_response_cache_get(_TICKER_CHART_BUNDLE_CACHE, cache_key)
    if cached is not None:
        freshness = cached.get("freshness") if isinstance(cached.get("freshness"), dict) else {}
        if freshness.get("is_stale") or cached.get("status") in {"stale", "unavailable"}:
            cached = None
    if cached is not None:
        _log_ticker_endpoint_payload(symbol=sym, endpoint="chart-bundle", payload=cached, started_at=started_at)
        return cached
    try:
        payload = _normalize_ticker_chart_payload(_coalesced_ticker_chart_bundle(sym, days, db), requested_days=days)
    except HTTPException as exc:
        if exc.status_code == 503:
            logger.info("ticker_chart cached_fallback route=/api/tickers/{symbol}/chart-bundle symbol=%s reason=heavy_route_saturated", sym)
            record_fallback(category="ticker:chart-bundle", symbol=sym, reason="heavy_route_saturated")
            payload = _normalize_ticker_chart_payload(_cached_ticker_chart_fallback(sym, days, db, status="loading"), requested_days=days)
            _log_ticker_endpoint_payload(symbol=sym, endpoint="chart-bundle", payload=payload, started_at=started_at)
            return payload
        raise
    except Exception:
        logger.info("ticker_chart fallback route=/api/tickers/{symbol}/chart-bundle symbol=%s reason=provider_error", sym, exc_info=True)
        record_fallback(category="ticker:chart-bundle", symbol=sym, reason="provider_error")
        payload = _normalize_ticker_chart_payload(_chart_unavailable_payload(sym, days, reason="provider_error"), requested_days=days)
        _log_ticker_endpoint_payload(symbol=sym, endpoint="chart-bundle", payload=payload, started_at=started_at)
        return payload
    freshness = payload.get("freshness") if isinstance(payload.get("freshness"), dict) else {}
    if not freshness.get("is_stale") and payload.get("status") not in {"stale", "unavailable"}:
        payload = _ticker_response_cache_set(_TICKER_CHART_BUNDLE_CACHE, cache_key, payload)
    _log_ticker_endpoint_payload(symbol=sym, endpoint="chart-bundle", payload=payload, started_at=started_at)
    return payload


@app.get("/api/insiders/{reporting_cik}/stock-chart", dependencies=[Depends(rate_limit_provider_backed)])
def insider_stock_chart_bundle(
    reporting_cik: str,
    request: Request,
    lookback_days: int = Query(365, ge=30, le=1095),
    symbol: str | None = None,
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="insider_stock_chart")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        logger.info("api_inactive_lightweight_response endpoint=insider_stock_chart reporting_cik=%s symbol=%s", reporting_cik, symbol)
        return {**_chart_unavailable_payload(symbol, lookback_days, reason="inactive_request"), "available_symbols": []}
    with _heavy_route_slot("insider_stock_chart_bundle", _TICKER_CHART_SEMAPHORE):
        try:
            return _build_insider_stock_chart_bundle(reporting_cik, days=lookback_days, symbol=symbol, db=db)
        except Exception:
            logger.info(
                "insider_stock_chart fallback route=/api/insiders/{reporting_cik}/stock-chart reporting_cik=%s symbol=%s reason=provider_error",
                reporting_cik,
                symbol,
                exc_info=True,
            )
            record_fallback(category="insider:stock-chart", symbol=symbol, reason="provider_error")
            return {**_chart_unavailable_payload(symbol, lookback_days, reason="provider_error"), "available_symbols": []}


@app.get("/api/tickers/{symbol}/price-history", dependencies=[Depends(rate_limit_provider_backed)])
def ticker_price_history(
    request: Request,
    symbol: str,
    days: int = Query(365, ge=30, le=365),
    db: Session = Depends(get_db),
):
    prefetch_response = _api_prefetch_response(request, endpoint="ticker_price_history")
    if prefetch_response is not None:
        return prefetch_response
    if _is_inactive_logged_out_api_request(request):
        sym = normalize_symbol(symbol) or str(symbol or "").strip().upper()
        logger.info("api_inactive_lightweight_response endpoint=ticker_price_history symbol=%s", sym)
        return {
            "symbol": sym,
            "days": days,
            "start_date": None,
            "end_date": None,
            "points": [],
            "freshness": {
                "status": "unavailable",
                "is_stale": True,
                "latest_date": None,
                "expected_latest_date": get_expected_latest_market_date().isoformat(),
                "refresh_attempted": False,
                "message": "Latest market data is temporarily unavailable.",
            },
            "status": "skipped",
            "message": "Latest market data is temporarily unavailable.",
        }
    with _heavy_route_slot("ticker_price_history", _TICKER_CHART_SEMAPHORE):
        try:
            return _ticker_price_history_response(symbol, days, db)
        except HTTPException:
            raise
        except Exception:
            sym = normalize_symbol(symbol) or str(symbol or "").strip().upper()
            logger.info("ticker_price_history fallback symbol=%s reason=provider_error", sym, exc_info=True)
            record_fallback(category="ticker:price-history", symbol=sym, reason="provider_error")
            return {
                "symbol": sym,
                "days": days,
                "start_date": None,
                "end_date": None,
                "points": [],
                "freshness": {
                    "status": "unavailable",
                    "is_stale": True,
                    "latest_date": None,
                    "expected_latest_date": get_expected_latest_market_date().isoformat(),
                    "refresh_attempted": False,
                    "message": "Latest market data is temporarily unavailable.",
                },
                "status": "unavailable",
                "message": "Latest market data is temporarily unavailable.",
            }


def _ticker_price_history_response(symbol: str, days: int, db: Session) -> dict:
    sym = normalize_symbol(symbol)
    if not sym:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")

    expected_latest_date = get_expected_latest_market_date()
    freshness = ensure_fresh_price_history(
        db,
        sym,
        expected_date=expected_latest_date,
        lookback_days=_chart_recent_refresh_lookback_days(),
    )
    freshness_payload = _chart_freshness_payload(freshness)
    end_date = max(datetime.now(timezone.utc).date(), expected_latest_date)
    start_date = end_date - timedelta(days=max(days - 1, 0))
    points = get_eod_close_series(db, sym, start_date.isoformat(), end_date.isoformat())
    price_points = [{"date": day, "close": close} for day, close in sorted(points.items())]

    return {
        "symbol": sym,
        "days": days,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "points": price_points,
        "freshness": freshness_payload,
        "status": _chart_payload_status(freshness_payload, price_points),
        "message": _chart_payload_message(freshness_payload, price_points),
    }


def _build_ticker_profile(symbol: str, db: Session) -> dict:
    sym = normalize_symbol(symbol)
    if not sym:
        raise LookupError("Ticker not found")

    security = db.execute(
        select(Security).where(func.upper(Security.symbol) == sym)
    ).scalar_one_or_none()

    if not security:
        fallback_profile = _build_ticker_fallback_profile(sym, db)
        if fallback_profile is not None:
            return fallback_profile

        metadata_profile = _build_ticker_metadata_only_profile(sym, db)
        if metadata_profile is not None:
            return metadata_profile

        raise LookupError("Ticker not found")

    q = (
        select(Transaction, Member)
        .join(Member, Transaction.member_id == Member.id)
        .where(Transaction.security_id == security.id)
        .order_by(Transaction.report_date.desc(), Transaction.id.desc())
        .limit(200)
    )

    rows = db.execute(q).all()

    trades = []
    member_counts: dict[int, int] = {}
    members_by_id: dict[int, Member] = {}

    for tx, m in rows:
        member_counts[m.id] = member_counts.get(m.id, 0) + 1
        members_by_id[m.id] = m

        trades.append({
            "id": tx.id,
            "member": {
                "bioguide_id": m.bioguide_id,
                "name": f"{m.first_name or ''} {m.last_name or ''}".strip(),
                "chamber": m.chamber,
                "party": m.party,
                "state": m.state,
            },
            "transaction_type": tx.transaction_type,
            "trade_date": tx.trade_date.isoformat() if tx.trade_date else None,
            "report_date": tx.report_date.isoformat() if tx.report_date else None,
            "amount_range_min": tx.amount_range_min,
            "amount_range_max": tx.amount_range_max,
        })

    top_members = sorted(
        member_counts.items(),
        key=lambda x: x[1],
        reverse=True,
    )[:10]

    confirmation_context = _ticker_confirmation_context(db, sym)
    options_flow_summary = confirmation_context["options_flow_summary"]
    confirmation_score_bundle = confirmation_context["confirmation_score_bundle"]
    why_now = build_why_now_bundle(sym, confirmation_score_bundle, lookback_days=30)
    signal_freshness = build_signal_freshness_bundle(sym, confirmation_score_bundle, lookback_days=30)
    technical_indicators = _ticker_technical_indicators(db, sym)
    ticker_name = _resolve_ticker_page_name(db, sym, canonical_profile_name=security.name)
    profile_snapshot = _cached_profile_snapshot_if_available(sym) or _company_profile_snapshot_from_fmp(sym)
    fundamentals = _latest_fundamentals_row(db, sym)
    ticker_metadata = _resolve_ticker_company_metadata(
        db,
        sym,
        security=security,
        profile_row=profile_snapshot,
        fundamentals=fundamentals,
    )
    limited_history_metadata = _ticker_limited_history_metadata(db, sym)
    asset_class = _resolve_ticker_header_asset_class(
        db,
        sym,
        security=security,
        metadata=ticker_metadata,
        profile_snapshot=profile_snapshot,
        fundamentals=fundamentals,
    )
    identity_status = _ticker_identity_status(
        symbol=sym,
        name=ticker_name,
        exchange=ticker_metadata.get("exchange"),
        sector=ticker_metadata.get("sector"),
        industry=ticker_metadata.get("industry"),
        country=ticker_metadata.get("country"),
        security=security,
        quote_available=False,
    )

    return {
        "ticker": {
            "symbol": security.symbol,
            "name": ticker_name,
            "asset_class": asset_class,
            **ticker_metadata,
            **limited_history_metadata,
            "identity_status": identity_status,
        },
        "top_members": [
            {
                **_top_member_payload(members_by_id[member_id]),
                "trade_count": trade_count,
            }
            for member_id, trade_count in top_members
        ],
        "trades": trades,
        "confirmation_score_bundle": confirmation_score_bundle,
        "options_flow_summary": options_flow_summary,
        "why_now": why_now,
        "signal_freshness": signal_freshness,
        "technical_indicators": technical_indicators,
    }


def _ticker_identity_payload_candidates(payload: dict) -> list[str]:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    nested_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
    candidates = [
        payload.get("company_name"),
        payload.get("companyName"),
        nested_payload.get("company_name"),
        nested_payload.get("companyName"),
        payload.get("issuer_name"),
        payload.get("issuerName"),
        nested_payload.get("issuer_name"),
        nested_payload.get("issuerName"),
        raw.get("company_name"),
        raw.get("companyName"),
        raw.get("issuer_name"),
        raw.get("issuerName"),
        raw.get("issuer"),
    ]
    return [value.strip() for value in candidates if isinstance(value, str) and value.strip()]


def _ticker_identity_event_candidates(events: list[Event]) -> list[str]:
    candidates: list[str] = []
    for event in events:
        candidates.extend(_ticker_identity_payload_candidates(_ticker_chart_payload(event)))
    return candidates


def _resolve_ticker_page_name(
    db: Session,
    sym: str,
    *,
    canonical_profile_name: str | None = None,
    events: list[Event] | None = None,
) -> str:
    selected = _selected_ticker_identity(db, sym)
    if selected is not None:
        return selected["name"]
    candidate_events = events
    if candidate_events is None:
        candidate_events = db.execute(
            select(Event)
            .where(Event.symbol.is_not(None))
            .where(func.upper(Event.symbol) == sym)
            .order_by(func.coalesce(Event.event_date, Event.ts).desc(), Event.id.desc())
            .limit(100)
        ).scalars().all()

    metadata_name = None
    profile_name = None
    try:
        metadata_name = (get_ticker_meta(db, [sym], allow_refresh=True).get(sym) or {}).get("company_name")
    except Exception:
        logger.exception("ticker identity metadata lookup failed symbol=%s", sym)
    try:
        profile_row = _company_profile_snapshot_from_fmp(sym)
        profile_name = _clean_ticker_metadata_text(profile_row.get("companyName")) or _clean_ticker_metadata_text(profile_row.get("name"))
    except Exception:
        logger.exception("ticker identity profile lookup failed symbol=%s", sym)

    return resolve_ticker_identity(
        sym,
        canonical_profile_name=canonical_profile_name,
        issuer_company_names=_ticker_identity_event_candidates(candidate_events),
        metadata_name=metadata_name,
        profile_name=profile_name,
        manual_aliases=_TICKER_IDENTITY_MANUAL_ALIASES,
    )


def _clean_ticker_metadata_text(value: object) -> str | None:
    return _shell_text(value)


def _resolve_ticker_company_metadata(
    db: Session,
    sym: str,
    *,
    security: Security | None = None,
    profile_row: dict[str, Any] | None = None,
    fundamentals: FundamentalsCache | None = None,
) -> dict[str, str | None]:
    selected = _selected_ticker_identity(db, sym)
    if selected is not None:
        return selected
    metadata = get_ticker_meta(db, [sym], allow_refresh=False).get(sym) or {}
    profile_row = (
        profile_row
        if profile_row is not None
        else (_cached_profile_snapshot_if_available(sym) or _company_profile_snapshot_from_fmp(sym))
    )
    fundamentals = fundamentals if fundamentals is not None else _latest_fundamentals_row(db, sym)

    return {
        "sector": _clean_ticker_metadata_text(metadata.get("sector"))
        or _clean_ticker_metadata_text(profile_row.get("sector"))
        or _clean_ticker_metadata_text(fundamentals.sector if fundamentals is not None else None),
        "industry": _clean_ticker_metadata_text(metadata.get("industry"))
        or _clean_ticker_metadata_text(profile_row.get("industry"))
        or _clean_ticker_metadata_text(profile_row.get("sicDescription"))
        or _clean_ticker_metadata_text(profile_row.get("sic_description"))
        or _clean_ticker_metadata_text(fundamentals.industry if fundamentals is not None else None),
        "country": _clean_ticker_metadata_text(metadata.get("country"))
        or _clean_ticker_metadata_text(profile_row.get("country"))
        or _clean_ticker_metadata_text(fundamentals.country if fundamentals is not None else None),
        "exchange": _clean_ticker_metadata_text(metadata.get("exchange"))
        or _clean_ticker_metadata_text(profile_row.get("exchangeShortName"))
        or _clean_ticker_metadata_text(profile_row.get("exchange"))
        or _clean_ticker_metadata_text(profile_row.get("stockExchange"))
        or _clean_ticker_metadata_text(fundamentals.exchange if fundamentals is not None else None),
    }


def _ticker_limited_history_metadata(db: Session, sym: str) -> dict[str, Any]:
    row = db.execute(
        select(func.count(PriceCache.date), func.min(PriceCache.date), func.max(PriceCache.date))
        .where(PriceCache.symbol == sym)
    ).one()
    point_count = int(row[0] or 0)
    payload: dict[str, Any] = {"price_history_points": point_count}
    if row[1]:
        payload["price_history_start"] = row[1]
    if row[2]:
        payload["price_history_end"] = row[2]
    if point_count < 30:
        payload["limited_data_state"] = "limited_history"
        payload["limited_data_message"] = "Limited price history available"
    else:
        payload["limited_data_state"] = None
        payload["limited_data_message"] = None
    return payload


def _build_ticker_fallback_profile(sym: str, db: Session) -> dict | None:
    events = db.execute(
        select(Event)
        .where(func.upper(Event.symbol) == sym)
        .order_by(Event.event_date.desc(), Event.id.desc())
        .limit(200)
    ).scalars().all()

    if not events:
        return None

    name = _resolve_ticker_page_name(db, sym, events=events)
    confirmation_context = _ticker_confirmation_context(db, sym)
    options_flow_summary = confirmation_context["options_flow_summary"]
    confirmation_score_bundle = confirmation_context["confirmation_score_bundle"]
    signal_freshness = build_signal_freshness_bundle(sym, confirmation_score_bundle, lookback_days=30)
    technical_indicators = _ticker_technical_indicators(db, sym)
    profile_snapshot = _cached_profile_snapshot_if_available(sym) or _company_profile_snapshot_from_fmp(sym)
    fundamentals = _latest_fundamentals_row(db, sym)
    ticker_metadata = _resolve_ticker_company_metadata(
        db,
        sym,
        profile_row=profile_snapshot,
        fundamentals=fundamentals,
    )
    limited_history_metadata = _ticker_limited_history_metadata(db, sym)
    asset_class = _resolve_ticker_header_asset_class(
        db,
        sym,
        metadata=ticker_metadata,
        profile_snapshot=profile_snapshot,
        fundamentals=fundamentals,
    )
    identity_status = _ticker_identity_status(
        symbol=sym,
        name=name,
        exchange=ticker_metadata.get("exchange"),
        sector=ticker_metadata.get("sector"),
        industry=ticker_metadata.get("industry"),
        country=ticker_metadata.get("country"),
        security=None,
        quote_available=False,
    )

    return {
        "ticker": {
            "symbol": sym,
            "name": name,
            "asset_class": asset_class,
            **ticker_metadata,
            **limited_history_metadata,
            "identity_status": identity_status,
        },
        "top_members": [],
        "trades": [],
        "confirmation_score_bundle": confirmation_score_bundle,
        "options_flow_summary": options_flow_summary,
        "why_now": build_why_now_bundle(sym, confirmation_score_bundle, lookback_days=30),
        "signal_freshness": signal_freshness,
        "technical_indicators": technical_indicators,
    }


def _build_ticker_metadata_only_profile(sym: str, db: Session) -> dict | None:
    company_name = _resolve_ticker_page_name(db, sym)
    if not safe_company_identity_candidate(company_name, sym):
        return None

    confirmation_context = _ticker_confirmation_context(db, sym)
    options_flow_summary = confirmation_context["options_flow_summary"]
    confirmation_score_bundle = confirmation_context["confirmation_score_bundle"]
    signal_freshness = build_signal_freshness_bundle(sym, confirmation_score_bundle, lookback_days=30)
    technical_indicators = _ticker_technical_indicators(db, sym)
    profile_snapshot = _cached_profile_snapshot_if_available(sym) or _company_profile_snapshot_from_fmp(sym)
    fundamentals = _latest_fundamentals_row(db, sym)
    ticker_metadata = _resolve_ticker_company_metadata(
        db,
        sym,
        profile_row=profile_snapshot,
        fundamentals=fundamentals,
    )
    limited_history_metadata = _ticker_limited_history_metadata(db, sym)
    asset_class = _resolve_ticker_header_asset_class(
        db,
        sym,
        metadata=ticker_metadata,
        profile_snapshot=profile_snapshot,
        fundamentals=fundamentals,
    )
    identity_status = _ticker_identity_status(
        symbol=sym,
        name=company_name,
        exchange=ticker_metadata.get("exchange"),
        sector=ticker_metadata.get("sector"),
        industry=ticker_metadata.get("industry"),
        country=ticker_metadata.get("country"),
        security=None,
        quote_available=False,
    )

    return {
        "ticker": {
            "symbol": sym,
            "name": company_name,
            "asset_class": asset_class,
            **ticker_metadata,
            **limited_history_metadata,
            "identity_status": identity_status,
        },
        "top_members": [],
        "trades": [],
        "confirmation_score_bundle": confirmation_score_bundle,
        "options_flow_summary": options_flow_summary,
        "why_now": build_why_now_bundle(sym, confirmation_score_bundle, lookback_days=30),
        "signal_freshness": signal_freshness,
        "technical_indicators": technical_indicators,
    }


def _ticker_technical_indicators(db: Session, sym: str) -> dict:
    try:
        return build_ticker_technical_indicators(
            db,
            sym,
            lookback_days=90,
            release_connection_before_provider=True,
            hydrate_provider=False,
        )
    except Exception:
        logger.exception("technical_indicators failed symbol=%s", sym)
        return {
            "source": "daily_close_history",
            "asof": None,
            "price_points": 0,
            "rsi": {
                "status": "unavailable",
                "signal": "unavailable",
                "message": "RSI temporarily unavailable",
                "reason": "provider_error",
                "value": None,
                "period": 14,
            },
            "macd": {
                "status": "unavailable",
                "signal": "unavailable",
                "message": "MACD temporarily unavailable",
                "reason": "provider_error",
                "value": None,
            },
            "ema_trend": {
                "status": "unavailable",
                "signal": "unavailable",
                "message": "EMA trend temporarily unavailable",
                "reason": "provider_error",
                "value": None,
            },
        }


@app.post("/api/watchlists")
def create_watchlist(
    payload: WatchlistPayload,
    request: Request,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=422, detail="Watchlist name is required")

    existing = db.execute(
        _owned_watchlist_query(user).where(func.lower(Watchlist.name) == name.lower())
    ).scalar_one_or_none()
    if existing:
        raise HTTPException(status_code=409, detail="Watchlist name already exists")

    entitlements = current_entitlements(request, db)
    require_feature(
        entitlements,
        "watchlists",
        message="Watchlist creation is included with Premium.",
    )
    current_count = int(
        db.execute(
            select(func.count()).select_from(Watchlist).where(Watchlist.owner_user_id == user.id)
        ).scalar_one()
        or 0
    )
    enforce_limit(
        entitlements,
        "watchlists",
        current_count=current_count,
        message="Your current plan has reached its watchlist limit. Upgrade to create more.",
    )

    w = Watchlist(name=name, owner_user_id=user.id)
    db.add(w)
    try:
        db.flush()
        db.add(WatchlistViewState(watchlist_id=w.id, last_seen_at=datetime.now(timezone.utc)))
        ensure_default_intraday_price_move_alert(db, user_id=user.id, watchlist_id=w.id)
        daily_enabled = bool(user.watchlist_activity_notifications)
        intraday_enabled = daily_enabled and bool(user.signals_notifications)
        delivery_mode = "daily" if daily_enabled else "off"
        upsert_subscription(
            db,
            email=user.email,
            source_type="watchlist",
            source_id=str(w.id),
            source_name=w.name,
            source_payload={
                "daily_digest_enabled": daily_enabled,
                "intraday_alerts_enabled": intraday_enabled,
                "alert_delivery_modes": {
                    category: delivery_mode for category in WATCHLIST_ALERT_CATEGORIES
                },
            },
            frequency="daily",
            only_if_new=True,
            active=daily_enabled,
            alert_triggers=[],
            min_smart_score=None,
            large_trade_amount=None,
        )
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Watchlist name already exists")
    return {"id": w.id, "name": w.name, "symbols": [], "targets": []}


def _next_default_watchlist_name(db: Session) -> str:
    # Watchlist names are currently globally unique. Keep the existing numbered
    # default naming convention while avoiding a collision with another account.
    used_numbers: set[int] = set()
    rows = db.execute(select(Watchlist.name).where(Watchlist.name.ilike("watchlist %"))).scalars().all()
    for value in rows:
        match = re.fullmatch(r"watchlist\s+(\d+)", (value or "").strip(), flags=re.IGNORECASE)
        if match:
            used_numbers.add(int(match.group(1)))
    number = 1
    while number in used_numbers:
        number += 1
    return f"Watchlist {number}"


@app.post("/api/watchlists/follow")
def follow_ticker(payload: FollowTickerPayload, request: Request, db: Session = Depends(get_db)):
    """Follow a ticker through the normal watchlist membership and alert pipeline."""
    user = _require_account(request, db)
    symbol = normalize_symbol(payload.symbol)
    if not symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required")
    security = _resolve_watchlist_security(db, symbol)

    existing = db.execute(
        select(Watchlist)
        .join(WatchlistItem, WatchlistItem.watchlist_id == Watchlist.id)
        .where(Watchlist.owner_user_id == user.id)
        .where(WatchlistItem.target_type == "ticker")
        .where(WatchlistItem.security_id == security.id)
        .order_by(Watchlist.name.asc(), Watchlist.id.asc())
    ).scalars().first()
    if existing is not None:
        return {
            "status": "exists",
            "symbol": security.symbol,
            "watchlist": {"id": existing.id, "name": existing.name, "symbols": [security.symbol], "targets": []},
        }

    entitlements = current_entitlements(request, db)
    watchlist = db.execute(_owned_watchlist_query(user).order_by(Watchlist.name.asc(), Watchlist.id.asc())).scalars().first()
    if watchlist is None:
        require_feature(entitlements, "watchlists", message="Watchlist creation is included with Premium.")
        current_count = int(
            db.execute(select(func.count()).select_from(Watchlist).where(Watchlist.owner_user_id == user.id)).scalar_one() or 0
        )
        enforce_limit(
            entitlements,
            "watchlists",
            current_count=current_count,
            message="Your current plan has reached its watchlist limit. Upgrade to create more.",
        )
        watchlist = Watchlist(name=_next_default_watchlist_name(db), owner_user_id=user.id)
        db.add(watchlist)
        try:
            db.flush()
            db.add(WatchlistViewState(watchlist_id=watchlist.id, last_seen_at=datetime.now(timezone.utc)))
            ensure_default_intraday_price_move_alert(db, user_id=user.id, watchlist_id=watchlist.id)
            daily_enabled = bool(user.watchlist_activity_notifications)
            intraday_enabled = daily_enabled and bool(user.signals_notifications)
            delivery_mode = "daily" if daily_enabled else "off"
            upsert_subscription(
                db,
                email=user.email,
                source_type="watchlist",
                source_id=str(watchlist.id),
                source_name=watchlist.name,
                source_payload={
                    "daily_digest_enabled": daily_enabled,
                    "intraday_alerts_enabled": intraday_enabled,
                    "alert_delivery_modes": {category: delivery_mode for category in WATCHLIST_ALERT_CATEGORIES},
                },
                frequency="daily",
                only_if_new=True,
                active=daily_enabled,
                alert_triggers=[],
                min_smart_score=None,
                large_trade_amount=None,
            )
        except IntegrityError:
            db.rollback()
            raise HTTPException(status_code=409, detail="Unable to create a default watchlist. Please try again.")

    require_feature(entitlements, "watchlist_tickers", message=_watchlist_target_limit_message("ticker"))
    current_count = int(
        db.execute(
            select(func.count())
            .select_from(WatchlistItem)
            .where(WatchlistItem.watchlist_id == watchlist.id)
            .where(WatchlistItem.target_type == "ticker")
        ).scalar_one()
        or 0
    )
    enforce_limit(
        entitlements,
        "watchlist_tickers",
        current_count=current_count,
        message=_watchlist_target_limit_message("ticker"),
    )
    db.add(
        WatchlistItem(
            watchlist_id=watchlist.id,
            security_id=security.id,
            target_type="ticker",
            target_value=security.symbol,
            target_label=security.symbol,
        )
    )
    db.commit()
    return {
        "status": "added",
        "symbol": security.symbol,
        "watchlist": {"id": watchlist.id, "name": watchlist.name, "symbols": [security.symbol], "targets": []},
    }


def _watchlist_symbols(db: Session, watchlist_id: int) -> list[str]:
    symbols = (
        db.execute(
            select(Security.symbol)
            .join(WatchlistItem, WatchlistItem.security_id == Security.id)
            .where(WatchlistItem.watchlist_id == watchlist_id)
            .where(WatchlistItem.target_type == "ticker")
        )
        .scalars()
        .all()
    )
    return [normalized for symbol in symbols if (normalized := normalize_symbol(symbol))]


def _watchlist_non_ticker_targets(db: Session, watchlist_id: int) -> dict[str, list[dict[str, str | int | None]]]:
    targets = {"members": [], "insiders": [], "departments": [], "institutions": []}
    rows = (
        db.execute(
            select(WatchlistItem)
            .where(WatchlistItem.watchlist_id == watchlist_id)
            .where(WatchlistItem.target_type != "ticker")
            .order_by(WatchlistItem.target_type.asc(), WatchlistItem.target_label.asc(), WatchlistItem.target_value.asc())
        )
        .scalars()
        .all()
    )
    target_keys = {
        "member": "members",
        "insider": "insiders",
        "department": "departments",
        "institution": "institutions",
    }
    for row in rows:
        key = target_keys.get(row.target_type or "")
        if key:
            targets[key].append(_watchlist_target_response(row))
    return targets


@app.get("/api/insights/news", dependencies=[Depends(rate_limit_provider_backed)])
def list_insights_news(
    page: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=50),
    db: Session = Depends(get_db),
):
    return get_insights_headlines(db, page=page, limit=limit)


@app.get("/api/insights/news/{category}", dependencies=[Depends(rate_limit_provider_backed)])
def list_insights_category_news(
    category: str,
    page: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=50),
):
    return get_insights_category_news(category, page=page, limit=limit)


@app.get("/api/insights/macro-snapshot", dependencies=[Depends(rate_limit_provider_backed)])
def insights_macro_snapshot(refresh: bool = Query(False), db: Session = Depends(get_db)):
    if refresh:
        return refresh_insights_snapshot(db)
    return get_insights_snapshot(db)


@app.get("/api/insights/snapshot")
def insights_snapshot(refresh: bool = Query(False), db: Session = Depends(get_db)):
    if refresh:
        return refresh_insights_snapshot(db)
    return get_insights_snapshot(db)


@app.get("/api/insights/overview", dependencies=[Depends(rate_limit_provider_backed)])
def insights_overview(db: Session = Depends(get_db)):
    return get_insights_quote_overview(db)


@app.get("/api/insights/macro-positioning")
def insights_macro_positioning(request: Request, db: Session = Depends(get_db)):
    entitlements = current_entitlements(request, db)
    if "macro_positioning" not in entitlements.features:
        return locked_insights_macro_positioning_payload()
    return get_insights_macro_positioning(db)


@app.get("/api/tickers/{symbol}/news")
def ticker_news(
    symbol: str,
    page: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=50),
):
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required.")

    started_at = perf_counter()
    payload = _normalize_ticker_items_payload(get_stock_news(symbol=normalized_symbol, page=page, limit=limit))
    if not payload["items"] and payload.get("status") != "unavailable":
        payload = {**payload, "message": "No recent news found."}
    _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="news", payload=payload, started_at=started_at)
    return payload


@app.get("/api/tickers/{symbol}/press-releases")
def ticker_press_releases(
    symbol: str,
    page: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=50),
):
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required.")

    started_at = perf_counter()
    payload = _normalize_ticker_items_payload(get_press_releases(symbol=normalized_symbol, page=page, limit=limit))
    if not payload["items"] and payload.get("status") != "unavailable" and payload.get("provider") != "sec_edgar_earnings":
        payload = {**payload, "message": "No press releases found."}
    _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="press_releases", payload=payload, started_at=started_at)
    return payload


@app.get("/api/tickers/{symbol}/financials", dependencies=[Depends(rate_limit_provider_backed)])
def ticker_financials(symbol: str):
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required.")
    started_at = perf_counter()
    payload = _normalize_ticker_financials_payload(get_ticker_financials(normalized_symbol))
    _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="financials", payload=payload, started_at=started_at)
    return payload


@app.get("/api/tickers/{symbol}/valuation", dependencies=[Depends(rate_limit_provider_backed)])
def ticker_valuation(symbol: str):
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required.")
    started_at = perf_counter()
    payload = get_ticker_valuation(normalized_symbol)
    _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="valuation", payload=payload, started_at=started_at)
    return payload


@app.get("/api/tickers/{symbol}/sec-filings")
def ticker_sec_filings(
    symbol: str,
    from_date: str | None = Query(default=None, alias="from"),
    to_date: str | None = Query(default=None, alias="to"),
    page: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=100),
):
    normalized_symbol = normalize_symbol(symbol)
    if not normalized_symbol:
        raise HTTPException(status_code=422, detail="Ticker symbol is required.")

    started_at = perf_counter()
    today = date.today()
    default_from = today - timedelta(days=365)
    from_value = from_date or default_from.isoformat()
    to_value = to_date or today.isoformat()
    try:
        window_days = max(1, (date.fromisoformat(to_value[:10]) - date.fromisoformat(from_value[:10])).days)
    except ValueError:
        window_days = 365
    payload = _normalize_ticker_items_payload(get_sec_filings(
        symbol=normalized_symbol,
        from_date=from_value,
        to_date=to_value,
        page=page,
        limit=limit,
    ), window_days=window_days)
    if not payload["items"] and payload.get("status") != "unavailable":
        payload = {**payload, "message": "No recent filings found."}
    _log_ticker_endpoint_payload(symbol=normalized_symbol, endpoint="sec_filings", payload=payload, started_at=started_at)
    return payload


def _watchlist_unseen_count(db: Session, watchlist_id: int, last_seen_at: datetime | None, user_id: int | None = None) -> int:
    return watchlist_unread_count(db, watchlist_id, last_seen_at, user_id=user_id)


def _watchlist_view_summary(db: Session, watchlist_id: int, user_id: int | None = None) -> dict:
    return watchlist_unread_summary(db, watchlist_id, user_id=user_id)


def _disabled_monitoring_sources(db: Session, user_id: int) -> set[tuple[str, str]]:
    """Return source-level monitoring opt-outs without touching source data."""
    return {
        (str(source_type), str(source_id))
        for source_type, source_id in db.execute(
            select(MonitoringSourcePreference.source_type, MonitoringSourcePreference.source_id).where(
                MonitoringSourcePreference.user_id == user_id,
                MonitoringSourcePreference.is_monitored.is_(False),
            )
        ).all()
    }


@app.get("/api/watchlists")
def list_watchlists(request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    rows = db.execute(
        select(Watchlist.id, Watchlist.name, func.count(WatchlistItem.id))
        .outerjoin(
            WatchlistItem,
            and_(WatchlistItem.watchlist_id == Watchlist.id, WatchlistItem.target_type == "ticker"),
        )
        .where(Watchlist.owner_user_id == user.id)
        .group_by(Watchlist.id, Watchlist.name)
        .order_by(Watchlist.name.asc())
    ).all()
    watchlist_ids = [int(row[0]) for row in rows]
    symbols_by_watchlist: dict[int, list[str]] = {watchlist_id: [] for watchlist_id in watchlist_ids}
    if watchlist_ids:
        for watchlist_id, symbol in db.execute(
            select(WatchlistItem.watchlist_id, Security.symbol)
            .join(Security, WatchlistItem.security_id == Security.id)
            .where(WatchlistItem.watchlist_id.in_(watchlist_ids))
            .where(WatchlistItem.target_type == "ticker")
            .order_by(WatchlistItem.watchlist_id.asc(), Security.symbol.asc())
        ).all():
            if symbol:
                symbols_by_watchlist[int(watchlist_id)].append(str(symbol).strip().upper())
    unread_counts: dict[str, int] = {}
    if watchlist_ids:
        unread_rows = db.execute(
            select(MonitoringAlert.source_id, func.count())
            .where(MonitoringAlert.user_id == user.id)
            .where(MonitoringAlert.source_type == "watchlist")
            .where(MonitoringAlert.source_id.in_([str(watchlist_id) for watchlist_id in watchlist_ids]))
            .where(MonitoringAlert.read_at.is_(None), MonitoringAlert.dismissed_at.is_(None))
            .group_by(MonitoringAlert.source_id)
        ).all()
        unread_counts = {str(source_id): int(count or 0) for source_id, count in unread_rows}
    # Until the background sweep has created MonitoringAlert rows for an older
    # watchlist, retain the checkpoint-based unread calculation. Once alerts
    # exist, the grouped query above avoids the former per-watchlist N+1 work.
    fallback_summaries = {
        watchlist_id: _watchlist_view_summary(db, watchlist_id, user.id)
        for watchlist_id in watchlist_ids
        if str(watchlist_id) not in unread_counts
    }
    return [
        {
            "id": int(watchlist_id),
            "name": name,
            "ticker_count": int(ticker_count or 0),
            "symbols": symbols_by_watchlist.get(int(watchlist_id), []),
            "unseen_count": unread_counts.get(str(watchlist_id), fallback_summaries.get(watchlist_id, {}).get("unseen_count", 0)),
            "unread_count": unread_counts.get(str(watchlist_id), fallback_summaries.get(watchlist_id, {}).get("unread_count", 0)),
            "new_count": unread_counts.get(str(watchlist_id), fallback_summaries.get(watchlist_id, {}).get("new_count", 0)),
        }
        for watchlist_id, name, ticker_count in rows
    ]


def _monitored_watchlists_for_user(request: Request, db: Session, user: UserAccount) -> list[Watchlist]:
    entitlements = current_entitlements(request, db)
    source_limit = max(int(entitlements.limit("monitoring_sources") or 0), 0)
    if source_limit <= 0:
        return []
    disabled_ids = [int(source_id) for source_type, source_id in _disabled_monitoring_sources(db, user.id) if source_type == "watchlist" and source_id.isdigit()]
    query = _owned_watchlist_query(user).order_by(Watchlist.name.asc(), Watchlist.id.asc())
    if disabled_ids:
        query = query.where(Watchlist.id.not_in(disabled_ids))
    return (
        db.execute(query.limit(source_limit))
        .scalars()
        .all()
    )


def _refresh_monitored_watchlist_alerts(request: Request, db: Session, user: UserAccount) -> list[Watchlist]:
    watchlists = _monitored_watchlists_for_user(request, db, user)
    for watchlist in watchlists:
        refresh_watchlist_alerts(db, user_id=user.id, watchlist=watchlist, lookback_days=7)
    return watchlists


def _refresh_watchlist_alerts_background(user_id: int, watchlist_id: int) -> None:
    db = SessionLocal()
    try:
        watchlist = db.get(Watchlist, watchlist_id)
        if watchlist is None or watchlist.owner_user_id != user_id:
            return
        refresh_watchlist_alerts(db, user_id=user_id, watchlist=watchlist, lookback_days=7)
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("watchlist_alert_refresh_background_failed user_id=%s watchlist_id=%s", user_id, watchlist_id)
    finally:
        db.close()


def _refresh_monitored_saved_screen_alerts(request: Request, db: Session, user: UserAccount) -> list[SavedScreen]:
    screens = _monitored_saved_screens_for_user(request, db, user)
    ensure_alerts_for_saved_screen_events(db, user_id=user.id, screens=screens)
    return screens


def _monitoring_watchlist_counts(db: Session, watchlists: list[Watchlist], user_id: int | None = None) -> dict[int, int]:
    return watchlist_unread_counts(db, [watchlist.id for watchlist in watchlists], user_id=user_id)


def _monitored_saved_screens_for_user(request: Request, db: Session, user: UserAccount) -> list[SavedScreen]:
    entitlements = current_entitlements(request, db)
    if not entitlements.has_feature("screener_monitoring"):
        return []
    allowed_screen_ids = monitored_source_ids(db, user_id=user.id, entitlements=entitlements)["saved_screen_ids"]
    subscribed_screen_ids = _saved_screen_subscription_ids_for_user(db, user)
    disabled_source_ids = {
        source_id
        for source_type, source_id in _disabled_monitoring_sources(db, user.id)
        if source_type == "saved_screen"
    }
    screen_ids = {
        screen_id
        for screen_id in set(allowed_screen_ids).union(subscribed_screen_ids)
        if str(screen_id) not in disabled_source_ids
    }
    if not screen_ids:
        return []
    return (
        db.execute(
            select(SavedScreen)
            .where(SavedScreen.user_id == user.id)
            .where(SavedScreen.id.in_(screen_ids))
        )
        .scalars()
        .all()
    )


def _saved_screen_id_from_source_id(source_id: str | None) -> int | None:
    raw = str(source_id or "").strip()
    if not raw:
        return None
    if raw.isdigit():
        return int(raw)
    prefix = "saved-screen:"
    if raw.startswith(prefix):
        value = raw[len(prefix) :]
        if value.isdigit():
            return int(value)
    return None


def _saved_screen_id_from_subscription(subscription: NotificationSubscription) -> int | None:
    direct = _saved_screen_id_from_source_id(subscription.source_id)
    if direct is not None:
        return direct
    try:
        payload = json.loads(subscription.source_payload_json or "{}")
    except (TypeError, ValueError):
        payload = {}
    if not isinstance(payload, dict):
        return None
    for key in ("saved_screen_id", "savedScreenId", "id", "scopeKey"):
        parsed = _saved_screen_id_from_source_id(str(payload.get(key) or ""))
        if parsed is not None:
            return parsed
    return None


def _saved_screen_notification_subscriptions_for_user(db: Session, user: UserAccount) -> list[NotificationSubscription]:
    try:
        return (
            db.execute(
                select(NotificationSubscription)
                .where(func.lower(NotificationSubscription.email) == str(user.email or "").strip().lower())
                .where(NotificationSubscription.active.is_(True))
                .where(func.lower(NotificationSubscription.source_type).in_(("saved_view", "saved_screen")))
                .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
            )
            .scalars()
            .all()
        )
    except OperationalError as exc:
        db.rollback()
        if "notification_subscriptions" not in str(exc).lower():
            raise
        return []


def _saved_screen_subscription_ids_for_user(db: Session, user: UserAccount) -> set[int]:
    return {
        screen_id
        for subscription in _saved_screen_notification_subscriptions_for_user(db, user)
        for screen_id in [_saved_screen_id_from_subscription(subscription)]
        if screen_id is not None
    }


def _saved_screen_alert_unread_counts(db: Session, user_id: int) -> dict[tuple[str, str], int]:
    disabled_sources = _disabled_monitoring_sources(db, user_id)
    return {
        key: count
        for key, count in unread_count_by_source(db, user_id=user_id).items()
        if key[0] != "watchlist" and key not in disabled_sources
    }


def _monitoring_alert_source_names(db: Session, user_id: int) -> dict[tuple[str, str], str]:
    rows = (
        db.execute(
            select(MonitoringAlert.source_type, MonitoringAlert.source_id, MonitoringAlert.source_name)
            .where(MonitoringAlert.user_id == user_id, MonitoringAlert.dismissed_at.is_(None))
            .order_by(MonitoringAlert.event_created_at.desc(), MonitoringAlert.id.desc())
        )
        .all()
    )
    names: dict[tuple[str, str], str] = {}
    for source_type, source_id, source_name in rows:
        key = (str(source_type), str(source_id))
        if key not in names and source_name:
            names[key] = str(source_name)
    return names


def _notification_subscription_ids_for_user(db: Session, user: UserAccount) -> dict[tuple[str, str], int]:
    try:
        rows = (
            db.execute(
                select(NotificationSubscription)
                .where(func.lower(NotificationSubscription.email) == str(user.email or "").strip().lower())
                .where(NotificationSubscription.active.is_(True))
                .order_by(NotificationSubscription.updated_at.desc(), NotificationSubscription.id.desc())
            )
            .scalars()
            .all()
        )
    except OperationalError as exc:
        db.rollback()
        if "notification_subscriptions" not in str(exc).lower():
            raise
        return {}
    ids: dict[tuple[str, str], int] = {}
    for subscription in rows:
        key = (str(subscription.source_type), str(subscription.source_id))
        if key not in ids:
            ids[key] = int(subscription.id)
        if str(subscription.source_type) in {"saved_view", "saved_screen"}:
            saved_screen_id = _saved_screen_id_from_subscription(subscription)
            if saved_screen_id is not None:
                ids.setdefault(("saved_screen", str(saved_screen_id)), int(subscription.id))
    return ids


def _strategy_subscription_sources(db: Session, user: UserAccount) -> list[dict[str, object]]:
    rows = (
        db.execute(
            select(StrategySubscription, StrategyDefinition)
            .join(StrategyDefinition, StrategyDefinition.id == StrategySubscription.strategy_id)
            .where(StrategySubscription.user_id == user.id)
            .where(StrategySubscription.is_active.is_(True))
            .where(StrategyDefinition.status == "published")
            .order_by(StrategyDefinition.name.asc(), StrategyDefinition.id.asc())
        )
        .all()
    )
    return [
        {
            "id": strategy.slug,
            "type": "strategy",
            "name": strategy.name,
            "subscription_id": int(subscription.id),
            "unread_count": 0,
            "new_count": 0,
        }
        for subscription, strategy in rows
    ]


def _monitoring_source_metadata_payload(request: Request, db: Session, user: UserAccount) -> list[dict[str, object]]:
    """Load source identity only; unread badge counts are intentionally separate."""
    watchlists = _monitored_watchlists_for_user(request, db, user)
    saved_screens = _monitored_saved_screens_for_user(request, db, user)
    subscription_ids = _notification_subscription_ids_for_user(db, user)
    sources: list[dict[str, object]] = [
        {
            "id": str(watchlist.id),
            "type": "watchlist",
            "name": watchlist.name,
            "subscription_id": subscription_ids.get(("watchlist", str(watchlist.id))),
            "unread_count": 0,
            "new_count": 0,
        }
        for watchlist in watchlists
    ]
    sources.extend(
        {
            "id": str(screen.id),
            "type": "saved_screen",
            "name": screen.name,
            "subscription_id": subscription_ids.get(("saved_screen", str(screen.id))) or subscription_ids.get(("saved_view", str(screen.id))),
            "unread_count": 0,
            "new_count": 0,
        }
        for screen in saved_screens
    )
    known_source_keys = {(str(source["type"]), str(source["id"])) for source in sources}
    disabled_sources = _disabled_monitoring_sources(db, user.id)
    alert_source_rows = db.execute(
        select(MonitoringAlert.source_type, MonitoringAlert.source_id, func.max(MonitoringAlert.source_name))
        .where(MonitoringAlert.user_id == user.id, MonitoringAlert.dismissed_at.is_(None))
        .group_by(MonitoringAlert.source_type, MonitoringAlert.source_id)
    ).all()
    for source_type, source_id, source_name in alert_source_rows:
        key = (str(source_type), str(source_id))
        if key in known_source_keys or key in disabled_sources:
            continue
        sources.append(
            {
                "id": key[1],
                "type": key[0],
                "name": str(source_name or key[0].replace("_", " ").title()),
                "subscription_id": subscription_ids.get(key),
                "unread_count": 0,
                "new_count": 0,
            }
        )
        known_source_keys.add(key)
    for source in _strategy_subscription_sources(db, user):
        key = (str(source["type"]), str(source["id"]))
        if key not in known_source_keys:
            sources.append(source)
            known_source_keys.add(key)
    return sources


def _monitoring_unread_total(request: Request, db: Session, user: UserAccount) -> int:
    watchlists = _monitored_watchlists_for_user(request, db, user)
    watchlist_counts = _monitoring_watchlist_counts(db, watchlists, user.id)
    saved_screen_counts = _saved_screen_alert_unread_counts(db, user.id)
    return sum(watchlist_counts.values()) + sum(saved_screen_counts.values())


def _monitoring_counts_payload(
    request: Request,
    db: Session,
    user: UserAccount,
    *,
    watchlists: list[Watchlist] | None = None,
    saved_screens: list[SavedScreen] | None = None,
) -> dict[str, object]:
    resolved_watchlists = watchlists if watchlists is not None else _monitored_watchlists_for_user(request, db, user)
    resolved_saved_screens = saved_screens if saved_screens is not None else _monitored_saved_screens_for_user(request, db, user)
    watchlist_counts = _monitoring_watchlist_counts(db, resolved_watchlists, user.id)
    alert_source_counts = _saved_screen_alert_unread_counts(db, user.id)
    alert_source_names = _monitoring_alert_source_names(db, user.id)
    subscription_ids = _notification_subscription_ids_for_user(db, user)
    sources = [
        {
            "id": str(watchlist.id),
            "type": "watchlist",
            "name": watchlist.name,
            "subscription_id": subscription_ids.get(("watchlist", str(watchlist.id))),
            "unread_count": watchlist_counts.get(watchlist.id, 0),
            "new_count": watchlist_counts.get(watchlist.id, 0),
        }
        for watchlist in resolved_watchlists
    ]
    sources.extend(
        {
            "id": str(screen.id),
            "type": "saved_screen",
            "name": screen.name,
            "subscription_id": subscription_ids.get(("saved_screen", str(screen.id))) or subscription_ids.get(("saved_view", str(screen.id))),
            "unread_count": alert_source_counts.get(("saved_screen", str(screen.id)), 0),
            "new_count": alert_source_counts.get(("saved_screen", str(screen.id)), 0),
        }
        for screen in resolved_saved_screens
    )
    known_source_keys = {(str(source["type"]), str(source["id"])) for source in sources}
    for (source_type, source_id), unread in sorted(alert_source_counts.items(), key=lambda item: (item[0][0], item[0][1])):
        if (source_type, source_id) in known_source_keys:
            continue
        sources.append(
            {
                "id": source_id,
                "type": source_type,
                "name": alert_source_names.get((source_type, source_id)) or source_type.replace("_", " ").title(),
                "subscription_id": subscription_ids.get((source_type, source_id)),
                "unread_count": unread,
                "new_count": unread,
            }
        )
        known_source_keys.add((source_type, source_id))
    for source in _strategy_subscription_sources(db, user):
        key = (str(source["type"]), str(source["id"]))
        if key not in known_source_keys:
            sources.append(source)
            known_source_keys.add(key)
    total_watchlist_unread = sum(watchlist_counts.values())
    total_saved_screen_unread = sum(count for (source_type, _source_id), count in alert_source_counts.items() if source_type == "saved_screen")
    total_alert_source_unread = sum(alert_source_counts.values())
    return {
        "total_unread": total_watchlist_unread + total_alert_source_unread,
        "watchlist_unread": total_watchlist_unread,
        "saved_screen_unread": total_saved_screen_unread,
        "unread_sources_count": sum(1 for source in sources if int(source["unread_count"] or 0) > 0),
        "sources": sources,
    }


class MonitoringItemsMutation(BaseModel):
    item_ids: list[int]


@app.get("/api/monitoring/unread-count")
def get_monitoring_unread_count(request: Request, db: Session = Depends(get_db)):
    try:
        user = _require_account(request, db)
        counts = _monitoring_counts_payload(request, db, user)
        total = int(counts["total_unread"])
        return {
            "unread_count": total,
            "total_unread_count": total,
            "unread_watchlist_updates": counts["watchlist_unread"],
            "unread_saved_screen_updates": counts["saved_screen_unread"],
            "unread_sources_count": counts["unread_sources_count"],
            "counts": counts,
        }
    except OperationalError as exc:
        db.rollback()
        if not is_database_locked_error(exc):
            raise
        logger.warning("monitoring_unread_count temporarily_unavailable database_locked")
        return {"unread_count": 0, "status": "temporarily_unavailable"}


@app.get("/api/monitoring/inbox")
def get_monitoring_inbox(request: Request, db: Session = Depends(get_db), refresh: bool = False):
    user = _require_account(request, db)
    if refresh:
        watchlists = _refresh_monitored_watchlist_alerts(request, db, user)
        saved_screens = _refresh_monitored_saved_screen_alerts(request, db, user)
        db.commit()
    else:
        watchlists = _monitored_watchlists_for_user(request, db, user)
        saved_screens = _monitored_saved_screens_for_user(request, db, user)

    counts = _monitoring_counts_payload(request, db, user, watchlists=watchlists, saved_screens=saved_screens)
    entitlements = current_entitlements(request, db)
    disabled_sources = _disabled_monitoring_sources(db, user.id)
    alerts = [
        monitoring_alert_to_dict(alert, can_view_signal_context=entitlements.has_feature("signals"))
        # The monitoring screen paginates this client-side. Do not silently
        # truncate history at 100 records (four 25-item pages), otherwise
        # older alerts cannot be selected and deleted.
        for alert in recent_alerts(db, user_id=user.id, unread_only=False, limit=None)
        if (str(alert.source_type), str(alert.source_id)) not in disabled_sources
    ]
    unread_alerts = [item for item in alerts if item.get("is_unread")]
    return {
        "unread_total": counts["total_unread"],
        "sources": counts["sources"],
        "counts": counts,
        "screen_changes": [],
        "latest_important": unread_alerts[:8],
        "alerts": alerts,
        "items": alerts,
    }


@app.delete("/api/monitoring/sources/{source_type}/{source_id}", status_code=204, dependencies=[Depends(rate_limit_notification_mutation)])
def stop_monitoring_source(source_type: str, source_id: str, request: Request, db: Session = Depends(get_db)):
    """Stop monitoring a source without deleting the underlying source object."""
    user = _require_account(request, db)
    normalized_type = "saved_screen" if source_type in {"saved_screen", "saved-screen", "saved_view"} else source_type
    normalized_id = str(source_id).strip()
    if normalized_type not in {"watchlist", "saved_screen", "strategy"} or not normalized_id:
        raise HTTPException(status_code=422, detail="Unsupported monitoring source.")

    if normalized_type == "watchlist":
        watchlist_id = int(normalized_id) if normalized_id.isdigit() else -1
        _get_owned_watchlist(db, user, watchlist_id)
    elif normalized_type == "saved_screen":
        saved_screen_id = int(normalized_id) if normalized_id.isdigit() else -1
        saved_screen = db.get(SavedScreen, saved_screen_id)
        if saved_screen is None or saved_screen.user_id != user.id:
            raise HTTPException(status_code=404, detail="Saved screen not found.")
    else:
        subscription = (
            db.execute(
                select(StrategySubscription)
                .join(StrategyDefinition, StrategyDefinition.id == StrategySubscription.strategy_id)
                .where(StrategySubscription.user_id == user.id, StrategyDefinition.slug == normalized_id)
            )
            .scalars()
            .first()
        )
        if subscription is None:
            raise HTTPException(status_code=404, detail="Strategy monitoring subscription not found.")
        db.delete(subscription)
        db.commit()
        return None

    preference = db.execute(
        select(MonitoringSourcePreference).where(
            MonitoringSourcePreference.user_id == user.id,
            MonitoringSourcePreference.source_type == normalized_type,
            MonitoringSourcePreference.source_id == normalized_id,
        )
    ).scalar_one_or_none()
    if preference is None:
        preference = MonitoringSourcePreference(user_id=user.id, source_type=normalized_type, source_id=normalized_id, is_monitored=False)
        db.add(preference)
    else:
        preference.is_monitored = False

    subscriptions = db.execute(
        select(NotificationSubscription).where(func.lower(NotificationSubscription.email) == str(user.email or "").strip().lower())
    ).scalars().all()
    for subscription in subscriptions:
        subscription_type = str(subscription.source_type)
        matches = subscription_type == normalized_type and str(subscription.source_id) == normalized_id
        if normalized_type == "saved_screen" and subscription_type in {"saved_screen", "saved_view"}:
            matches = _saved_screen_id_from_subscription(subscription) == int(normalized_id)
        if matches:
            db.delete(subscription)
    db.commit()
    return None


@app.post("/api/monitoring/items/mark-read", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_items_read(payload: MonitoringItemsMutation, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    marked = mark_alerts_read(db, user_id=user.id, alert_ids=payload.item_ids)
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    return {"item_ids": payload.item_ids, "read": True, "marked_read": marked, "unread_count": counts["total_unread"], "counts": counts}


@app.post("/api/monitoring/items/mark-unread", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_items_unread(payload: MonitoringItemsMutation, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    marked = mark_alerts_unread(db, user_id=user.id, alert_ids=payload.item_ids)
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    return {"item_ids": payload.item_ids, "read": False, "marked_unread": marked, "unread_count": counts["total_unread"], "counts": counts}


@app.post("/api/monitoring/items/dismiss", dependencies=[Depends(rate_limit_notification_mutation)])
def dismiss_monitoring_items(payload: MonitoringItemsMutation, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    dismissed = dismiss_alerts(db, user_id=user.id, alert_ids=payload.item_ids)
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    return {
        "item_ids": payload.item_ids,
        "dismissed": dismissed,
        "unread_count": counts["total_unread"],
        "counts": counts,
    }


@app.post("/api/monitoring/alerts/{alert_id}/read", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_alert_read(alert_id: int, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    if not mark_alert_read(db, user_id=user.id, alert_id=alert_id):
        raise HTTPException(status_code=404, detail="Alert not found")
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    return {"id": alert_id, "read": True, "unread_count": counts["total_unread"], "counts": counts}


@app.post("/api/monitoring/alerts/{alert_id}/unread", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_alert_unread(alert_id: int, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    if not mark_alert_unread(db, user_id=user.id, alert_id=alert_id):
        raise HTTPException(status_code=404, detail="Alert not found")
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    return {"id": alert_id, "read": False, "unread_count": counts["total_unread"], "counts": counts}


def _require_owned_monitoring_source(
    db: Session,
    user: UserAccount,
    source_type: str,
    source_id: str,
) -> tuple[str, Watchlist | None]:
    """Validate that a bulk source mutation is scoped to one of the user's sources."""
    normalized_type = "saved_screen" if source_type in {"saved_screen", "saved-screen", "saved_view"} else source_type
    normalized_id = str(source_id).strip()
    if normalized_type not in {"watchlist", "saved_screen", "strategy"} or not normalized_id:
        raise HTTPException(status_code=422, detail="Unsupported monitoring source.")

    if normalized_type == "watchlist":
        watchlist_id = int(normalized_id) if normalized_id.isdigit() else -1
        return normalized_type, _get_owned_watchlist(db, user, watchlist_id)

    if normalized_type == "saved_screen":
        saved_screen_id = int(normalized_id) if normalized_id.isdigit() else -1
        saved_screen = db.get(SavedScreen, saved_screen_id)
        if saved_screen is None or saved_screen.user_id != user.id:
            raise HTTPException(status_code=404, detail="Saved screen not found.")
        return normalized_type, None

    subscription = (
        db.execute(
            select(StrategySubscription)
            .join(StrategyDefinition, StrategyDefinition.id == StrategySubscription.strategy_id)
            .where(StrategySubscription.user_id == user.id, StrategyDefinition.slug == normalized_id)
        )
        .scalars()
        .first()
    )
    if subscription is None:
        raise HTTPException(status_code=404, detail="Strategy monitoring subscription not found.")
    return normalized_type, None


def _monitoring_source_unread_count(counts: dict[str, Any], source_type: str, source_id: str) -> int:
    normalized_id = str(source_id)
    for source in counts.get("sources", []):
        if not isinstance(source, dict):
            continue
        raw_source_type = str(source.get("type") or "")
        normalized_source_type = "saved_screen" if raw_source_type in {"saved_screen", "saved-screen", "saved_view"} else raw_source_type
        if normalized_source_type == source_type and str(source.get("id") or "") == normalized_id:
            return max(int(source.get("unread_count") or 0), 0)
    return 0


@app.post("/api/monitoring/sources/{source_id}/mark-read", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_source_read(source_id: str, request: Request, db: Session = Depends(get_db), source_type: str = "watchlist"):
    user = _require_account(request, db)
    normalized_type, watchlist = _require_owned_monitoring_source(db, user, source_type, source_id)
    marked = (
        mark_watchlist_source_read(db, user_id=user.id, watchlist=watchlist)
        if watchlist is not None
        else mark_source_read(db, user_id=user.id, source_type=normalized_type, source_id=source_id)
    )
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    source_count = _monitoring_source_unread_count(counts, normalized_type, source_id)
    return {
        "source_id": source_id,
        "source_type": normalized_type,
        "marked_read": marked,
        "source_unread_count": source_count,
        "unread_count": counts["total_unread"],
        "counts": counts,
    }


@app.post("/api/monitoring/sources/{source_id}/mark-unread", dependencies=[Depends(rate_limit_notification_mutation)])
def mark_monitoring_source_unread(source_id: str, request: Request, db: Session = Depends(get_db), source_type: str = "watchlist"):
    user = _require_account(request, db)
    normalized_type, watchlist = _require_owned_monitoring_source(db, user, source_type, source_id)
    marked = (
        mark_watchlist_source_unread(db, user_id=user.id, watchlist=watchlist)
        if watchlist is not None
        else mark_source_unread(db, user_id=user.id, source_type=normalized_type, source_id=source_id)
    )
    db.commit()
    counts = _monitoring_counts_payload(request, db, user)
    source_count = _monitoring_source_unread_count(counts, normalized_type, source_id)
    return {
        "source_id": source_id,
        "source_type": normalized_type,
        "marked_unread": marked,
        "source_unread_count": source_count,
        "unread_count": counts["total_unread"],
        "counts": counts,
    }


@app.get("/api/monitoring/sources")
def get_monitoring_sources(request: Request, db: Session = Depends(get_db)):
    """Return stable monitored-source metadata without loading alert-card history."""
    user = _require_account(request, db)
    return {"sources": _monitoring_source_metadata_payload(request, db, user)}


@app.get("/api/monitoring/source-counts")
def get_monitoring_source_counts(request: Request, db: Session = Depends(get_db)):
    """Return fresh unread counts without serializing the full inbox history."""
    user = _require_account(request, db)
    counts = _monitoring_counts_payload(request, db, user)
    return {"unread_total": counts["total_unread"], "counts": counts}


@app.get("/api/entitlements")
def get_entitlements(request: Request, db: Session = Depends(get_db)):
    try:
        user = current_user(db, request, required=False)
        entitlements = entitlements_for_user(db, user) if user else current_entitlements(request, None)
        return entitlement_payload(entitlements, user=user)
    except OperationalError as exc:
        db.rollback()
        if not is_database_locked_error(exc):
            raise
        payload = entitlement_payload(current_entitlements(request, None), user=None)
        payload["status"] = "temporarily_unavailable"
        logger.warning("entitlements temporarily_unavailable database_locked")
        return payload


@app.delete("/api/watchlists/{watchlist_id}", status_code=204)
def delete_watchlist(watchlist_id: int, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    watchlist = _get_owned_watchlist(db, user, watchlist_id)

    db.execute(
        WatchlistItem.__table__.delete().where(
            WatchlistItem.watchlist_id == watchlist_id
        )
    )
    db.execute(
        WatchlistViewState.__table__.delete().where(
            WatchlistViewState.watchlist_id == watchlist_id
        )
    )
    db.execute(
        ConfirmationMonitoringSnapshot.__table__.delete().where(
            ConfirmationMonitoringSnapshot.watchlist_id == watchlist_id
        )
    )
    db.execute(
        ConfirmationMonitoringEvent.__table__.delete().where(
            ConfirmationMonitoringEvent.watchlist_id == watchlist_id
        )
    )
    db.execute(
        MonitoringAlert.__table__.delete().where(
            and_(
                MonitoringAlert.source_type == "watchlist",
                MonitoringAlert.source_id == str(watchlist_id),
            )
        )
    )
    db.delete(watchlist)
    db.commit()

    return None


@app.put("/api/watchlists/{watchlist_id}")
def rename_watchlist(watchlist_id: int, payload: WatchlistPayload, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=422, detail="Watchlist name is required")

    watchlist = _get_owned_watchlist(db, user, watchlist_id)

    existing = db.execute(
        _owned_watchlist_query(user).where(
            and_(func.lower(Watchlist.name) == name.lower(), Watchlist.id != watchlist_id)
        )
    ).scalar_one_or_none()
    if existing:
        raise HTTPException(status_code=409, detail="Watchlist name already exists")

    watchlist.name = name
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Watchlist name already exists")

    return {"id": watchlist.id, "name": watchlist.name, "symbols": _watchlist_symbols(db, watchlist.id)}


def _event_security_fields_for_symbol(db: Session, symbol: str) -> tuple[str | None, str | None]:
    sort_ts = func.coalesce(Event.event_date, Event.ts)
    event = db.execute(
        select(Event)
        .where(Event.symbol.is_not(None))
        .where(func.upper(Event.symbol) == symbol)
        .order_by(sort_ts.desc(), Event.id.desc())
        .limit(1)
    ).scalar_one_or_none()
    if not event:
        return None, None

    payload: dict = {}
    try:
        parsed = json.loads(event.payload_json or "{}")
        if isinstance(parsed, dict):
            payload = parsed
    except Exception:
        payload = {}

    raw_payload = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    name = resolve_ticker_identity(
        symbol,
        issuer_company_names=[
            payload.get("company_name"),
            payload.get("companyName"),
            payload.get("issuer_name"),
            payload.get("issuerName"),
            raw_payload.get("companyName"),
            raw_payload.get("issuerName"),
            raw_payload.get("issuer"),
            payload.get("security_name"),
            payload.get("securityName"),
            raw_payload.get("securityName"),
        ],
        manual_aliases=_TICKER_IDENTITY_MANUAL_ALIASES,
    )
    sector = payload.get("sector") or raw_payload.get("sector")
    return (name, str(sector).strip() if sector else None)


def _resolve_watchlist_security(db: Session, raw_symbol: str) -> Security:
    symbol = normalize_symbol(raw_symbol)
    if not symbol:
        raise HTTPException(422, "Ticker symbol is required")

    sec = db.execute(
        select(Security).where(func.upper(Security.symbol) == symbol)
    ).scalar_one_or_none()
    if sec:
        return sec

    event_name, event_sector = _event_security_fields_for_symbol(db, symbol)
    if event_name or db.execute(
        select(Event.id)
        .where(Event.symbol.is_not(None))
        .where(func.upper(Event.symbol) == symbol)
        .limit(1)
    ).scalar_one_or_none():
        sec = Security(
            symbol=symbol,
            name=event_name or symbol,
            asset_class="stock",
            sector=event_sector,
        )
        db.add(sec)
        db.flush()
        return sec

    meta = get_ticker_meta(db, [symbol], allow_refresh=True).get(symbol)
    company_name = safe_company_identity_candidate((meta or {}).get("company_name"), symbol)
    if company_name:
        sec = Security(
            symbol=symbol,
            name=company_name,
            asset_class="stock",
            sector=None,
        )
        db.add(sec)
        db.flush()
        return sec

    raise HTTPException(404, "Ticker not found")


@app.post("/api/watchlists/{watchlist_id}/add")
def add_to_watchlist(
    watchlist_id: int,
    request: Request,
    symbol: str | None = None,
    target_type: str | None = None,
    target_value: str | None = None,
    target_label: str | None = None,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)

    clean_target_type = _clean_watchlist_target_type(target_type)
    clean_target_value = _normalize_watchlist_target_value(clean_target_type, target_value or symbol)
    clean_target_label = (target_label or "").strip() or clean_target_value
    sec = _resolve_watchlist_security(db, clean_target_value) if clean_target_type == "ticker" else None

    existing = db.execute(
        select(WatchlistItem)
        .where(
            and_(
                WatchlistItem.watchlist_id == watchlist_id,
                WatchlistItem.target_type == clean_target_type,
                WatchlistItem.target_value == clean_target_value,
            )
        )
    ).scalar_one_or_none()
    if existing:
        return {"status": "exists", "symbol": sec.symbol if sec else None, "target": _watchlist_target_response(existing)}

    entitlements = current_entitlements(request, db)
    limit_feature = _watchlist_target_limit_feature(clean_target_type)
    require_feature(
        entitlements,
        limit_feature,  # type: ignore[arg-type]
        message=_watchlist_target_limit_message(clean_target_type),
    )
    if clean_target_type == "ticker":
        count_filter = WatchlistItem.target_type == "ticker"
    elif clean_target_type == "institution":
        count_filter = WatchlistItem.target_type == "institution"
    else:
        count_filter = WatchlistItem.target_type.in_(["member", "insider", "department"])
    current_count = int(
        db.execute(
            select(func.count())
            .select_from(WatchlistItem)
            .where(WatchlistItem.watchlist_id == watchlist_id)
            .where(count_filter)
        ).scalar_one()
        or 0
    )
    enforce_limit(
        entitlements,
        limit_feature,  # type: ignore[arg-type]
        current_count=current_count,
        message=_watchlist_target_limit_message(clean_target_type),
    )

    item = WatchlistItem(
        watchlist_id=watchlist_id,
        security_id=sec.id if sec else None,
        target_type=clean_target_type,
        target_value=clean_target_value,
        target_label=clean_target_label,
    )
    db.add(item)
    db.commit()
    db.refresh(item)
    return {"status": "added", "symbol": sec.symbol if sec else None, "target": _watchlist_target_response(item)}


@app.delete("/api/watchlists/{watchlist_id}/remove")
def remove_from_watchlist(
    watchlist_id: int,
    request: Request,
    symbol: str | None = None,
    target_type: str | None = None,
    target_value: str | None = None,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)
    clean_target_type = _clean_watchlist_target_type(target_type)
    clean_target_value = _normalize_watchlist_target_value(clean_target_type, target_value or symbol)
    sec = None
    if clean_target_type == "ticker":
        sec = db.execute(
            select(Security).where(Security.symbol == clean_target_value.upper())
        ).scalar_one_or_none()

    if clean_target_type == "ticker" and not sec:
        raise HTTPException(404, "Ticker not found")

    db.execute(
        WatchlistItem.__table__.delete().where(
            and_(
                WatchlistItem.watchlist_id == watchlist_id,
                WatchlistItem.target_type == clean_target_type,
                WatchlistItem.target_value == clean_target_value,
            )
        )
    )

    def delete_alerts_that_no_longer_match(alert_query):
        alerts = db.execute(alert_query).scalars().all()
        for alert in alerts:
            event = db.get(Event, alert.event_id)
            if event is None or not event_matches_watchlist(db, watchlist_id, event):
                db.delete(alert)

    if sec is not None:
        db.execute(
            ConfirmationMonitoringSnapshot.__table__.delete().where(
                and_(
                    ConfirmationMonitoringSnapshot.watchlist_id == watchlist_id,
                    func.upper(ConfirmationMonitoringSnapshot.ticker) == sec.symbol.upper(),
                )
            )
        )
        db.execute(
            ConfirmationMonitoringEvent.__table__.delete().where(
                and_(
                    ConfirmationMonitoringEvent.watchlist_id == watchlist_id,
                    func.upper(ConfirmationMonitoringEvent.ticker) == sec.symbol.upper(),
                )
            )
        )
        delete_alerts_that_no_longer_match(
            select(MonitoringAlert).where(
                and_(
                    MonitoringAlert.source_type == "watchlist",
                    MonitoringAlert.source_id == str(watchlist_id),
                    func.upper(MonitoringAlert.symbol) == sec.symbol.upper(),
                )
            )
        )
    else:
        event_ids = watchlist_matching_event_ids_for_target(db, clean_target_type, clean_target_value)
        if event_ids:
            delete_alerts_that_no_longer_match(
                select(MonitoringAlert).where(
                    and_(
                        MonitoringAlert.source_type == "watchlist",
                        MonitoringAlert.source_id == str(watchlist_id),
                        MonitoringAlert.event_id.in_(event_ids),
                    )
                )
            )
    db.commit()

    return {"status": "removed", "symbol": sec.symbol if sec else None, "target": {"type": clean_target_type, "value": clean_target_value}}


@app.post("/api/watchlists/{watchlist_id}/seen")
def mark_watchlist_seen(watchlist_id: int, request: Request, db: Session = Depends(get_db)):
    user = _require_account(request, db)
    watchlist = _get_owned_watchlist(db, user, watchlist_id)

    now = datetime.now(timezone.utc)
    mark_watchlist_source_read(db, user_id=user.id, watchlist=watchlist, now=now)
    db.commit()
    return {"watchlist_id": watchlist_id, "last_seen_at": now, "unseen_count": 0}


@app.get("/api/watchlists/{watchlist_id}")
def get_watchlist(
    watchlist_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    watchlist = _get_owned_watchlist(db, user, watchlist_id)

    q = (
        select(Security.symbol, Security.name)
        .join(WatchlistItem, WatchlistItem.security_id == Security.id)
        .where(WatchlistItem.watchlist_id == watchlist_id)
        .where(WatchlistItem.target_type == "ticker")
        .order_by(Security.symbol.asc())
    )

    rows = db.execute(q).all()
    target_groups = _watchlist_non_ticker_targets(db, watchlist_id)
    last_seen_at = db.get(WatchlistViewState, watchlist_id)
    unread_count, alert_since = db.execute(
        select(func.count(), func.min(MonitoringAlert.event_created_at)).where(
            MonitoringAlert.user_id == user.id,
            MonitoringAlert.source_type == "watchlist",
            MonitoringAlert.source_id == str(watchlist_id),
            MonitoringAlert.read_at.is_(None),
            MonitoringAlert.dismissed_at.is_(None),
        )
    ).one()
    unseen_count = int(unread_count or 0)

    return {
        "watchlist_id": watchlist_id,
        "name": watchlist.name,
        "tickers": [
            {"symbol": s, "name": safe_company_identity_candidate(n, s) or n or s} for s, n in rows
        ],
        "targets": [target for items in target_groups.values() for target in items],
        **target_groups,
        "last_seen_at": last_seen_at.last_seen_at if last_seen_at else None,
        "unseen_since": alert_since if unseen_count else None,
        "unseen_count": unseen_count,
        "unread_count": unseen_count,
        "new_count": unseen_count,
    }


def _parse_optional_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        cleaned = value.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        parsed = datetime.fromisoformat(cleaned)
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid datetime.") from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@app.get("/api/watchlists/{watchlist_id}/confirmation-events")
def list_watchlist_confirmation_events(
    watchlist_id: int,
    request: Request,
    db: Session = Depends(get_db),
    since: str | None = None,
    limit: int = Query(10, ge=1, le=50),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)
    entitlements = current_entitlements(request, db)
    require_monitored_watchlist_source(
        db,
        user_id=user.id,
        watchlist_id=watchlist_id,
        entitlements=entitlements,
    )
    since_dt = _parse_optional_datetime(since)

    q = (
        select(ConfirmationMonitoringEvent)
        .where(ConfirmationMonitoringEvent.user_id == user.id)
        .where(ConfirmationMonitoringEvent.watchlist_id == watchlist_id)
    )
    if since_dt is not None:
        q = q.where(ConfirmationMonitoringEvent.created_at >= since_dt)
    rows = (
        db.execute(
            q.order_by(
                ConfirmationMonitoringEvent.created_at.desc(),
                ConfirmationMonitoringEvent.id.desc(),
            ).limit(limit)
        )
        .scalars()
        .all()
    )
    return {"items": [confirmation_monitoring_event_to_dict(row) for row in rows]}


@app.delete("/api/watchlists/{watchlist_id}/confirmation-events")
def clear_watchlist_confirmation_events(
    watchlist_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)
    entitlements = current_entitlements(request, db)
    require_monitored_watchlist_source(
        db,
        user_id=user.id,
        watchlist_id=watchlist_id,
        entitlements=entitlements,
    )
    result = db.execute(
        ConfirmationMonitoringEvent.__table__.delete().where(
            ConfirmationMonitoringEvent.user_id == user.id,
            ConfirmationMonitoringEvent.watchlist_id == watchlist_id,
        )
    )
    db.commit()
    return {"cleared": int(result.rowcount or 0)}


@app.delete("/api/watchlists/{watchlist_id}/confirmation-events/{event_id}")
def clear_watchlist_confirmation_event(
    watchlist_id: int,
    event_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)
    entitlements = current_entitlements(request, db)
    require_monitored_watchlist_source(
        db,
        user_id=user.id,
        watchlist_id=watchlist_id,
        entitlements=entitlements,
    )
    result = db.execute(
        ConfirmationMonitoringEvent.__table__.delete().where(
            ConfirmationMonitoringEvent.user_id == user.id,
            ConfirmationMonitoringEvent.watchlist_id == watchlist_id,
            ConfirmationMonitoringEvent.id == event_id,
        )
    )
    db.commit()
    return {"cleared": int(result.rowcount or 0)}


@app.post("/api/watchlists/{watchlist_id}/confirmation-monitoring/refresh")
def refresh_watchlist_confirmation_monitoring_endpoint(
    watchlist_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)
    entitlements = current_entitlements(request, db)
    require_monitored_watchlist_source(
        db,
        user_id=user.id,
        watchlist_id=watchlist_id,
        entitlements=entitlements,
    )
    symbols = _watchlist_symbols(db, watchlist_id)
    result = refresh_watchlist_confirmation_monitoring(
        db,
        user_id=user.id,
        watchlist_id=watchlist_id,
        tickers=symbols,
        lookback_days=30,
    )
    db.commit()
    return result


@app.get("/api/watchlists/{watchlist_id}/feed")
def watchlist_feed(
    watchlist_id: int,
    request: Request,
    db: Session = Depends(get_db),
    limit: int = Query(50, ge=1, le=200),
    cursor: str | None = None,

    # allow same filters as /api/feed
    whale: int | None = Query(default=None),
    recent_days: int | None = None,
):
    """
    Feed filtered to tickers inside a watchlist.

    IMPORTANT: WatchlistItem stores security_id (not symbol), so we join:
      WatchlistItem -> Security -> Transaction
    """

    user = _require_account(request, db)
    _get_owned_watchlist(db, user, watchlist_id)

    # 1) Get security_ids in this watchlist
    watch_security_ids = db.execute(
        select(WatchlistItem.security_id).where(WatchlistItem.watchlist_id == watchlist_id)
    ).scalars().all()

    if not watch_security_ids:
        return {"items": [], "next_cursor": None}

    # 2) Build same base query shape as /api/feed
    q = (
        select(Transaction, Member, Security)
        .join(Member, Transaction.member_id == Member.id)
        .outerjoin(Security, Transaction.security_id == Security.id)
        .where(Transaction.security_id.in_(watch_security_ids))
    )

    # 3) Apply whale + recent_days shortcuts (same logic style as /api/feed)
    if whale == 1:
        # "big trades" shortcut; tune the threshold as you like
        q = q.where(
            or_(
                Transaction.amount_range_max >= 100000,
                and_(
                    Transaction.amount_range_max.is_(None),
                    Transaction.amount_range_min >= 100000,
                ),
            )
        )

    if recent_days is not None:
        # filter by report_date (safe, since your ordering uses report_date)
        cutoff = date.today() - timedelta(days=int(recent_days))
        q = q.where(Transaction.report_date.is_not(None)).where(Transaction.report_date >= cutoff)

    # 4) Cursor pagination (report_date DESC, id DESC)
    if cursor:
        try:
            cursor_date_str, cursor_id_str = cursor.split("|", 1)
            cursor_id = int(cursor_id_str)
            cursor_date = date.fromisoformat(cursor_date_str)
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid cursor format. Expected YYYY-MM-DD|id")

        q = q.where(
            or_(
                Transaction.report_date < cursor_date,
                and_(
                    Transaction.report_date == cursor_date,
                    Transaction.id < cursor_id,
                ),
            )
        )

    q = q.order_by(Transaction.report_date.desc(), Transaction.id.desc()).limit(limit + 1)
    rows = db.execute(q).all()

    items = []
    for tx, m, s in rows[:limit]:
        if s is not None:
            security_payload = {
                "symbol": s.symbol,
                "name": s.name,
                "asset_class": s.asset_class,
                "sector": s.sector,
            }
        else:
            security_payload = {
                "symbol": None,
                "name": "Unknown",
                "asset_class": "Unknown",
                "sector": None,
            }

        items.append(
            {
                "id": tx.id,
                "member": {
                    "bioguide_id": m.bioguide_id,
                    "name": f"{m.first_name or ''} {m.last_name or ''}".strip(),
                    "chamber": m.chamber,
                    "party": m.party,
                    "state": m.state,
                },
                "security": security_payload,
                "transaction_type": tx.transaction_type,
                "owner_type": tx.owner_type,
                "trade_date": tx.trade_date.isoformat() if tx.trade_date else None,
                "report_date": tx.report_date.isoformat() if tx.report_date else None,
                "amount_range_min": tx.amount_range_min,
                "amount_range_max": tx.amount_range_max,
                "is_whale": bool(
                    tx.amount_range_max is not None and tx.amount_range_max >= 100000
                ) or bool(
                    tx.amount_range_max is None and tx.amount_range_min is not None and tx.amount_range_min >= 100000
                ),
            }
        )

    next_cursor = None
    if len(rows) > limit:
        tx_last = rows[limit - 1][0]
        if tx_last.report_date:
            next_cursor = f"{tx_last.report_date.isoformat()}|{tx_last.id}"

    return {"items": items, "next_cursor": next_cursor}


app.include_router(events_router, prefix="/api")
app.include_router(signals_router, prefix="/api")
app.include_router(analyst_consensus_router, prefix="/api")
app.include_router(institutional_router, prefix="/api")
app.include_router(options_calculator_router, prefix="/api")
app.include_router(institutional_ingest_admin_router, prefix="/api")
app.include_router(market_pressure_router, prefix="/api")
app.include_router(screener_router, prefix="/api")
app.include_router(top_stocks_router, prefix="/api")
app.include_router(leaderboard_snapshots_router, prefix="/api")
app.include_router(backtests_router, prefix="/api")
app.include_router(contact_router, prefix="/api")
app.include_router(custom_alert_rules_router, prefix="/api")
app.include_router(debug_router, prefix="/api")
app.include_router(event_calendar_router, prefix="/api")
app.include_router(notifications_router, prefix="/api")
app.include_router(saved_screens_router, prefix="/api")
app.include_router(strategies_router, prefix="/api")
app.include_router(ai_marketing_router, prefix="/api")
app.include_router(growth_video_router, prefix="/api")
from app.routers.growth_video import public_router as growth_video_public_router
app.include_router(growth_video_public_router, prefix="/api")
app.include_router(reddit_ads_assistant_router, prefix="/api")
app.include_router(research_briefs_router, prefix="/api")
app.include_router(research_claim_matching_router, prefix="/api")
app.include_router(research_evidence_router, prefix="/api")
app.include_router(research_memory_router, prefix="/api")
app.include_router(operational_intelligence_router, prefix="/api")
app.include_router(accounts_router, prefix="/api")

# Billing infrastructure only; no Walnut 2.0 UI or main-entry changes.
if os.getenv("WALNUT_CREDITS_LIVE_ENABLED") == "1" or os.getenv("WALNUT_CREDITS_SANDBOX_ENABLED") == "1":
    from app.routers.research_credits import router as research_credits_router
    app.include_router(research_credits_router, prefix="/api")
