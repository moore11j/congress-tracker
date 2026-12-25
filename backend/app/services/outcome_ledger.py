from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, time, timezone, timedelta
from typing import Any, Callable, TypeVar

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import (
    AppSetting,
    ConfirmationMethodologyVersion,
    ConfirmationScoreSnapshot,
    LeaderboardSnapshot,
    OutcomeEntry,
    OutcomeHorizonObservation,
    PriceCache,
    Security,
    TickerContextBundleCache,
    TickerMeta,
)
from app.services.confirmation_score import (
    CONFIRMATION_CLASSIFICATION_VERSION,
    CONFIRMATION_SCORING_VERSION,
    SHORT_HORIZON_SOURCES,
    SOURCE_ORDER,
    THIRTY_DAY_DURABLE_SOURCES,
    confirmation_active_source_count,
)
from app.services.confirmation_evidence import SOURCE_MAX_POINTS, INSIDER_MAX_POINTS
from app.services.cross_source_divergence import (
    CROSS_SOURCE_DIVERGENCE_METHODOLOGY_VERSION,
    build_cross_source_divergence,
)
from app.services.massive_session_dates import daily_bar_available_at
from app.services.price_lookup import _valid_price_cache_date_clause, is_market_trading_day
from app.services.outcome_integrity import (
    MARKET_TZ,
    entry_basis_conflicts,
    regular_session_price,
    canonical_outcome_payload,
    market_close_at,
    materialize_outcome_entry,
    materialize_outcome_horizons,
    persist_evidence_provenance,
)

logger = logging.getLogger(__name__)

OUTCOMES_LEDGER_SETTING_KEY = "outcomes_ledger_enabled"
OUTCOMES_LEDGER_DUPLICATES_KEY = "outcome_ledger_duplicate_attempts_ignored"
OUTCOMES_LEDGER_ERRORS_KEY = "outcome_ledger_persistence_errors"
OUTCOMES_LEDGER_MISSING_PRICE_KEY = "outcome_ledger_missing_reference_prices"
OUTCOMES_LEDGER_STALE_REFERENCE_PRICE_KEY = "outcome_ledger_stale_reference_prices"
OUTCOMES_LEDGER_MISSING_SECURITY_KEY = "outcome_ledger_missing_security_ids"
OUTCOMES_LEDGER_MISSING_SOURCE_PAYLOAD_KEY = "outcome_ledger_missing_source_contribution_payloads"
CURRENT_CONFIRMATION_METHODOLOGY_VERSION = "confirmation-v8-agreement-coverage"
# Keep recorded histories distinct across provider coverage changes.
from app.services.fundamentals_cache import selected_fundamentals_provider
if selected_fundamentals_provider() == "sec_edgar":
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_sec_fundamentals_v1"
elif selected_fundamentals_provider() == "free_direct":
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_free_fundamentals_v1"
if selected_fundamentals_provider() in {"sec_edgar", "free_direct"}:
    from app.services.sec_net_debt_policy import VERSION as _NET_DEBT_POLICY_VERSION
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_" + _NET_DEBT_POLICY_VERSION
from app.services.replacement_analysts import selected as replacement_analysts_selected
from app.services.provider_usage import fmp_provider_disabled
if replacement_analysts_selected():
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_analyst_display_only_v1"
if fmp_provider_disabled():
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_fmp_retired_v1"

if os.getenv("WALNUT_MATCHED_13F") == "1":
    CURRENT_CONFIRMATION_METHODOLOGY_VERSION += "_matched13f_v1"

OUTCOME_HORIZONS = (7, 30, 90, 180, 365)
PriceRowsBySymbol = dict[str, list[PriceCache]]
OutcomeEntriesBySnapshot = dict[int, OutcomeEntry]
OutcomeObservationsByEntry = dict[int, list[OutcomeHorizonObservation]]
OUTCOME_SCORE_BANDS = ("0-39", "40-59", "60-64", "65-69", "70-74", "75-79", "80+")
DIRECTIONAL_OUTCOME_SIDES = ("bullish", "bearish")
DateSpreadItem = TypeVar("DateSpreadItem")
OUTCOME_QUALIFICATION_MIN_SCORE = 40
OUTCOME_QUALIFICATION_MIN_SOURCES = 1
OUTCOME_LEDGER_CACHE_SYMBOL = "__OUTCOME_LEDGER__"
OUTCOME_LEDGER_CACHE_PREFIX = "outcome-ledger:v15-price-direction"
V2_FEATURES_KEY = "__v2_features"
SECTOR_PROXY_BY_NAME = {
    "communication services": "XLC",
    "communications": "XLC",
    "consumer cyclical": "XLY",
    "consumer discretionary": "XLY",
    "consumer defensive": "XLP",
    "consumer staples": "XLP",
    "energy": "XLE",
    "financial services": "XLF",
    "financial": "XLF",
    "financials": "XLF",
    "healthcare": "XLV",
    "health care": "XLV",
    "industrials": "XLI",
    "industrial": "XLI",
    "basic materials": "XLB",
    "materials": "XLB",
    "real estate": "XLRE",
    "technology": "XLK",
    "utilities": "XLU",
}


@dataclass(frozen=True)
class DirectionalOutcomeEvent:
    snapshot: ConfirmationScoreSnapshot
    closed_at: date | None = None


def outcome_ledger_enabled(db: Session | None = None) -> bool:
    raw_env = os.getenv("OUTCOMES_LEDGER_ENABLED")
    if raw_env is not None:
        return raw_env.strip().lower() in {"1", "true", "yes", "on", "enabled"}
    if db is not None:
        try:
            row = db.get(AppSetting, OUTCOMES_LEDGER_SETTING_KEY)
            if row and row.value is not None:
                return row.value.strip().lower() in {"1", "true", "yes", "on", "enabled"}
        except Exception:
            db.rollback()
            logger.info("outcome_ledger_flag_lookup_failed", exc_info=True)
    return True


def outcome_ledger_cache_ttl_seconds() -> int:
    try:
        return max(60, min(86400, int(os.getenv("OUTCOME_LEDGER_PERSISTENT_CACHE_TTL_SECONDS", "43200") or 43200)))
    except ValueError:
        return 43200


def outcome_ledger_cache_expiry_seconds() -> int:
    try:
        return max(300, min(604800, int(os.getenv("OUTCOME_LEDGER_PERSISTENT_CACHE_EXPIRY_SECONDS", "345600") or 345600)))
    except ValueError:
        return 345600


def public_outcome_ledger_cache_key(kind: str, params: dict[str, Any] | None = None) -> str:
    serialized = json.dumps(params or {}, sort_keys=True, separators=(",", ":"), default=str)
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:24]
    return f"{OUTCOME_LEDGER_CACHE_PREFIX}:{kind}:{digest}"


def cached_public_outcome_ledger_payload(db: Session, cache_key: str) -> dict[str, Any] | None:
    now = datetime.now(timezone.utc)
    try:
        row = db.get(TickerContextBundleCache, cache_key)
    except Exception:
        db.rollback()
        logger.info("outcome_ledger_persistent_cache_read_failed key=%s", cache_key, exc_info=True)
        return None
    if row is None:
        return None
    expires_at = row.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    if expires_at <= now:
        return None
    try:
        payload = json.loads(row.payload_json or "{}")
    except Exception:
        logger.info("outcome_ledger_persistent_cache_decode_failed key=%s", cache_key, exc_info=True)
        return None
    return payload if isinstance(payload, dict) else None


def store_public_outcome_ledger_payload(db: Session, cache_key: str, payload: dict[str, Any]) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    payload = {**payload, "generated_at": now.isoformat()}
    stale_after = now + timedelta(seconds=outcome_ledger_cache_ttl_seconds())
    expires_at = now + timedelta(seconds=outcome_ledger_cache_expiry_seconds())
    payload_json = json.dumps(payload, default=str, separators=(",", ":"))
    try:
        row = db.get(TickerContextBundleCache, cache_key)
        if row is None:
            db.add(
                TickerContextBundleCache(
                    cache_key=cache_key,
                    symbol=OUTCOME_LEDGER_CACHE_SYMBOL,
                    user_segment="public",
                    payload_json=payload_json,
                    generated_at=now,
                    stale_after=stale_after,
                    expires_at=expires_at,
                )
            )
        else:
            row.symbol = OUTCOME_LEDGER_CACHE_SYMBOL
            row.user_segment = "public"
            row.payload_json = payload_json
            row.generated_at = now
            row.stale_after = stale_after
            row.expires_at = expires_at
        db.commit()
    except Exception:
        db.rollback()
        logger.info("outcome_ledger_persistent_cache_write_failed key=%s", cache_key, exc_info=True)
    return payload


def current_code_commit_sha() -> str:
    return (
        os.getenv("SOURCE_COMMIT_SHA")
        or os.getenv("GIT_COMMIT_SHA")
        or os.getenv("VERCEL_GIT_COMMIT_SHA")
        or os.getenv("FLY_COMMIT_SHA")
        or "unknown"
    )


def current_methodology_configuration() -> dict[str, Any]:
    return {
        "classification_version": CONFIRMATION_CLASSIFICATION_VERSION,
        "scoring_version": CONFIRMATION_SCORING_VERSION,
        "source_max_points": dict(SOURCE_MAX_POINTS),
        "insider_max_points": dict(INSIDER_MAX_POINTS),
        "application_policy": "New calculations only; never reweight or relabel recorded historical scores or outcomes.",
        "score_formula": "round((80 * agreement + 20 * evidence_quality) * sqrt(weighted_coverage)); a single aligned source is capped at 39; only full coverage at full quality with no opposition can display 100",
        "agreement_formula": "max(0, (aligned_weight - opposing_weight) / (aligned_weight + opposing_weight)); zero without directional evidence",
        "evidence_quality_formula": "aligned_weight / aligned_source_capacity; zero without aligned evidence",
        "weighted_coverage_formula": "aligned_source_capacity / 100",
        "contribution_units": "Signed evidence weights from the 100-point source allocation, not additive contributions to the nonlinear final score.",
        "lookback_days": 30,
        "source_order": list(SOURCE_ORDER),
        "score_bands": {
            "inactive": [0, 19],
            "weak": [20, 39],
            "moderate": [40, 59],
            "strong": [60, 79],
            "exceptional": [80, 100],
        },
        "notes": "Confirmation v8 combines 80% agreement and 20% evidence quality, multiplied by the square root of weighted aligned coverage. Fundamentals retains 30 points; all other source allocations retain the approved equal reductions. Strength, quality and freshness determine evidence weights. Routine insider selling remains capped at 1 opposing point. Mixed, quiet, missing, stale and immaterial sources supply no aligned coverage. Existing historical snapshots and outcomes retain their original methodology; this score is not a return probability.",
        "outcome_target": {
            "primary_horizon": "30D",
            "primary_metric": "directional accuracy and excess return versus SPY",
            "secondary_horizon": "7D",
            "long_horizons": ["90D", "180D", "365D"],
            "long_horizon_policy": "report only after larger 30D-calibrated samples mature",
        },
    }


def register_confirmation_methodology_version(
    db: Session,
    *,
    version: str = CURRENT_CONFIRMATION_METHODOLOGY_VERSION,
    description: str = "Current Walnut confirmation score methodology.",
    configuration: dict[str, Any] | None = None,
    code_commit_sha: str | None = None,
    make_current: bool = True,
) -> ConfirmationMethodologyVersion:
    existing = db.execute(
        select(ConfirmationMethodologyVersion).where(ConfirmationMethodologyVersion.version == version)
    ).scalar_one_or_none()
    if existing is not None:
        if make_current and not existing.is_current:
            db.query(ConfirmationMethodologyVersion).filter(ConfirmationMethodologyVersion.id != existing.id).update(
                {ConfirmationMethodologyVersion.is_current: False},
                synchronize_session=False,
            )
            existing.is_current = True
            existing.retired_at = None
            db.flush()
        return existing

    if make_current:
        db.query(ConfirmationMethodologyVersion).update(
            {ConfirmationMethodologyVersion.is_current: False, ConfirmationMethodologyVersion.retired_at: datetime.now(timezone.utc)},
            synchronize_session=False,
        )
    methodology = ConfirmationMethodologyVersion(
        version=version,
        description=description,
        configuration_json=json.dumps(configuration or current_methodology_configuration(), sort_keys=True, separators=(",", ":")),
        code_commit_sha=code_commit_sha or current_code_commit_sha(),
        deployed_at=datetime.now(timezone.utc),
        is_current=make_current,
    )
    db.add(methodology)
    db.flush()
    return methodology


def current_confirmation_methodology(db: Session) -> ConfirmationMethodologyVersion:
    methodology = db.execute(
        select(ConfirmationMethodologyVersion).where(ConfirmationMethodologyVersion.is_current.is_(True))
    ).scalar_one_or_none()
    if methodology is not None and methodology.version == CURRENT_CONFIRMATION_METHODOLOGY_VERSION:
        return methodology
    methodology = register_confirmation_methodology_version(db)
    db.commit()
    return methodology


def _increment_counter(db: Session, key: str, amount: int = 1) -> None:
    row = db.get(AppSetting, key)
    if row is None:
        row = AppSetting(key=key, value=str(amount))
        db.add(row)
        return
    try:
        current = int(row.value or "0")
    except ValueError:
        current = 0
    row.value = str(current + amount)


def _counter_value(db: Session, key: str) -> int:
    row = db.get(AppSetting, key)
    try:
        return int(row.value or "0") if row else 0
    except ValueError:
        return 0


def _normalized_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _normalized_json(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_normalized_json(item) for item in value]
    if isinstance(value, float):
        return round(value, 8)
    if isinstance(value, (str, int, bool)) or value is None:
        return value
    return str(value)


def source_contributions_from_bundle(bundle: dict[str, Any]) -> dict[str, Any]:
    sources = bundle.get("sources") if isinstance(bundle.get("sources"), dict) else {}
    contributions: dict[str, Any] = {}
    for key in SOURCE_ORDER:
        source = sources.get(key)
        if not isinstance(source, dict):
            continue
        contributions[key] = {
            "present": source.get("present") is True,
            "direction": source.get("direction"),
            "strength": source.get("strength"),
            "quality": source.get("quality"),
            "score_contribution": source.get("score_contribution"),
            "confirmation_contribution": source.get("confirmation_contribution"),
            "confirmation_evidence_weight": source.get("confirmation_evidence_weight"),
            "label": source.get("label"),
            "detail": source.get("detail"),
            "summary": source.get("summary"),
        }
    return contributions


def source_freshness_from_bundle(bundle: dict[str, Any]) -> dict[str, Any]:
    sources = bundle.get("sources") if isinstance(bundle.get("sources"), dict) else {}
    freshness: dict[str, Any] = {}
    for key in SOURCE_ORDER:
        source = sources.get(key)
        if isinstance(source, dict):
            freshness[key] = {"freshness_days": source.get("freshness_days")}
    return freshness


def _safe_float(value: Any) -> float | None:
    try:
        if value is None:
            return None
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed == parsed else None


def _safe_int(value: Any) -> int | None:
    numeric = _safe_float(value)
    if numeric is None:
        return None
    return int(round(numeric))


def _normalized_direction(value: Any) -> str:
    text = str(value or "").strip().lower()
    if "bull" in text:
        return "bullish"
    if "bear" in text:
        return "bearish"
    if text in {"mixed", "conflicted", "conflict"}:
        return "mixed"
    return "neutral"


def _source_direction_counts(source_contributions: dict[str, Any]) -> dict[str, int]:
    counts = {"bullish": 0, "bearish": 0, "mixed": 0, "neutral": 0}
    for key in SOURCE_ORDER:
        source = source_contributions.get(key)
        if not isinstance(source, dict) or source.get("present") is not True:
            continue
        counts[_normalized_direction(source.get("direction"))] += 1
    return counts


def _agreement_state(source_contributions: dict[str, Any]) -> str:
    counts = _source_direction_counts(source_contributions)
    directional_sides = sum(1 for side in ("bullish", "bearish") if counts[side] > 0)
    if counts["mixed"] > 0 or directional_sides > 1:
        return "conflicted"
    if directional_sides == 1:
        return "aligned"
    if counts["neutral"] > 0:
        return "neutral_only"
    return "no_active_sources"


def _source_metric_summary(source_contributions: dict[str, Any], source_freshness: dict[str, Any]) -> dict[str, Any]:
    active_sources: list[str] = []
    strengths: list[float] = []
    qualities: list[float] = []
    freshness_days: list[int] = []
    stale_sources: list[str] = []
    durable_sources = 0
    short_horizon_sources = 0
    for key in SOURCE_ORDER:
        source = source_contributions.get(key)
        if not isinstance(source, dict) or source.get("present") is not True:
            continue
        active_sources.append(key)
        if key in THIRTY_DAY_DURABLE_SOURCES:
            durable_sources += 1
        if key in SHORT_HORIZON_SOURCES:
            short_horizon_sources += 1
        if (strength := _safe_float(source.get("strength"))) is not None:
            strengths.append(strength)
        if (quality := _safe_float(source.get("quality"))) is not None:
            qualities.append(quality)
        freshness_payload = source_freshness.get(key)
        freshness_value = None
        if isinstance(freshness_payload, dict):
            freshness_value = _safe_int(freshness_payload.get("freshness_days"))
        if freshness_value is None:
            freshness_value = _safe_int(source.get("freshness_days"))
        if freshness_value is not None:
            freshness_days.append(freshness_value)
            if freshness_value > 90:
                stale_sources.append(key)

    counts = _source_direction_counts(source_contributions)
    return {
        "active_sources": active_sources,
        "direction_counts": counts,
        "agreement_state": _agreement_state(source_contributions),
        "directional_source_count": counts["bullish"] + counts["bearish"],
        "durable_source_count": durable_sources,
        "short_horizon_source_count": short_horizon_sources,
        "average_strength": round(sum(strengths) / len(strengths), 2) if strengths else None,
        "average_quality": round(sum(qualities) / len(qualities), 2) if qualities else None,
        "freshest_source_days": min(freshness_days) if freshness_days else None,
        "oldest_source_days": max(freshness_days) if freshness_days else None,
        "stale_source_count": len(stale_sources),
        "stale_sources": stale_sources,
    }


def _previous_outcome_snapshot(
    db: Session,
    *,
    security_id: int,
    methodology_version_id: int,
    calculation_type: str,
    before: datetime,
) -> ConfirmationScoreSnapshot | None:
    return db.execute(
        select(ConfirmationScoreSnapshot)
        .where(
            ConfirmationScoreSnapshot.security_id == security_id,
            ConfirmationScoreSnapshot.methodology_version_id == methodology_version_id,
            ConfirmationScoreSnapshot.calculation_type == calculation_type,
            ConfirmationScoreSnapshot.calculated_at < before,
        )
        .order_by(ConfirmationScoreSnapshot.calculated_at.desc(), ConfirmationScoreSnapshot.id.desc())
        .limit(1)
    ).scalar_one_or_none()


def _score_delta_from_history(bundle: dict[str, Any], current_score: int, *, market_date: date) -> dict[str, Any] | None:
    history = bundle.get("history") if isinstance(bundle.get("history"), list) else []
    parsed: list[tuple[date, int]] = []
    for item in history:
        if not isinstance(item, dict):
            continue
        try:
            day = date.fromisoformat(str(item.get("date"))[:10])
        except (TypeError, ValueError):
            continue
        score = _safe_int(item.get("score"))
        if score is None or day >= market_date:
            continue
        parsed.append((day, score))
    if not parsed:
        return None
    previous_day, previous_score = sorted(parsed, key=lambda item: item[0])[-1]
    return {
        "source": "bundle_history",
        "previous_score": previous_score,
        "previous_market_date": previous_day.isoformat(),
        "score_delta": current_score - previous_score,
        "days_since_previous": max((market_date - previous_day).days, 0),
    }


def _score_delta_features(
    db: Session,
    bundle: dict[str, Any],
    *,
    current_score: int,
    current_direction: str,
    current_source_count: int,
    security_id: int,
    methodology_version_id: int,
    calculation_type: str,
    calculated_at: datetime,
    market_date: date,
) -> dict[str, Any]:
    history_delta = _score_delta_from_history(bundle, current_score, market_date=market_date)
    previous = _previous_outcome_snapshot(
        db,
        security_id=security_id,
        methodology_version_id=methodology_version_id,
        calculation_type=calculation_type,
        before=calculated_at,
    )
    if previous is None and history_delta is None:
        return {
            "source": "unavailable",
            "previous_score": None,
            "score_delta": None,
            "days_since_previous": None,
            "previous_direction": None,
            "direction_changed": None,
            "direction_flip_type": None,
            "source_count_delta": None,
        }

    previous_score = previous.score if previous is not None else history_delta["previous_score"] if history_delta else None
    previous_direction = previous.direction if previous is not None else None
    previous_source_count = previous.active_source_count if previous is not None else None
    previous_date = previous.market_date if previous is not None else date.fromisoformat(history_delta["previous_market_date"]) if history_delta else None
    previous_time = previous.calculated_at if previous is not None else None
    score_delta = current_score - previous_score if previous_score is not None else None
    prev_side = _directional_side(previous_direction) if previous_direction is not None else None
    curr_side = _directional_side(current_direction)
    direction_changed = previous_direction is not None and _normalized_direction(previous_direction) != _normalized_direction(current_direction)
    direct_flip = prev_side is not None and curr_side is not None and prev_side != curr_side
    return {
        "source": "outcome_snapshot" if previous is not None else "bundle_history",
        "previous_snapshot_id": previous.id if previous is not None else None,
        "previous_score": previous_score,
        "previous_market_date": previous_date.isoformat() if previous_date else None,
        "previous_calculated_at": previous_time.isoformat() if previous_time else None,
        "score_delta": score_delta,
        "score_delta_abs": abs(score_delta) if score_delta is not None else None,
        "score_delta_bucket": (
            "up_10_plus"
            if score_delta is not None and score_delta >= 10
            else "up_1_9"
            if score_delta is not None and score_delta > 0
            else "flat"
            if score_delta == 0
            else "down_1_9"
            if score_delta is not None and score_delta > -10
            else "down_10_plus"
            if score_delta is not None
            else None
        ),
        "days_since_previous": max((market_date - previous_date).days, 0) if previous_date else None,
        "previous_direction": previous_direction,
        "direction_changed": direction_changed,
        "direction_flip_type": "direct_bull_bear_flip" if direct_flip else "changed_through_watch_state" if direction_changed else "unchanged",
        "source_count_delta": current_source_count - previous_source_count if previous_source_count is not None else None,
    }


def _price_on_or_before(db: Session, symbol: str, target_date: date) -> PriceCache | None:
    normalized_symbol = symbol.strip().upper()
    return db.execute(
        select(PriceCache)
        .where(
            _valid_price_cache_date_clause(),
            PriceCache.symbol == normalized_symbol,
            PriceCache.date <= target_date.isoformat(),
        )
        .order_by(PriceCache.date.desc())
        .limit(1)
    ).scalar_one_or_none()


def _return_between(db: Session, symbol: str, *, end_date: date, days: int) -> float | None:
    end_row = _price_on_or_before(db, symbol, end_date)
    start_row = _price_on_or_before(db, symbol, end_date - timedelta(days=days))
    if end_row is None or start_row is None:
        return None
    return _price_return_pct(start_row.close, end_row.close)


def _sector_proxy(sector: str | None) -> str | None:
    normalized = str(sector or "").strip().lower()
    return SECTOR_PROXY_BY_NAME.get(normalized)


def _regime_bucket(value: float | None, *, threshold: float = 2.0) -> str:
    if value is None:
        return "unknown"
    if value >= threshold:
        return "positive"
    if value <= -threshold:
        return "negative"
    return "flat"


def _regime_context(
    db: Session,
    *,
    symbol: str,
    security: Security,
    market_date: date,
) -> dict[str, Any]:
    sector = security.sector
    if not sector:
        ticker_meta = db.get(TickerMeta, symbol)
        sector = ticker_meta.sector if ticker_meta is not None else None
    sector_proxy = _sector_proxy(sector)
    ticker_7d = _return_between(db, symbol, end_date=market_date, days=7)
    ticker_30d = _return_between(db, symbol, end_date=market_date, days=30)
    spy_7d = _return_between(db, "SPY", end_date=market_date, days=7)
    spy_30d = _return_between(db, "SPY", end_date=market_date, days=30)
    sector_30d = _return_between(db, sector_proxy, end_date=market_date, days=30) if sector_proxy else None
    relative_7d = round(ticker_7d - spy_7d, 2) if ticker_7d is not None and spy_7d is not None else None
    relative_30d = round(ticker_30d - spy_30d, 2) if ticker_30d is not None and spy_30d is not None else None
    sector_relative_30d = round(ticker_30d - sector_30d, 2) if ticker_30d is not None and sector_30d is not None else None
    return {
        "market_date": market_date.isoformat(),
        "sector": sector,
        "sector_proxy": sector_proxy,
        "ticker_return_7d": ticker_7d,
        "ticker_return_30d": ticker_30d,
        "spy_return_7d": spy_7d,
        "spy_return_30d": spy_30d,
        "sector_return_30d": sector_30d,
        "ticker_minus_spy_7d": relative_7d,
        "ticker_minus_spy_30d": relative_30d,
        "ticker_minus_sector_30d": sector_relative_30d,
        "spy_regime_30d": _regime_bucket(spy_30d),
        "sector_regime_30d": _regime_bucket(sector_30d),
        "relative_regime_30d": _regime_bucket(relative_30d),
    }


def v2_feature_payload(
    db: Session,
    *,
    symbol: str,
    security: Security,
    bundle: dict[str, Any],
    source_contributions: dict[str, Any],
    source_freshness: dict[str, Any],
    methodology: ConfirmationMethodologyVersion,
    calculated_at: datetime,
    market_date: date,
    calculation_type: str,
    score: int,
    direction: str,
    active_source_count: int,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "captured_at": calculated_at.isoformat(),
        "source_metrics": _source_metric_summary(source_contributions, source_freshness),
        "score_change": _score_delta_features(
            db,
            bundle,
            current_score=score,
            current_direction=direction,
            current_source_count=active_source_count,
            security_id=security.id,
            methodology_version_id=methodology.id,
            calculation_type=calculation_type,
            calculated_at=calculated_at,
            market_date=market_date,
        ),
        "regime_context": _regime_context(db, symbol=symbol, security=security, market_date=market_date),
    }


def input_hash_for_confirmation_bundle(bundle: dict[str, Any], methodology: ConfirmationMethodologyVersion) -> str:
    payload = {
        "methodology_version": methodology.version,
        "score": bundle.get("score"),
        "band": bundle.get("band"),
        "direction": bundle.get("direction"),
        "status": bundle.get("status"),
        "active_sources": bundle.get("active_sources") if isinstance(bundle.get("active_sources"), list) else [],
        "source_contributions": source_contributions_from_bundle(bundle),
        "source_freshness": source_freshness_from_bundle(bundle),
        "classification_version": bundle.get("classification_version"),
        "scoring_version": bundle.get("scoring_version"),
        "conflict_adjustment": bundle.get("conflict_adjustment"),
        "divergence_methodology_version": CROSS_SOURCE_DIVERGENCE_METHODOLOGY_VERSION,
    }
    encoded = json.dumps(_normalized_json(payload), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _resolve_security(db: Session, symbol: str) -> Security | None:
    security = db.execute(select(Security).where(func.upper(Security.symbol) == symbol)).scalar_one_or_none()
    if security is not None:
        return security
    ticker_meta = db.get(TickerMeta, symbol)
    security = Security(
        symbol=symbol,
        name=(ticker_meta.company_name if ticker_meta else None) or symbol,
        asset_class="equity",
        sector=(ticker_meta.sector if ticker_meta else None),
    )
    db.add(security)
    db.flush()
    return security


def _latest_reference_price(
    db: Session, symbol: str, *, as_of_date: date | None = None, as_of_at: datetime | None = None,
) -> tuple[float | None, datetime | None, str | None, date]:
    normalized_symbol = symbol.strip().upper()
    query = select(PriceCache).where(
        PriceCache.symbol == normalized_symbol, _valid_price_cache_date_clause(as_of=as_of_at)
    )
    if as_of_date is not None:
        query = query.where(PriceCache.date <= as_of_date.isoformat())
    row = db.execute(query.order_by(PriceCache.date.desc()).limit(1)).scalar_one_or_none()
    if row is None:
        return None, None, None, datetime.now(timezone.utc).date()
    try:
        market_date = date.fromisoformat(str(row.date)[:10])
    except ValueError:
        market_date = datetime.now(timezone.utc).date()
    price_at = daily_bar_available_at(market_date, row.price_source) or datetime.combine(market_date, time(21, 0), tzinfo=timezone.utc)
    return row.close, price_at, row.price_source or "price_cache", market_date


def _strength_from_bundle(bundle: dict[str, Any]) -> str:
    strength = bundle.get("classification_strength")
    if isinstance(strength, str) and strength:
        return strength
    band = bundle.get("band")
    if band in {"inactive", "weak", "moderate", "strong", "exceptional"}:
        return str(band)
    score = bundle.get("score")
    try:
        score_int = int(score)
    except (TypeError, ValueError):
        return "inactive"
    if score_int >= 80:
        return "exceptional"
    if score_int >= 60:
        return "strong"
    if score_int >= 40:
        return "moderate"
    if score_int >= 20:
        return "weak"
    return "inactive"


def capture_live_confirmation_score_snapshot(
    db: Session,
    symbol: str,
    bundle: dict[str, Any],
    *,
    calculated_at: datetime | None = None,
    calculation_type: str = "live",
) -> ConfirmationScoreSnapshot | None:
    if calculation_type != "live":
        return None
    normalized_symbol = (symbol or "").strip().upper()
    if not normalized_symbol or not isinstance(bundle, dict):
        return None
    if (replacement_analysts_selected() or fmp_provider_disabled()) and bundle.get("scoring_version") != CONFIRMATION_SCORING_VERSION:
        # Never attach an old cached score to the new provider methodology.
        return None
    if not outcome_ledger_enabled(db):
        return None

    try:
        methodology = current_confirmation_methodology(db)
        security = _resolve_security(db, normalized_symbol)
        if security is None:
            _increment_counter(db, OUTCOMES_LEDGER_MISSING_SECURITY_KEY)
            db.commit()
            return None
        calculated = calculated_at or datetime.now(timezone.utc)
        if calculated.tzinfo is None:
            calculated = calculated.replace(tzinfo=timezone.utc)
        event_market_date = calculated.astimezone(MARKET_TZ).date()
        reference_price, reference_price_at, reference_price_source, legacy_price_date = _latest_reference_price(
            db,
            normalized_symbol,
            as_of_date=event_market_date,
            as_of_at=calculated,
        )
        if reference_price is None:
            _increment_counter(db, OUTCOMES_LEDGER_MISSING_PRICE_KEY)
        max_stale_days = int(os.getenv("OUTCOME_LEDGER_LIVE_REFERENCE_MAX_STALE_DAYS", "5") or 5)
        if reference_price is not None and legacy_price_date < event_market_date - timedelta(days=max(1, max_stale_days)):
            _increment_counter(db, OUTCOMES_LEDGER_STALE_REFERENCE_PRICE_KEY)
            reference_price = None
            reference_price_at = None
            reference_price_source = None
        active_sources = bundle.get("active_sources") if isinstance(bundle.get("active_sources"), list) else []
        source_contributions = source_contributions_from_bundle(bundle)
        source_freshness = source_freshness_from_bundle(bundle)
        if not source_contributions:
            _increment_counter(db, OUTCOMES_LEDGER_MISSING_SOURCE_PAYLOAD_KEY)
        normalized_direction = str(bundle.get("direction") or "neutral")
        normalized_score = int(bundle.get("score") or 0)
        active_source_count = confirmation_active_source_count(bundle)
        v2_features = v2_feature_payload(
            db,
            symbol=normalized_symbol,
            security=security,
            bundle=bundle,
            source_contributions=source_contributions,
            source_freshness=source_freshness,
            methodology=methodology,
            calculated_at=calculated,
            market_date=event_market_date,
            calculation_type=calculation_type,
            score=normalized_score,
            direction=normalized_direction,
            active_source_count=active_source_count,
        )
        source_contributions[V2_FEATURES_KEY] = v2_features
        # Keep the interpretation with the immutable confirmation snapshot.
        # This prevents later historical analysis from reconstructing it from
        # today's source state.
        source_contributions["__cross_source_divergence"] = build_cross_source_divergence(bundle)
        source_contributions["__score_consistency"] = {
            "scoring_version": bundle.get("scoring_version"),
            "conflict_adjustment": bundle.get("conflict_adjustment"),
            "score_calculation": bundle.get("score_calculation"),
        }
        input_hash = input_hash_for_confirmation_bundle(bundle, methodology)

        existing = db.execute(
            select(ConfirmationScoreSnapshot).where(
                ConfirmationScoreSnapshot.security_id == security.id,
                ConfirmationScoreSnapshot.methodology_version_id == methodology.id,
                ConfirmationScoreSnapshot.market_date == event_market_date,
                ConfirmationScoreSnapshot.input_hash == input_hash,
                ConfirmationScoreSnapshot.calculation_type == calculation_type,
            )
        ).scalar_one_or_none()
        if existing is not None:
            _increment_counter(db, OUTCOMES_LEDGER_DUPLICATES_KEY)
            db.commit()
            return existing

        visible_duplicate = db.execute(
            select(ConfirmationScoreSnapshot).where(
                ConfirmationScoreSnapshot.security_id == security.id,
                ConfirmationScoreSnapshot.methodology_version_id == methodology.id,
                ConfirmationScoreSnapshot.market_date == event_market_date,
                ConfirmationScoreSnapshot.calculation_type == calculation_type,
            ).order_by(ConfirmationScoreSnapshot.calculated_at.desc(), ConfirmationScoreSnapshot.id.desc()).limit(1)
        ).scalar_one_or_none()
        if visible_duplicate is not None and visible_duplicate.direction == normalized_direction and visible_duplicate.score == normalized_score:
            _increment_counter(db, OUTCOMES_LEDGER_DUPLICATES_KEY)
            db.commit()
            return visible_duplicate

        snapshot = ConfirmationScoreSnapshot(
            security_id=security.id,
            ticker_at_time=normalized_symbol,
            calculated_at=calculated,
            market_date=event_market_date,
            score=normalized_score,
            direction=normalized_direction,
            strength=_strength_from_bundle(bundle),
            reference_price=reference_price,
            reference_price_at=reference_price_at,
            reference_price_source=reference_price_source,
            active_source_count=active_source_count,
            active_sources_json=json.dumps(_normalized_json(active_sources), sort_keys=True, separators=(",", ":")),
            source_contributions_json=json.dumps(_normalized_json(source_contributions), sort_keys=True, separators=(",", ":")),
            source_freshness_json=json.dumps(_normalized_json(source_freshness), sort_keys=True, separators=(",", ":")),
            input_hash=input_hash,
            methodology_version_id=methodology.id,
            calculation_type=calculation_type,
            code_commit_sha=current_code_commit_sha(),
            supersedes_snapshot_id=visible_duplicate.id if visible_duplicate is not None else None,
        )
        db.add(snapshot)
        db.flush()
        persist_evidence_provenance(db, snapshot, bundle)
        canonical_entry = materialize_outcome_entry(db, snapshot)
        if canonical_entry is not None:
            materialize_outcome_horizons(db, canonical_entry)
        db.commit()
        return snapshot
    except IntegrityError:
        db.rollback()
        try:
            _increment_counter(db, OUTCOMES_LEDGER_DUPLICATES_KEY)
            db.commit()
        except Exception:
            db.rollback()
        logger.info("outcome_ledger_duplicate_snapshot symbol=%s", normalized_symbol)
        return None
    except Exception:
        db.rollback()
        try:
            _increment_counter(db, OUTCOMES_LEDGER_ERRORS_KEY)
            db.commit()
        except Exception:
            db.rollback()
        logger.warning("outcome_ledger_snapshot_capture_failed symbol=%s", normalized_symbol, exc_info=True)
        return None


def _price_on_or_after(db: Session, symbol: str, target_date: date) -> PriceCache | None:
    normalized_symbol = symbol.strip().upper()
    return db.execute(
        select(PriceCache)
        .where(
            _valid_price_cache_date_clause(),
            PriceCache.symbol == normalized_symbol,
            PriceCache.date >= target_date.isoformat(),
        )
        .order_by(PriceCache.date.asc())
        .limit(1)
    ).scalar_one_or_none()


def _price_date(row: PriceCache) -> date | None:
    try:
        return date.fromisoformat(str(row.date)[:10])
    except (TypeError, ValueError):
        return None


def _price_on_or_after_from_rows(rows_by_symbol: PriceRowsBySymbol, symbol: str, target_date: date) -> PriceCache | None:
    for row in rows_by_symbol.get(symbol.strip().upper(), []):
        row_date = _price_date(row)
        if row_date is not None and row_date >= target_date:
            return row
    return None


def _prefetch_outcome_price_rows(
    db: Session,
    snapshots: list[ConfirmationScoreSnapshot],
    *,
    horizons: tuple[int, ...] = OUTCOME_HORIZONS,
) -> PriceRowsBySymbol:
    if not snapshots:
        return {}

    today = datetime.now(timezone.utc).date()
    min_needed_date: date | None = None
    max_needed_date: date | None = None
    symbols = {"SPY"}
    for snapshot in snapshots:
        if snapshot.reference_price is None or snapshot.market_date is None:
            continue
        matured_targets = [
            snapshot.market_date + timedelta(days=days)
            for days in horizons
            if snapshot.market_date + timedelta(days=days) <= today
        ]
        if not matured_targets:
            continue
        symbols.add(snapshot.ticker_at_time.strip().upper())
        matured_targets.append(snapshot.market_date)
        snapshot_min = min(matured_targets)
        snapshot_max = max(matured_targets)
        min_needed_date = snapshot_min if min_needed_date is None else min(min_needed_date, snapshot_min)
        max_needed_date = snapshot_max if max_needed_date is None else max(max_needed_date, snapshot_max)

    if min_needed_date is None or max_needed_date is None:
        return {}

    max_lookup_date = max_needed_date + timedelta(days=7)
    rows = db.execute(
        select(PriceCache)
        .where(
            _valid_price_cache_date_clause(),
            PriceCache.symbol.in_(symbols),
            PriceCache.date >= min_needed_date.isoformat(),
            PriceCache.date <= max_lookup_date.isoformat(),
        )
        .order_by(PriceCache.symbol.asc(), PriceCache.date.asc())
    ).scalars().all()
    rows_by_symbol: PriceRowsBySymbol = {}
    for row in rows:
        rows_by_symbol.setdefault(str(row.symbol).strip().upper(), []).append(row)
    return rows_by_symbol


def _price_return_pct(start_price: float | None, end_price: float | None) -> float | None:
    if start_price is None or end_price is None or start_price == 0:
        return None
    return round(((end_price - start_price) / start_price) * 100, 2)


def _directional_return_pct(direction: str, raw_return_pct: float | None) -> float | None:
    if raw_return_pct is None:
        return None
    normalized_direction = (direction or "").lower()
    if "bull" in normalized_direction:
        return raw_return_pct
    if "bear" in normalized_direction:
        return round(-raw_return_pct, 2)
    return None


def _directional_side(direction: str | None) -> str | None:
    normalized_direction = (direction or "").strip().lower()
    if "bull" in normalized_direction:
        return "bullish"
    if "bear" in normalized_direction:
        return "bearish"
    return None


def _is_directional_snapshot(snapshot: ConfirmationScoreSnapshot) -> bool:
    return _directional_side(snapshot.direction) in DIRECTIONAL_OUTCOME_SIDES


def _directionally_correct(direction: str, raw_return_pct: float | None) -> bool | None:
    directional_return = _directional_return_pct(direction, raw_return_pct)
    if directional_return is None:
        return None
    return directional_return > 0


def _benchmark_directionally_correct(direction: str, raw_return_pct: float | None, benchmark_return_pct: float | None) -> bool | None:
    if raw_return_pct is None or benchmark_return_pct is None:
        return None
    excess_return = round(raw_return_pct - benchmark_return_pct, 2)
    directional_excess = _directional_return_pct(direction, excess_return)
    if directional_excess is None:
        return None
    return directional_excess > 0


def _headline_directionally_correct(direction: str, raw_return_pct: float | None, benchmark_return_pct: float | None) -> bool | None:
    # Relative performance is a separate outcome, never a second chance.
    return _directionally_correct(direction, raw_return_pct)


def _score_band_for_score(score: int | None) -> str:
    value = int(score or 0)
    if value >= 80:
        return "80+"
    if value >= 75:
        return "75-79"
    if value >= 70:
        return "70-74"
    if value >= 65:
        return "65-69"
    if value >= 60:
        return "60-64"
    if value >= 40:
        return "40-59"
    return "0-39"


def _average(values: list[float]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)


def _matches_summary_direction(snapshot: dict[str, Any], direction: str | None) -> bool:
    if not direction or direction == "All":
        return True
    return str(snapshot.get("direction") or "").strip().lower() == direction.strip().lower()


def _matches_summary_score_band(snapshot: dict[str, Any], score_band: str | None) -> bool:
    if not score_band or score_band == "All Scores":
        return True
    return _score_band_for_score(snapshot.get("score")) == score_band


def _matured_summary_outcome(snapshot: dict[str, Any], horizon: str) -> dict[str, Any] | None:
    outcomes = snapshot.get("outcomes")
    outcome = outcomes.get(horizon) if isinstance(outcomes, dict) else None
    if not isinstance(outcome, dict):
        return None
    return outcome if outcome.get("status") == "matured" and isinstance(outcome.get("return_pct"), (int, float)) else None


def _legacy_outcomes_allowed(snapshot: ConfirmationScoreSnapshot) -> bool:
    source = str(snapshot.reference_price_source or "")
    return source == "test" or source.startswith("outcome_ledger_demo") or os.getenv(
        "OUTCOME_LEDGER_ALLOW_UNAUDITED_LEGACY",
        "false",
    ).strip().lower() in {"1", "true", "yes", "on"}


def _prefetch_canonical_outcome_rows(
    db: Session,
    snapshots: list[ConfirmationScoreSnapshot],
) -> tuple[OutcomeEntriesBySnapshot, OutcomeObservationsByEntry]:
    """Load immutable entry and horizon rows in two queries for bulk ledger reads."""
    snapshot_ids = [int(snapshot.id) for snapshot in snapshots]
    if not snapshot_ids:
        return {}, {}
    entries = db.execute(
        select(OutcomeEntry).where(OutcomeEntry.snapshot_id.in_(snapshot_ids))
    ).scalars().all()
    entry_by_snapshot = {int(entry.snapshot_id): entry for entry in entries}
    if not entries:
        return entry_by_snapshot, {}
    observations = db.execute(
        select(OutcomeHorizonObservation)
        .where(OutcomeHorizonObservation.entry_id.in_([int(entry.id) for entry in entries]))
        .order_by(OutcomeHorizonObservation.entry_id.asc(), OutcomeHorizonObservation.horizon_days.asc())
    ).scalars().all()
    observations_by_entry: OutcomeObservationsByEntry = {}
    for observation in observations:
        observations_by_entry.setdefault(int(observation.entry_id), []).append(observation)
    return entry_by_snapshot, observations_by_entry


def _snapshot_outcomes(
    db: Session,
    snapshot: ConfirmationScoreSnapshot,
    *,
    price_rows_by_symbol: PriceRowsBySymbol | None = None,
    closed_at: date | None = None,
    entry_by_snapshot: OutcomeEntriesBySnapshot | None = None,
    observations_by_entry: OutcomeObservationsByEntry | None = None,
) -> dict[str, Any]:
    outcomes: dict[str, Any] = {}
    if not _is_directional_snapshot(snapshot):
        return {
            f"{days}D": {"status": "not_directional", "horizon_days": days}
            for days in OUTCOME_HORIZONS
        }

    canonical_entry = (
        entry_by_snapshot.get(int(snapshot.id))
        if entry_by_snapshot is not None
        else db.execute(select(OutcomeEntry).where(OutcomeEntry.snapshot_id == snapshot.id)).scalar_one_or_none()
    )
    if canonical_entry is not None:
        observations = (
            observations_by_entry.get(int(canonical_entry.id), [])
            if observations_by_entry is not None
            else db.execute(
                select(OutcomeHorizonObservation)
                .where(OutcomeHorizonObservation.entry_id == canonical_entry.id)
                .order_by(OutcomeHorizonObservation.horizon_days.asc())
            ).scalars().all()
        )
        outcomes = canonical_outcome_payload(canonical_entry, observations)
        for outcome in outcomes.values():
            if not isinstance(outcome, dict) or outcome.get("status") != "matured":
                continue
            raw_return = outcome.get("return_pct")
            benchmark_return = outcome.get("spy_return_pct")
            excess_return = outcome.get("excess_return_pct")
            outcome.update(
                {
                    "directional_return_pct": _directional_return_pct(snapshot.direction, raw_return),
                    "raw_directionally_correct": _directionally_correct(snapshot.direction, raw_return),
                    "directional_excess_return_pct": _directional_return_pct(snapshot.direction, excess_return),
                    "benchmark_directionally_correct": _benchmark_directionally_correct(
                        snapshot.direction,
                        raw_return,
                        benchmark_return,
                    ),
                    "directionally_correct": _headline_directionally_correct(
                        snapshot.direction,
                        raw_return,
                        benchmark_return,
                    ),
                    "grading_basis": "raw_only",
                }
            )
        return outcomes

    # Old snapshots are retained as immutable audit evidence but are not safe
    # to publish as performance. Test/demo fixtures remain available locally.
    if not _legacy_outcomes_allowed(snapshot):
        return {
            f"{days}D": {
                "status": "requires_reconstruction",
                "horizon_days": days,
                "audit_version": "outcomes-integrity-v1",
            }
            for days in OUTCOME_HORIZONS
        }

    if snapshot.reference_price is None or snapshot.market_date is None:
        return {
            f"{days}D": {"status": "missing_reference_price", "horizon_days": days}
            for days in OUTCOME_HORIZONS
        }

    today = datetime.now(timezone.utc).date()
    if snapshot.market_date + timedelta(days=min(OUTCOME_HORIZONS)) > today:
        return {
            f"{days}D": {
                "status": "pending",
                "horizon_days": days,
                "target_date": (snapshot.market_date + timedelta(days=days)).isoformat(),
            }
            for days in OUTCOME_HORIZONS
        }

    symbol = snapshot.ticker_at_time.upper()
    price_lookup = (
        (lambda lookup_symbol, lookup_date: _price_on_or_after_from_rows(price_rows_by_symbol, lookup_symbol, lookup_date))
        if price_rows_by_symbol is not None
        else (lambda lookup_symbol, lookup_date: _price_on_or_after(db, lookup_symbol, lookup_date))
    )
    spy_entry = price_lookup("SPY", snapshot.market_date)
    for days in OUTCOME_HORIZONS:
        label = f"{days}D"
        target_date = snapshot.market_date + timedelta(days=days)
        if closed_at is not None and closed_at <= target_date:
            outcomes[label] = {
                "status": "closed",
                "horizon_days": days,
                "target_date": target_date.isoformat(),
                "closed_at": closed_at.isoformat(),
            }
            continue
        if target_date > today:
            outcomes[label] = {
                "status": "pending",
                "horizon_days": days,
                "target_date": target_date.isoformat(),
            }
            continue

        price_row = price_lookup(symbol, target_date)
        if price_row is None:
            outcomes[label] = {
                "status": "missing_price",
                "horizon_days": days,
                "target_date": target_date.isoformat(),
            }
            continue

        raw_return_pct = _price_return_pct(snapshot.reference_price, price_row.close)
        spy_return_pct = None
        spy_target = price_lookup("SPY", target_date)
        if spy_entry is not None and spy_target is not None:
            spy_return_pct = _price_return_pct(spy_entry.close, spy_target.close)
        excess_return_pct = (
            round(raw_return_pct - spy_return_pct, 2)
            if raw_return_pct is not None and spy_return_pct is not None
            else None
        )
        outcomes[label] = {
            "status": "matured",
            "horizon_days": days,
            "target_date": target_date.isoformat(),
            "price": price_row.close,
            "price_date": str(price_row.date)[:10],
            "return_pct": raw_return_pct,
            "directional_return_pct": _directional_return_pct(snapshot.direction, raw_return_pct),
            "raw_directionally_correct": _directionally_correct(snapshot.direction, raw_return_pct),
            "spy_return_pct": spy_return_pct,
            "excess_return_pct": excess_return_pct,
            "directional_excess_return_pct": _directional_return_pct(snapshot.direction, excess_return_pct),
            "benchmark_directionally_correct": _benchmark_directionally_correct(snapshot.direction, raw_return_pct, spy_return_pct),
            "directionally_correct": _headline_directionally_correct(snapshot.direction, raw_return_pct, spy_return_pct),
            "grading_basis": "raw_only",
        }
    return outcomes


def _snapshot_row(
    db: Session,
    snapshot: ConfirmationScoreSnapshot,
    *,
    include_internal: bool = False,
    price_rows_by_symbol: PriceRowsBySymbol | None = None,
    closed_at: date | None = None,
    live_mark: dict[str, Any] | None = None,
    entry_by_snapshot: OutcomeEntriesBySnapshot | None = None,
    observations_by_entry: OutcomeObservationsByEntry | None = None,
) -> dict[str, Any]:
    canonical_entry = (
        entry_by_snapshot.get(int(snapshot.id))
        if entry_by_snapshot is not None
        else db.execute(select(OutcomeEntry).where(OutcomeEntry.snapshot_id == snapshot.id)).scalar_one_or_none()
    )
    legacy_allowed = _legacy_outcomes_allowed(snapshot)
    public_reference_price = canonical_entry.entry_price if canonical_entry is not None else snapshot.reference_price if legacy_allowed else None
    public_reference_at = canonical_entry.entry_price_at if canonical_entry is not None else snapshot.reference_price_at if legacy_allowed else None
    public_reference_source = canonical_entry.entry_price_source if canonical_entry is not None else snapshot.reference_price_source if legacy_allowed else None
    row = {
        "id": snapshot.id,
        "ticker": snapshot.ticker_at_time,
        "calculated_at": snapshot.calculated_at.isoformat() if snapshot.calculated_at else None,
        "market_date": snapshot.market_date.isoformat() if snapshot.market_date else None,
        "score": snapshot.score,
        "direction": snapshot.direction,
        "strength": snapshot.strength,
        "reference_price": public_reference_price,
        "reference_price_at": public_reference_at.isoformat() if public_reference_at else None,
        "reference_price_source": public_reference_source,
        "entry_session_date": canonical_entry.entry_session_date.isoformat() if canonical_entry is not None else None,
        "entry_timestamp": canonical_entry.entry_price_at.isoformat() if canonical_entry is not None else None,
        "entry_price_type": canonical_entry.entry_price_type if canonical_entry is not None else None,
        "data_integrity_status": "verified" if canonical_entry is not None else "fixture" if legacy_allowed else "requires_reconstruction",
        "active_source_count": snapshot.active_source_count,
        "active_sources": _json_loads(snapshot.active_sources_json, []),
        "outcomes": _snapshot_outcomes(
            db,
            snapshot,
            price_rows_by_symbol=price_rows_by_symbol,
            closed_at=closed_at,
            entry_by_snapshot=entry_by_snapshot,
            observations_by_entry=observations_by_entry,
        ),
        "lifecycle_status": "closed" if closed_at is not None else "open",
        "closed_at": closed_at.isoformat() if closed_at is not None else None,
        "live_mark": live_mark,
        "calculation_type": snapshot.calculation_type,
        "created_at": snapshot.created_at.isoformat() if snapshot.created_at else None,
    }
    if include_internal:
        row.update(
            {
                "security_id": snapshot.security_id,
                "input_hash": snapshot.input_hash,
                "methodology_version_id": snapshot.methodology_version_id,
                "code_commit_sha": snapshot.code_commit_sha,
                "source_contributions": _json_loads(snapshot.source_contributions_json, {}),
                "source_freshness": _json_loads(snapshot.source_freshness_json, {}),
                "supersedes_snapshot_id": snapshot.supersedes_snapshot_id,
                "correction_reason": snapshot.correction_reason,
                "legacy_reference_price": snapshot.reference_price,
                "legacy_reference_price_at": snapshot.reference_price_at.isoformat() if snapshot.reference_price_at else None,
                "legacy_reference_price_source": snapshot.reference_price_source,
            }
        )
    return row


def _current_marks_for_events(
    db: Session,
    events: list[DirectionalOutcomeEvent],
) -> dict[int, dict[str, Any]]:
    """Return provisional, same-session ticker/SPY marks for verified events."""
    if not events:
        return {}
    snapshot_by_id = {int(event.snapshot.id): event.snapshot for event in events}
    entries = db.execute(
        select(OutcomeEntry).where(OutcomeEntry.snapshot_id.in_(list(snapshot_by_id)))
    ).scalars().all()
    if not entries:
        return {}
    symbols = {entry.ticker_at_time.strip().upper() for entry in entries} | {"SPY"}
    min_entry_date = min(entry.entry_session_date for entry in entries)
    rows = db.execute(
        select(PriceCache)
        .where(
            _valid_price_cache_date_clause(),
            PriceCache.symbol.in_(symbols),
            PriceCache.date >= min_entry_date.isoformat(),
            PriceCache.date <= datetime.now(timezone.utc).date().isoformat(),
        )
        .order_by(PriceCache.symbol.asc(), PriceCache.date.asc())
    ).scalars().all()
    rows_by_symbol_day: dict[str, dict[date, PriceCache]] = {}
    for row in rows:
        row_date = _price_date(row)
        if row_date is None:
            continue
        rows_by_symbol_day.setdefault(str(row.symbol).strip().upper(), {})[row_date] = row
    spy_by_day = rows_by_symbol_day.get("SPY", {})
    marks: dict[int, dict[str, Any]] = {}
    for entry in entries:
        snapshot_id = int(entry.snapshot_id)
        snapshot = snapshot_by_id.get(snapshot_id)
        security_by_day = rows_by_symbol_day.get(entry.ticker_at_time.strip().upper(), {})
        common_days = [
            row_date
            for row_date in security_by_day.keys() & spy_by_day.keys()
            if row_date >= entry.entry_session_date
        ]
        if entry_basis_conflicts(entry, security_by_day.get(entry.entry_session_date), spy_by_day.get(entry.entry_session_date)):
            continue
        if snapshot is None or not common_days:
            continue
        mark_date = max(common_days)
        if not is_market_trading_day(mark_date):
            continue
        security_close = regular_session_price(security_by_day[mark_date], "close")
        spy_close = regular_session_price(spy_by_day[mark_date], "close")
        raw_return = _price_return_pct(entry.entry_price, float(security_close) if security_close is not None else None)
        spy_return = _price_return_pct(entry.benchmark_entry_price, float(spy_close) if spy_close is not None else None)
        if raw_return is None or spy_return is None:
            continue
        marks[snapshot_id] = {
            "status": "provisional",
            "price_date": mark_date.isoformat(),
            "price_at": market_close_at(mark_date).isoformat(),
            "return_pct": raw_return,
            "directional_return_pct": _directional_return_pct(snapshot.direction, raw_return),
            "spy_return_pct": spy_return,
            "excess_return_pct": round(raw_return - spy_return, 2),
            "directional_excess_return_pct": _directional_return_pct(snapshot.direction, round(raw_return - spy_return, 2)),
        }
    return marks


def _json_loads(raw: str | None, fallback: Any) -> Any:
    if not raw:
        return fallback
    try:
        return json.loads(raw)
    except Exception:
        return fallback


def _apply_snapshot_filters(query, *, ticker: str | None = None, methodology: str | None = None, calculation_type: str | None = None, start_date: date | None = None, end_date: date | None = None):
    if ticker:
        query = query.where(func.upper(ConfirmationScoreSnapshot.ticker_at_time) == ticker.strip().upper())
    if calculation_type:
        query = query.where(ConfirmationScoreSnapshot.calculation_type == calculation_type.strip())
    if start_date:
        query = query.where(ConfirmationScoreSnapshot.market_date >= start_date)
    if end_date:
        query = query.where(ConfirmationScoreSnapshot.market_date <= end_date)
    if methodology:
        query = query.join(
            ConfirmationMethodologyVersion,
            ConfirmationMethodologyVersion.id == ConfirmationScoreSnapshot.methodology_version_id,
        ).where(ConfirmationMethodologyVersion.version == methodology.strip())
    return query


def _visible_snapshot_key(snapshot: ConfirmationScoreSnapshot) -> tuple[str, int, int, date]:
    return (
        snapshot.calculation_type,
        snapshot.security_id,
        snapshot.methodology_version_id,
        snapshot.market_date,
    )


def _replacement_date(snapshot: ConfirmationScoreSnapshot, rows: list[ConfirmationScoreSnapshot]) -> date | None:
    snapshot_time = snapshot.calculated_at or datetime.combine(snapshot.market_date, time.min, tzinfo=timezone.utc)
    for row in rows:
        if row.id == snapshot.id:
            continue
        if row.calculation_type != snapshot.calculation_type:
            continue
        if row.security_id != snapshot.security_id or row.methodology_version_id != snapshot.methodology_version_id:
            continue
        row_time = row.calculated_at or datetime.combine(row.market_date, time.min, tzinfo=timezone.utc)
        if row_time > snapshot_time:
            return row.market_date
        if row_time == snapshot_time and row.id > snapshot.id:
            return row.market_date
    return None


def _snapshot_event_time(snapshot: ConfirmationScoreSnapshot) -> tuple[datetime, int]:
    snapshot_time = snapshot.calculated_at or datetime.combine(snapshot.market_date, time.min, tzinfo=timezone.utc)
    if snapshot_time.tzinfo is None:
        snapshot_time = snapshot_time.replace(tzinfo=timezone.utc)
    return snapshot_time, int(snapshot.id or 0)


def _directional_event_group_key(snapshot: ConfirmationScoreSnapshot) -> tuple[str, int]:
    return (
        snapshot.calculation_type,
        snapshot.security_id,
    )


def _project_directional_outcome_events(
    rows: list[ConfirmationScoreSnapshot], *, verified_snapshot_ids: set[int] | None = None,
) -> list[DirectionalOutcomeEvent]:
    grouped: dict[tuple[str, int], list[ConfirmationScoreSnapshot]] = {}
    for row in rows:
        grouped.setdefault(_directional_event_group_key(row), []).append(row)

    events: list[DirectionalOutcomeEvent] = []
    for group_rows in grouped.values():
        runs: list[list[ConfirmationScoreSnapshot]] = []
        for row in sorted(group_rows, key=_snapshot_event_time):
            if not _is_directional_snapshot(row):
                # Mixed/neutral are watch states. They do not open, grade, or close a directional event.
                continue
            if int(row.score or 0) < OUTCOME_QUALIFICATION_MIN_SCORE:
                continue
            if int(row.active_source_count or 0) < OUTCOME_QUALIFICATION_MIN_SOURCES:
                continue
            if not runs or _directional_side(runs[-1][-1].direction) != _directional_side(row.direction):
                runs.append([])
            runs[-1].append(row)

        for index, run in enumerate(runs):
            # Anchor public history to the earliest verified entry in this
            # continuous direction. Older audit-held snapshots cannot hide an
            # existing verified event or backdate its executable entry.
            anchor = next((row for row in run if row.id in verified_snapshot_ids), run[0]) if verified_snapshot_ids is not None else run[0]
            closed_at = runs[index + 1][0].market_date if index + 1 < len(runs) else None
            events.append(DirectionalOutcomeEvent(snapshot=anchor, closed_at=closed_at))
    return events


def _event_display_sort_key(event: DirectionalOutcomeEvent) -> tuple[int, datetime, int]:
    thirty_day_matured_cutoff = datetime.now(timezone.utc).date() - timedelta(days=30)
    is_30d_matured = int(event.snapshot.market_date <= thirty_day_matured_cutoff)
    event_time, event_id = _snapshot_event_time(event.snapshot)
    return is_30d_matured, event_time, event_id


def _filter_opening_events(db: Session, events: list[DirectionalOutcomeEvent], *, methodology: str | None, start_date: date | None, end_date: date | None) -> list[DirectionalOutcomeEvent]:
    """Filter after projection so a view cannot manufacture a new opening."""
    methodology_ids = None
    if methodology:
        methodology_ids = set(db.execute(select(ConfirmationMethodologyVersion.id).where(
            ConfirmationMethodologyVersion.version == methodology.strip(),
        )).scalars())
    return [event for event in events if
        (methodology_ids is None or event.snapshot.methodology_version_id in methodology_ids)
        and (start_date is None or event.snapshot.market_date >= start_date)
        and (end_date is None or event.snapshot.market_date <= end_date)
    ]


def _date_spread_sample(
    source: list[DateSpreadItem],
    sample_limit: int,
    entry_date_for: Callable[[DateSpreadItem], date],
) -> list[DateSpreadItem]:
    """Round-robin entry dates so a busy session cannot hide neighboring sessions."""
    if sample_limit <= 0:
        return []
    by_entry_date: dict[date, list[DateSpreadItem]] = {}
    for item in source:
        by_entry_date.setdefault(entry_date_for(item), []).append(item)
    entry_dates = sorted(by_entry_date, reverse=True)
    sample: list[DateSpreadItem] = []
    depth = 0
    while len(sample) < sample_limit:
        appended = False
        for entry_date in entry_dates:
            bucket = by_entry_date[entry_date]
            if depth >= len(bucket):
                continue
            sample.append(bucket[depth])
            appended = True
            if len(sample) == sample_limit:
                return sample
        if not appended:
            break
        depth += 1
    return sample


def outcome_leaderboard_symbols(db: Session) -> list[str]:
    """Include published leaderboard tickers without rebuilding their scores."""
    row = db.execute(select(LeaderboardSnapshot).where(
        LeaderboardSnapshot.leaderboard_key == "top_stocks",
    )).scalar_one_or_none()
    payload = _json_loads(row.payload_json, {}) if row is not None else {}
    items = list(payload.get("items") or [])
    for filtered in (payload.get("filter_items") or {}).values():
        items.extend(filtered or [])
    return list(dict.fromkeys(
        str(item["symbol"]).strip().upper() for item in items
        if isinstance(item, dict) and item.get("symbol")
    ))


def _balanced_horizon_event_sample(
    db: Session,
    events: list[DirectionalOutcomeEvent],
    *,
    horizon_days: int,
    limit: int,
) -> list[DirectionalOutcomeEvent]:
    """Return a recent mix of measured and still-open events for a chart preview."""
    if not events or limit <= 0:
        return []
    event_ids = [int(event.snapshot.id) for event in events]
    entries = db.execute(
        select(OutcomeEntry).where(OutcomeEntry.snapshot_id.in_(event_ids))
    ).scalars().all()
    entry_by_snapshot = {int(entry.snapshot_id): entry for entry in entries}
    observed_ids = set(
        db.execute(
            select(OutcomeHorizonObservation.snapshot_id).where(
                OutcomeHorizonObservation.snapshot_id.in_(event_ids),
                OutcomeHorizonObservation.horizon_days == horizon_days,
            )
        ).scalars().all()
    )

    def recency(event: DirectionalOutcomeEvent) -> tuple[date, datetime, int]:
        entry = entry_by_snapshot.get(int(event.snapshot.id))
        event_time, event_id = _snapshot_event_time(event.snapshot)
        return entry.entry_session_date if entry is not None else event.snapshot.market_date, event_time, event_id

    matured = sorted(
        (event for event in events if int(event.snapshot.id) in observed_ids),
        key=recency,
        reverse=True,
    )
    awaiting = sorted(
        (
            event
            for event in events
            if int(event.snapshot.id) not in observed_ids
            and int(event.snapshot.id) in entry_by_snapshot
            and event.closed_at is None
        ),
        key=recency,
        reverse=True,
    )
    remainder = sorted(
        (
            event
            for event in events
            if int(event.snapshot.id) not in observed_ids
            and not (
                int(event.snapshot.id) in entry_by_snapshot
                and event.closed_at is None
            )
        ),
        key=recency,
        reverse=True,
    )

    matured_quota = limit // 2
    awaiting_quota = limit - matured_quota
    selected = _date_spread_sample(awaiting, awaiting_quota, lambda event: recency(event)[0])
    selected += _date_spread_sample(matured, matured_quota, lambda event: recency(event)[0])
    selected_ids = {int(event.snapshot.id) for event in selected}
    fill = [
        event
        for event in awaiting + matured + remainder
        if int(event.snapshot.id) not in selected_ids
    ]
    selected.extend(fill[: max(0, limit - len(selected))])
    # Reserve representation for published leaders, even when their first
    # qualifying event is older than the recent preview. This changes only
    # the preview; all verified measurements still contribute to summaries.
    leaders = set(outcome_leaderboard_symbols(db))
    latest_by_leader: dict[str, DirectionalOutcomeEvent] = {}
    for event in sorted(events, key=recency, reverse=True):
        symbol = event.snapshot.ticker_at_time.upper()
        if symbol in leaders:
            latest_by_leader.setdefault(symbol, event)
    featured = list(latest_by_leader.values())[:limit]
    featured_ids = {int(event.snapshot.id) for event in featured}
    selected = featured + [event for event in selected if int(event.snapshot.id) not in featured_ids]
    selected = selected[:limit]
    return sorted(selected, key=recency, reverse=True)


def list_outcome_snapshots(
    db: Session,
    *,
    page: int = 0,
    limit: int = 25,
    ticker: str | None = None,
    methodology: str | None = None,
    calculation_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    include_internal: bool = False,
    balanced_horizon: str | None = None,
) -> dict[str, Any]:
    bounded_page = max(0, int(page or 0))
    bounded_limit = max(1, min(int(limit or 25), 5000))
    base = _apply_snapshot_filters(
        select(ConfirmationScoreSnapshot),
        ticker=ticker,
        calculation_type=calculation_type,
    )
    ordered_rows = db.execute(
        base.order_by(
            ConfirmationScoreSnapshot.calculated_at.desc(),
            ConfirmationScoreSnapshot.id.desc(),
        )
    ).scalars().all()
    verified_snapshot_ids = set(db.execute(select(OutcomeEntry.snapshot_id)).scalars())
    events = sorted(_filter_opening_events(
        db, _project_directional_outcome_events(ordered_rows, verified_snapshot_ids=verified_snapshot_ids), methodology=methodology, start_date=start_date, end_date=end_date,
    ), key=_event_display_sort_key, reverse=True)
    latest_confirmation_by_security: dict[tuple[str, int], ConfirmationScoreSnapshot] = {}
    for row in ordered_rows:
        latest_confirmation_by_security.setdefault(_directional_event_group_key(row), row)
    if not include_internal and events:
        event_ids = [int(event.snapshot.id) for event in events]
        verified_ids = set(
            db.execute(select(OutcomeEntry.snapshot_id).where(OutcomeEntry.snapshot_id.in_(event_ids))).scalars().all()
        )
        events = [
            event
            for event in events
            if int(event.snapshot.id) in verified_ids or _legacy_outcomes_allowed(event.snapshot)
        ]
    total = len(events)
    selected_horizon = (balanced_horizon or "").strip().upper()
    if bounded_page == 0 and selected_horizon in {f"{days}D" for days in OUTCOME_HORIZONS}:
        paged_events = _balanced_horizon_event_sample(
            db,
            events,
            horizon_days=int(selected_horizon[:-1]),
            limit=bounded_limit,
        )
    else:
        paged_events = events[bounded_page * bounded_limit : (bounded_page + 1) * bounded_limit]
    rows = [event.snapshot for event in paged_events]
    entry_by_snapshot, observations_by_entry = _prefetch_canonical_outcome_rows(db, rows)
    current_marks = _current_marks_for_events(db, paged_events)
    methodology_by_id = {
        row.id: row.version
        for row in db.execute(select(ConfirmationMethodologyVersion)).scalars().all()
    } if include_internal else {}
    legacy_rows = [
        row
        for row in rows
        if int(row.id) not in entry_by_snapshot and _legacy_outcomes_allowed(row)
    ]
    price_rows_by_symbol = _prefetch_outcome_price_rows(db, legacy_rows)
    items = []
    for event in paged_events:
        snapshot = event.snapshot
        item = _snapshot_row(
            db,
            snapshot,
            include_internal=include_internal,
            price_rows_by_symbol=price_rows_by_symbol,
            closed_at=event.closed_at,
            live_mark=current_marks.get(int(snapshot.id)),
            entry_by_snapshot=entry_by_snapshot,
            observations_by_entry=observations_by_entry,
        )
        if include_internal:
            item["methodology"] = methodology_by_id.get(snapshot.methodology_version_id)
        latest = latest_confirmation_by_security.get(_directional_event_group_key(snapshot))
        item["current_confirmation"] = {
            "score": latest.score,
            "direction": latest.direction,
            "calculated_at": latest.calculated_at.isoformat(),
        } if event.closed_at is None and latest is not None else None
        if include_internal and item["current_confirmation"] is not None:
            item["current_confirmation"]["methodology"] = methodology_by_id.get(latest.methodology_version_id)
        items.append(item)
    return {
        "items": items,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "page": bounded_page,
        "limit": bounded_limit,
        "total": total,
        "has_next": (bounded_page + 1) * bounded_limit < total,
    }


def outcome_ledger_summary(
    db: Session,
    *,
    horizon: str = "7D",
    direction: str | None = None,
    score_band: str | None = None,
    methodology: str | None = None,
    calculation_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict[str, Any]:
    selected_horizon = horizon if horizon in {f"{days}D" for days in OUTCOME_HORIZONS} else "7D"
    selected_horizon_days = int(selected_horizon[:-1])
    base = _apply_snapshot_filters(
        select(ConfirmationScoreSnapshot),
        calculation_type=calculation_type,
    )
    ordered_rows = db.execute(
        base.order_by(
            ConfirmationScoreSnapshot.calculated_at.desc(),
            ConfirmationScoreSnapshot.id.desc(),
        )
    ).scalars().all()
    verified_snapshot_ids = set(db.execute(select(OutcomeEntry.snapshot_id)).scalars())
    events = _filter_opening_events(
        db, _project_directional_outcome_events(ordered_rows, verified_snapshot_ids=verified_snapshot_ids), methodology=methodology, start_date=start_date, end_date=end_date,
    )
    canonical_rows = [event.snapshot for event in events]
    entry_by_snapshot, observations_by_entry = _prefetch_canonical_outcome_rows(db, canonical_rows)
    legacy_rows = [
        row
        for row in canonical_rows
        if int(row.id) not in entry_by_snapshot and _legacy_outcomes_allowed(row)
    ]
    price_rows_by_symbol = _prefetch_outcome_price_rows(db, legacy_rows, horizons=(selected_horizon_days,))

    rows: list[dict[str, Any]] = []
    for event in events:
        snapshot = event.snapshot
        row = _snapshot_row(
            db,
            snapshot,
            include_internal=False,
            price_rows_by_symbol=price_rows_by_symbol,
            closed_at=event.closed_at,
            entry_by_snapshot=entry_by_snapshot,
            observations_by_entry=observations_by_entry,
        )
        if not _matches_summary_direction(row, direction):
            continue
        if not _matches_summary_score_band(row, score_band):
            continue
        rows.append(row)

    matured_for_horizon = [
        outcome
        for row in rows
        if (outcome := _matured_summary_outcome(row, selected_horizon)) is not None
    ]
    directional_for_horizon = [
        outcome
        for outcome in matured_for_horizon
        if isinstance(outcome.get("directionally_correct"), bool)
    ]
    directional_returns = [
        float(outcome["directional_return_pct"])
        for outcome in matured_for_horizon
        if isinstance(outcome.get("directional_return_pct"), (int, float))
    ]
    benchmarked = [
        outcome
        for outcome in matured_for_horizon
        if isinstance(outcome.get("directional_return_pct"), (int, float))
        and isinstance(outcome.get("spy_return_pct"), (int, float))
        and isinstance(outcome.get("directional_excess_return_pct"), (int, float))
    ]
    average_directional_return = _average(directional_returns)
    average_spy_return = _average([float(outcome["spy_return_pct"]) for outcome in benchmarked])
    average_directional_excess_return = _average([float(outcome["directional_excess_return_pct"]) for outcome in benchmarked])
    accuracy = (
        round((sum(1 for outcome in directional_for_horizon if outcome.get("directionally_correct") is True) / len(directional_for_horizon)) * 100)
        if directional_for_horizon
        else None
    )
    matured_horizon_count = 0
    for row in rows:
        outcomes = row.get("outcomes")
        if not isinstance(outcomes, dict):
            continue
        matured_horizon_count += sum(
            1
            for outcome in outcomes.values()
            if isinstance(outcome, dict) and outcome.get("status") == "matured" and isinstance(outcome.get("return_pct"), (int, float))
        )

    score_band_rows = []
    for band in OUTCOME_SCORE_BANDS:
        band_rows = [row for row in rows if _score_band_for_score(row.get("score")) == band]
        band_outcomes = [
            outcome
            for row in band_rows
            if (outcome := _matured_summary_outcome(row, selected_horizon)) is not None
        ]
        directional_outcomes = [
            outcome
            for outcome in band_outcomes
            if isinstance(outcome.get("directionally_correct"), bool)
        ]
        band_accuracy = (
            round((sum(1 for outcome in directional_outcomes if outcome.get("directionally_correct") is True) / len(directional_outcomes)) * 100)
            if directional_outcomes
            else None
        )
        score_band_rows.append({"band": band, "accuracy": band_accuracy, "count": len(directional_outcomes)})

    return {
        "horizon": selected_horizon,
        "verified_events": sum(row["data_integrity_status"] in {"verified", "fixture"} for row in rows),
        "pending_events": sum(row["outcomes"].get(selected_horizon, {}).get("status") == "pending" for row in rows),
        "missing_price_events": sum(row["outcomes"].get(selected_horizon, {}).get("status") == "missing_price" for row in rows),
        "under_review_events": sum(row["outcomes"].get(selected_horizon, {}).get("status") == "under_review" for row in rows),
        "benchmark_accuracy": (round(100 * sum(o.get("benchmark_directionally_correct") is True
                                               for o in benchmarked) / len(benchmarked)) if benchmarked else None),
        "completed_events": len(matured_for_horizon),
        "directional_sample_count": len(directional_for_horizon),
        "accuracy": accuracy,
        "average_directional_return": round(average_directional_return, 2) if average_directional_return is not None else None,
        "average_spy_return": round(average_spy_return, 2) if average_spy_return is not None else None,
        "average_directional_excess_return": round(average_directional_excess_return, 2) if average_directional_excess_return is not None else None,
        "benchmarked_events": len(benchmarked),
        "matured_horizon_count": matured_horizon_count,
        "score_bands": score_band_rows,
    }


def warm_public_outcome_ledger_cache(db: Session, *, snapshot_limit: int = 500) -> dict[str, Any]:
    if not outcome_ledger_enabled(db):
        return {"status": "skipped", "reason": "outcome_ledger_disabled", "warmed": 0}

    started_at = datetime.now(timezone.utc)
    status_payload = outcome_ledger_status(db)
    status_key = public_outcome_ledger_cache_key("status")
    prepared_keys = {status_key}
    store_public_outcome_ledger_payload(db, status_key, status_payload)
    warmed = 1

    raw_horizons = os.getenv("OUTCOME_LEDGER_CACHE_WARM_HORIZONS", "30D,7D,90D,180D,365D")
    warm_horizons = [
        item.strip().upper()
        for item in raw_horizons.split(",")
        if item.strip().upper() in {f"{days}D" for days in OUTCOME_HORIZONS}
    ] or ["7D", "30D"]
    summary_payloads: dict[str, dict[str, Any]] = {}
    for horizon in warm_horizons:
        params = {
            "calculation_type": None,
            "direction": None,
            "end_date": None,
            "horizon": horizon,
            "methodology": None,
            "score_band": None,
            "start_date": None,
        }
        summary_payload = outcome_ledger_summary(db, horizon=horizon)
        summary_payloads[horizon] = summary_payload
        prepared_keys.add(public_outcome_ledger_cache_key("summary", params))
        store_public_outcome_ledger_payload(
            db,
            public_outcome_ledger_cache_key("summary", params),
            summary_payload,
        )
        warmed += 1

    snapshot_payloads: dict[str, dict[str, Any]] = {}
    for horizon in warm_horizons:
        snapshot_params = {
            "end_date": None,
            "calculation_type": None,
            "horizon": horizon,
            "limit": snapshot_limit,
            "methodology": None,
            "page": 0,
            "start_date": None,
            "ticker": None,
        }
        snapshot_payload = list_outcome_snapshots(
            db,
            page=0,
            limit=snapshot_limit,
            include_internal=False,
            balanced_horizon=horizon,
        )
        snapshot_payloads[horizon] = snapshot_payload
        prepared_keys.add(public_outcome_ledger_cache_key("snapshots", snapshot_params))
        store_public_outcome_ledger_payload(
            db,
            public_outcome_ledger_cache_key("snapshots", snapshot_params),
            snapshot_payload,
        )
        warmed += 1

    overview_horizons = [horizon for horizon in ("30D", "7D") if horizon in warm_horizons] or warm_horizons
    overview_params = {"horizons": overview_horizons, "snapshot_limit": snapshot_limit}
    prepared_keys.add(public_outcome_ledger_cache_key("overview", overview_params))
    overview_payload = {
        "status": status_payload,
        "summaries": {horizon: summary_payloads[horizon] for horizon in overview_horizons},
        "snapshots": snapshot_payloads[overview_horizons[0]],
        "default_horizon": overview_horizons[0],
    }
    store_public_outcome_ledger_payload(
        db,
        public_outcome_ledger_cache_key("overview", overview_params),
        overview_payload,
    )
    warmed += 1

    # Retire older search/filter caches only after the complete prepared ledger
    # is durable. Otherwise a ticker lookup can lag behind daily measurements
    # for the full fallback-retention period.
    persisted_keys = set(db.execute(select(TickerContextBundleCache.cache_key).where(
        TickerContextBundleCache.cache_key.in_(prepared_keys),
        TickerContextBundleCache.generated_at >= started_at,
    )).scalars())
    if persisted_keys != prepared_keys:
        raise RuntimeError("Outcome cache refresh was not fully persisted; previous caches retained")
    retired = db.execute(delete(TickerContextBundleCache).where(
        TickerContextBundleCache.cache_key.like(f"{OUTCOME_LEDGER_CACHE_PREFIX}:%"),
        TickerContextBundleCache.generated_at < started_at,
    )).rowcount
    db.commit()

    return {
        "status": "ok",
        "warmed": warmed,
        "retired": retired,
        "horizons": warm_horizons,
        "snapshot_limit": snapshot_limit,
        "duration_ms": round((datetime.now(timezone.utc) - started_at).total_seconds() * 1000, 1),
    }


def outcome_ledger_status(db: Session, *, include_admin: bool = False) -> dict[str, Any]:
    methodology = current_confirmation_methodology(db)
    total_live = db.execute(
        select(func.count()).select_from(ConfirmationScoreSnapshot).where(ConfirmationScoreSnapshot.calculation_type == "live")
    ).scalar() or 0
    unique_securities = db.execute(
        select(func.count(func.distinct(ConfirmationScoreSnapshot.security_id))).where(ConfirmationScoreSnapshot.calculation_type == "live")
    ).scalar() or 0
    first_snapshot = db.execute(
        select(func.min(ConfirmationScoreSnapshot.calculated_at)).where(ConfirmationScoreSnapshot.calculation_type == "live")
    ).scalar()
    latest_snapshot = db.execute(
        select(func.max(ConfirmationScoreSnapshot.calculated_at)).where(ConfirmationScoreSnapshot.calculation_type == "live")
    ).scalar()
    last_24h = datetime.now(timezone.utc) - timedelta(hours=24)
    past_24h = db.execute(
        select(func.count()).select_from(ConfirmationScoreSnapshot).where(
            ConfirmationScoreSnapshot.calculation_type == "live",
            ConfirmationScoreSnapshot.created_at >= last_24h,
        )
    ).scalar() or 0
    missing_prices = db.execute(
        select(func.count()).select_from(ConfirmationScoreSnapshot).where(ConfirmationScoreSnapshot.reference_price.is_(None))
    ).scalar() or 0
    missing_source_payloads = db.execute(
        select(func.count()).select_from(ConfirmationScoreSnapshot).where(ConfirmationScoreSnapshot.source_contributions_json == "{}")
    ).scalar() or 0
    canonical_entries = db.execute(select(func.count()).select_from(OutcomeEntry)).scalar() or 0
    directional_snapshots = db.execute(
        select(func.count()).select_from(ConfirmationScoreSnapshot).where(
            func.lower(ConfirmationScoreSnapshot.direction).in_(["bullish", "bearish"])
        )
    ).scalar() or 0
    audit_hold_count = max(0, int(directional_snapshots) - int(canonical_entries))
    data_quality_status = "ok"
    if audit_hold_count:
        data_quality_status = "audit_hold"
    elif missing_prices or missing_source_payloads or _counter_value(db, OUTCOMES_LEDGER_ERRORS_KEY):
        data_quality_status = "review"
    status = {
        "enabled": outcome_ledger_enabled(db),
        "tracking_status": "live" if outcome_ledger_enabled(db) else "disabled",
        "first_live_snapshot_date": first_snapshot.isoformat() if first_snapshot else None,
        "most_recent_snapshot_timestamp": latest_snapshot.isoformat() if latest_snapshot else None,
        "unique_securities_captured": unique_securities,
        "total_live_snapshots": total_live,
        "data_quality_status": data_quality_status,
        "verified_outcome_entries": int(canonical_entries),
        "outcomes_on_audit_hold": audit_hold_count,
    }
    if include_admin:
        status.update(
            {
                "current_methodology_version": methodology.version,
                "snapshots_created_past_24h": past_24h,
                "duplicate_attempts_ignored": _counter_value(db, OUTCOMES_LEDGER_DUPLICATES_KEY),
                "persistence_errors": _counter_value(db, OUTCOMES_LEDGER_ERRORS_KEY),
                "missing_reference_prices": missing_prices + _counter_value(db, OUTCOMES_LEDGER_MISSING_PRICE_KEY),
                "stale_reference_prices": _counter_value(db, OUTCOMES_LEDGER_STALE_REFERENCE_PRICE_KEY),
                "missing_security_ids": _counter_value(db, OUTCOMES_LEDGER_MISSING_SECURITY_KEY),
                "missing_source_contribution_payloads": missing_source_payloads + _counter_value(db, OUTCOMES_LEDGER_MISSING_SOURCE_PAYLOAD_KEY),
                "methodology": {
                    "id": methodology.id,
                    "version": methodology.version,
                    "description": methodology.description,
                    "configuration": _json_loads(methodology.configuration_json, {}),
                    "code_commit_sha": methodology.code_commit_sha,
                    "deployed_at": methodology.deployed_at.isoformat() if methodology.deployed_at else None,
                    "retired_at": methodology.retired_at.isoformat() if methodology.retired_at else None,
                    "is_current": methodology.is_current,
                },
            }
        )
    return status


def get_outcome_snapshot_detail(db: Session, snapshot_id: int) -> dict[str, Any]:
    snapshot = db.get(ConfirmationScoreSnapshot, snapshot_id)
    if snapshot is None:
        return {}
    item = _snapshot_row(db, snapshot, include_internal=True)
    methodology = db.get(ConfirmationMethodologyVersion, snapshot.methodology_version_id)
    item["methodology"] = methodology.version if methodology else None
    return item
