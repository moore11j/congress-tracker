from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone, timedelta
from math import isfinite
from typing import Any

from sqlalchemy import MetaData, Table, func, inspect, select
from sqlalchemy.orm import Session

from app.models import AppSetting
from app.services.government_contracts import (
    DEFAULT_GOVERNMENT_CONTRACTS_LOOKBACK_DAYS,
    DEFAULT_GOVERNMENT_CONTRACTS_MIN_AMOUNT,
    get_government_contracts_overlay_availability,
    get_government_contracts_summaries_for_symbols,
    get_government_contracts_summary,
)
from app.services.institutional_activity import (
    get_institutional_activity_summaries_for_symbols as get_13f_activity_summaries_for_symbols,
    unavailable_institutional_summary,
)
from app.services.options_flow import OptionsFlowObservation, summarize_options_flow
from app.utils.symbols import normalize_symbol

DEFAULT_OPTIONS_FLOW_LOOKBACK_DAYS = 30
DEFAULT_INSTITUTIONAL_ACTIVITY_LOOKBACK_DAYS = 30


def load_intelligence_feature_flags(db: Session) -> dict[str, bool]:
    return {
        "feature_government_contracts_enabled": _read_bool_setting(db, "feature_government_contracts_enabled", default=True),
        "feature_options_flow_enabled": _read_bool_setting(db, "feature_options_flow_enabled", default=True),
        "feature_institutional_activity_enabled": _read_bool_setting(db, "feature_institutional_activity_enabled", default=True),
        "feature_macro_positioning_enabled": _read_bool_setting(db, "feature_macro_positioning_enabled", default=True),
        "feature_intelligence_overlays_premium_required": _read_bool_setting(
            db,
            "feature_intelligence_overlays_premium_required",
            default=True,
        ),
    }

def get_options_flow_summary_local(
    db: Session,
    symbol: str,
    lookback_days: int = DEFAULT_OPTIONS_FLOW_LOOKBACK_DAYS,
) -> dict[str, Any]:
    summaries, _ = get_options_flow_summaries_for_symbols(db, [symbol], lookback_days=lookback_days)
    normalized = normalize_symbol(symbol)
    return summaries.get(normalized or "", _unavailable_options_flow_overlay(""))


def get_options_flow_summaries_for_symbols(
    db: Session,
    symbols: list[str],
    *,
    lookback_days: int = DEFAULT_OPTIONS_FLOW_LOOKBACK_DAYS,
    feature_enabled: bool = True,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    normalized_symbols = sorted({normalize_symbol(symbol) for symbol in symbols if normalize_symbol(symbol)})
    if not normalized_symbols:
        return {}, _options_flow_availability(status="unavailable", enabled=feature_enabled)

    if not feature_enabled:
        unavailable = {symbol: _unavailable_options_flow_overlay(symbol) for symbol in normalized_symbols}
        return unavailable, _options_flow_availability(status="disabled", enabled=False)

    inspector = inspect(db.get_bind())
    cached = {}
    if lookback_days == 30 and inspector.has_table("ticker_content_cache"):
        from app.services.options_activity import cached_summaries
        cached = cached_summaries(db, normalized_symbols)

    if inspector.has_table("options_flow_summary"):
        summaries = _options_flow_from_summary_table(db, normalized_symbols, lookback_days=lookback_days)
        if summaries:
            summaries.update(cached)
            return summaries, _options_flow_availability(status="ok", enabled=True)

    if inspector.has_table("options_flow_events"):
        summaries = _options_flow_from_events_table(db, normalized_symbols, lookback_days=lookback_days)
        if summaries:
            summaries.update(cached)
            return summaries, _options_flow_availability(status="ok", enabled=True)

    unavailable = {symbol: _unavailable_options_flow_overlay(symbol) for symbol in normalized_symbols}
    unavailable.update(cached)
    return unavailable, _options_flow_availability(status="ok" if cached else "unavailable", enabled=True)


def get_institutional_activity_summary(
    db: Session,
    symbol: str,
    lookback_days: int = DEFAULT_INSTITUTIONAL_ACTIVITY_LOOKBACK_DAYS,
) -> dict[str, Any]:
    summaries, _ = get_institutional_activity_summaries_for_symbols(
        db,
        [symbol],
        lookback_days=lookback_days,
    )
    normalized = normalize_symbol(symbol)
    return summaries.get(normalized or "", unavailable_institutional_summary(normalized, status="no_data"))


def get_institutional_activity_summaries_for_symbols(
    db: Session,
    symbols: list[str],
    *,
    lookback_days: int = DEFAULT_INSTITUTIONAL_ACTIVITY_LOOKBACK_DAYS,
    feature_enabled: bool = True,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    import os
    if feature_enabled and os.getenv("WALNUT_MATCHED_13F") == "1":
        from app.services.institutional_factor import lookup
        normalized = sorted({s for raw in symbols if (s := normalize_symbol(raw))})
        projected = lookup(db, normalized, lookback_days) if normalized else None
        if projected is None:
            return {s: unavailable_institutional_summary(s, status="unavailable")
                    for s in normalized}, {"enabled": True, "status": "unavailable"}
        return {s: projected.get(s) or unavailable_institutional_summary(s, status="no_data")
                for s in normalized}, {"enabled": True, "status": "ok"}
    return get_13f_activity_summaries_for_symbols(
        db,
        symbols,
        lookback_days=lookback_days,
        feature_enabled=feature_enabled,
    )


def _read_bool_setting(db: Session, key: str, *, default: bool) -> bool:
    row = db.get(AppSetting, key)
    value = (row.value or "").strip().lower() if row and row.value else ""
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    return default

def _parse_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def _options_flow_availability(*, status: str, enabled: bool) -> dict[str, Any]:
    return {
        "enabled": enabled,
        "status": status,
        "filterable": enabled and status == "ok",
    }


def _institutional_availability(*, status: str, enabled: bool) -> dict[str, Any]:
    return {
        "enabled": enabled,
        "status": status,
        "filterable": enabled and status == "ok",
    }


def _unavailable_options_flow_overlay(symbol: str) -> dict[str, Any]:
    return {
        "active": False,
        "score": None,
        "direction": "neutral",
        "intensity": None,
        "call_put_premium_ratio": None,
        "total_premium": None,
        "latest_flow_date": None,
        "source": None,
        "status": "unavailable",
    }


def _options_flow_from_summary_table(
    db: Session,
    symbols: list[str],
    *,
    lookback_days: int,
) -> dict[str, dict[str, Any]]:
    table = Table("options_flow_summary", MetaData(), autoload_with=db.get_bind())
    columns = set(table.c.keys())
    if "symbol" not in columns:
        return {}

    latest_column = next(
        (table.c[name] for name in ("latest_flow_date", "asof_date", "observed_at", "updated_at") if name in columns),
        None,
    )
    score_column = table.c["score"] if "score" in columns else None
    direction_column = table.c["direction"] if "direction" in columns else None
    intensity_column = table.c["intensity"] if "intensity" in columns else None
    ratio_column = next((table.c[name] for name in ("call_put_premium_ratio", "put_call_premium_ratio") if name in columns), None)
    total_premium_column = table.c["total_premium"] if "total_premium" in columns else None
    source_column = table.c["source"] if "source" in columns else None
    active_column = next((table.c[name] for name in ("active", "is_active") if name in columns), None)
    status_column = table.c["status"] if "status" in columns else None
    if direction_column is None and score_column is None and total_premium_column is None:
        return {}

    since_date = datetime.now(timezone.utc).date() - timedelta(days=max(1, min(int(lookback_days or 30), 365)))
    query = (
        select(table)
        .where(func.upper(table.c.symbol).in_(symbols))
        .order_by(func.upper(table.c.symbol), latest_column.desc() if latest_column is not None else table.c.symbol.asc())
    )
    if latest_column is not None:
        query = query.where(latest_column >= since_date)

    rows = db.execute(query).mappings().all()
    results: dict[str, dict[str, Any]] = {symbol: _unavailable_options_flow_overlay(symbol) for symbol in symbols}
    for row in rows:
        symbol = normalize_symbol(row.get("symbol"))
        if not symbol or results[symbol]["status"] == "ok":
            continue
        direction = _options_direction_value(row.get("direction"))
        score = _positive_int(row.get("score"))
        total_premium = _non_negative_float(row.get("total_premium"))
        ratio = _ratio_value(row.get("call_put_premium_ratio"))
        if ratio is None and "put_call_premium_ratio" in columns:
            ratio = _invert_ratio(_ratio_value(row.get("put_call_premium_ratio")))
        latest_flow_date = _string_date(row.get("latest_flow_date") or row.get("asof_date") or row.get("observed_at") or row.get("updated_at"))
        active = _coerce_bool(row.get("active") if "active" in columns else row.get("is_active")) if active_column is not None else direction in {"bullish", "bearish", "mixed"}
        status = str(row.get("status")).strip().lower() if status_column is not None and row.get("status") else "ok"
        results[symbol] = {
            "active": active,
            "score": score,
            "direction": direction,
            "intensity": _intensity_value(row.get("intensity")),
            "call_put_premium_ratio": ratio,
            "total_premium": round(total_premium, 2) if total_premium is not None else None,
            "latest_flow_date": latest_flow_date,
            "source": _options_source_name(row.get("source") if source_column is not None else None),
            "status": "ok" if status == "ok" else "unavailable",
        }
    return results


def _options_flow_from_events_table(
    db: Session,
    symbols: list[str],
    *,
    lookback_days: int,
) -> dict[str, dict[str, Any]]:
    table = Table("options_flow_events", MetaData(), autoload_with=db.get_bind())
    columns = set(table.c.keys())
    required = {"symbol", "contract_type", "premium"}
    observed_name = next((name for name in ("observed_at", "flow_date", "event_date", "created_at") if name in columns), None)
    volume_name = next((name for name in ("contract_volume", "volume", "contracts") if name in columns), None)
    if not required.issubset(columns) or observed_name is None or volume_name is None:
        return {}

    observed_at = table.c[observed_name]
    since = datetime.now(timezone.utc) - timedelta(days=max(1, min(int(lookback_days or 30), 365)))
    rows = db.execute(
        select(table)
        .where(func.upper(table.c.symbol).in_(symbols))
        .where(observed_at >= since)
        .order_by(func.upper(table.c.symbol), observed_at.desc())
    ).mappings().all()
    if not rows:
        return {}

    grouped: dict[str, list[OptionsFlowObservation]] = defaultdict(list)
    source_by_symbol: dict[str, str | None] = {}
    for row in rows:
        symbol = normalize_symbol(row.get("symbol"))
        if not symbol:
            continue
        contract_type = str(row.get("contract_type") or "").strip().lower()
        if contract_type not in {"call", "put"}:
            continue
        premium = _non_negative_float(row.get("premium"))
        volume = _positive_int(row.get(volume_name))
        if premium is None or volume is None:
            continue
        grouped[symbol].append(
            OptionsFlowObservation(
                contract_type=contract_type,  # type: ignore[arg-type]
                premium=premium,
                contract_volume=volume,
                observed_at=_as_utc_datetime(row.get(observed_name)),
            )
        )
        source_by_symbol.setdefault(symbol, _options_source_name(row.get("source")))

    results: dict[str, dict[str, Any]] = {}
    for symbol in symbols:
        observations = grouped.get(symbol, [])
        if not observations:
            results[symbol] = _unavailable_options_flow_overlay(symbol)
            continue
        summary = summarize_options_flow(
            symbol,
            observations,
            lookback_days=lookback_days,
            provider=source_by_symbol.get(symbol) or "options_flow_events",
        )
        results[symbol] = _options_overlay_from_canonical_summary(summary)
    return results


def _options_overlay_from_canonical_summary(summary: dict[str, Any]) -> dict[str, Any]:
    state = str(summary.get("direction") or summary.get("state") or "neutral").strip().lower()
    direction = state if state in {"bullish", "bearish", "mixed"} else "neutral"
    status = str(summary.get("status") or "ok").strip().lower()
    return {
        "active": summary.get("active") is True or summary.get("is_active") is True,
        "score": _positive_int(summary.get("score")),
        "direction": direction,
        "intensity": _intensity_value(summary.get("intensity")),
        "call_put_premium_ratio": _ratio_value(summary.get("call_put_premium_ratio")),
        "total_premium": _non_negative_float(summary.get("total_premium")),
        "latest_flow_date": _string_date(summary.get("latest_flow_date")),
        "source": _options_source_name(summary.get("source") or summary.get("provider")),
        "status": "unavailable" if status == "unavailable" else "ok",
    }


def _not_configured_institutional_summary() -> dict[str, Any]:
    return {
        "active": False,
        "direction": "neutral",
        "net_activity": None,
        "institution_count": None,
        "total_value": None,
        "latest_activity_date": None,
        "source": None,
        "status": "not_configured",
    }


def _institutional_direction(net_activity: float, positive_count: int, negative_count: int) -> str:
    if positive_count > 0 and negative_count > 0:
        sided_total = positive_count + negative_count
        if sided_total > 0 and abs(positive_count - negative_count) / sided_total < 0.34:
            return "mixed"
    if net_activity > 0:
        return "bullish"
    if net_activity < 0:
        return "bearish"
    if positive_count > 0 and negative_count > 0:
        return "mixed"
    return "neutral"


def _institutional_source_name(value: Any) -> str | None:
    source = str(value or "").strip().lower()
    if "intrinio" in source:
        return "intrinio"
    if source:
        return "fmp"
    return None


def _options_source_name(value: Any) -> str | None:
    source = str(value or "").strip().lower()
    if source in {"massive", "polygon", "intrinio"}:
        return source
    if "massive" in source:
        return "massive"
    if "polygon" in source:
        return "polygon"
    if "intrinio" in source:
        return "intrinio"
    return None


def _options_direction_value(value: Any) -> str:
    direction = str(value or "").strip().lower()
    if direction in {"bullish", "bearish", "mixed"}:
        return direction
    return "neutral"


def _intensity_value(value: Any) -> str | None:
    intensity = str(value or "").strip().lower()
    if intensity in {"low", "medium", "high"}:
        return intensity
    return None


def _ratio_value(value: Any) -> float | None:
    parsed = _non_negative_float(value)
    return round(parsed, 2) if parsed is not None else None


def _invert_ratio(value: float | None) -> float | None:
    if value is None or value == 0:
        return None
    return round(1 / value, 2)


def _string_date(value: Any) -> str | None:
    parsed = _parse_date(value)
    return parsed.isoformat() if parsed else None


def _as_utc_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    parsed = _parse_date(value)
    if parsed is None:
        return None
    return datetime(parsed.year, parsed.month, parsed.day, tzinfo=timezone.utc)


def _coerce_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "active", "ok"}
    return False


def _positive_int(value: Any) -> int | None:
    try:
        parsed = int(round(float(value)))
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _non_negative_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not isfinite(parsed) or parsed < 0:
        return None
    return parsed
