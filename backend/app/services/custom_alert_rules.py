"""Structured watchlist alert rules evaluated from Walnut's persisted data.

This module deliberately has no provider calls.  The page only reads definitions;
the monitoring job evaluates active rules against cached prices, confirmation
snapshots, and durable activity events.
"""
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import (
    ConfirmationMonitoringSnapshot,
    Event,
    FundamentalsCache,
    MonitoringAlert,
    PriceCache,
    QuoteCache,
    Security,
    UserAccount,
    Watchlist,
    WatchlistAlertRule,
    WatchlistAlertRuleState,
    WatchlistAlertRuleTrigger,
    WatchlistItem,
)
from app.services.technical_indicators import _ema, _rsi
from app.services.price_alert_reference import daily_price_observation, selected_current_price_observation
from app.clients.massive_stocks import selected as massive_stocks_selected

logger = logging.getLogger(__name__)

MAX_CONDITIONS = 10
SCOPE_TYPES = {"any_watchlist_ticker", "specific_ticker", "watchlist_aggregate"}
MATCH_TYPES = {"all", "any"}
DELIVERIES = {"immediate", "daily", "both"}
WINDOW_UNITS = {"hour", "day", "month"}
DEFAULT_INTRADAY_PRICE_MOVE_ALERT_NAMES = {"5% Price Increase", "5% Price Decrease"}
PRICE_QUOTE_FRESHNESS = timedelta(minutes=30)
FUNDAMENTAL_METRICS = frozenset({"revenue_growth", "eps_growth", "trailing_pe", "forward_pe",
    "ev_to_ebitda", "roe", "operating_margin", "net_debt_to_ebitda", "debt_to_equity", "current_ratio"})


def _fundamentals_row(db: Session, ticker: str) -> FundamentalsCache | None:
    from app.services.fundamentals_cache import cached_fundamentals_by_symbol
    return cached_fundamentals_by_symbol(db, [ticker]).get(ticker)


def _fundamental_basis(row: FundamentalsCache | None, metrics: set[str]) -> dict[str, Any]:
    """Stable calculation identity, excluding dates, numbers and document hashes."""
    if row is None:
        return {}
    evidence = _loads(row.source_evidence_json, {})
    evidence = evidence if isinstance(evidence, dict) else {}
    supplement = evidence.get("supplement")
    supplement = supplement if isinstance(supplement, dict) else {}
    used = supplement.get("used_fields")
    used = used if isinstance(used, list) else []
    fields = supplement.get("fields")
    fields = fields if isinstance(fields, dict) else {}
    calculations = evidence.get("calculations")
    calculations = calculations if isinstance(calculations, dict) else {}
    result = {}
    for metric in sorted(metrics):
        identity = {"provider": row.provider, "methodology": evidence.get("methodology")}
        if metric in {"revenue_growth", "operating_margin"}:
            identity["revenue_basis"] = evidence.get("revenue_basis")
        if metric == 'operating_margin':
            source = evidence.get('inline_filing_supplement')
            history = source.get('operating_statement_history') if isinstance(source, dict) else None
            if isinstance(history, dict):
                bridges = {(r.get('expense_bridge') or {}).get('methodology')
                           for r in history.get('rows', []) if isinstance(r, dict) and isinstance(r.get('expense_bridge'), dict)}
                bridges = {b for b in bridges if isinstance(b, str)}
                if bridges:
                    identity['operating_measurement'] = sorted(bridges)
                if history.get('methodology') == 'sec_primary_operating_history_v1':
                    identity['operating_measurement'] = ['sec_primary_operating_history_v1']
        if metric == 'roe':
            source = evidence.get('inline_filing_supplement')
            equity = source.get('common_equity_reconciliation') if isinstance(source, dict) else None
            if isinstance(equity, dict):
                identity['equity_measurement'] = equity.get('methodology')
        if metric == 'net_debt_to_ebitda' and isinstance(evidence.get('net_debt_policy'), dict):
            identity['net_debt_policy'] = {key: evidence['net_debt_policy'].get(key)
                for key in ('version', 'formula', 'lease_policy')}
            if evidence['net_debt_policy'].get('debt_measurement'):
                identity['net_debt_policy']['debt_measurement'] = evidence['net_debt_policy']['debt_measurement']
        if metric in used:
            field = fields.get(metric)
            field = field if isinstance(field, dict) else {}
            identity["supplement"] = {key: field.get(key) for key in
                ("source", "path", "basis", "unit", "scale", "source_symbol", "identity_basis")}
            identity["supplement_version"] = supplement.get("version")
        else:
            identity["calculation"] = calculations.get(metric)
        result[metric] = identity
    return result


# This registry is the server-side source of truth.  It describes only metrics
# that are backed by persisted Walnut data today, so the UI never promises data
# that cannot be evaluated without an expensive synchronous provider request.
METRIC_REGISTRY: dict[str, dict[str, Any]] = {
    "price": {"label": "Price", "category": "Price & Volume", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True},
    "price_change_pct": {"label": "Price % change", "category": "Price & Volume", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "increases_by", "decreases_by"], "requires_window": True},
    "volume": {"label": "Volume", "category": "Price & Volume", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "relative_volume": {"label": "Relative volume", "category": "Price & Volume", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "market_cap": {"label": "Market cap", "category": "Price & Volume", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "rsi": {"label": "RSI", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "params": {"period": {"default": 14, "min": 2, "max": 100}}},
    "sma": {"label": "SMA", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True, "params": {"period": {"default": 20, "min": 2, "max": 400}}},
    "ema": {"label": "EMA", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True, "params": {"period": {"default": 20, "min": 2, "max": 400}}},
    "macd": {"label": "MACD", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True},
    "macd_signal": {"label": "MACD signal", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True},
    "vwap": {"label": "VWAP", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "metric_comparison": True, "params": {"period": {"default": 20, "min": 2, "max": 252}}},
    "bollinger_upper": {"label": "Bollinger upper band", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "params": {"period": {"default": 20, "min": 2, "max": 252}}},
    "bollinger_lower": {"label": "Bollinger lower band", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"], "params": {"period": {"default": 20, "min": 2, "max": 252}}},
    "week_52_high": {"label": "52-week high", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"]},
    "week_52_low": {"label": "52-week low", "category": "Technical", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"]},
    "revenue_growth": {"label": "Revenue growth", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "eps_growth": {"label": "EPS growth", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "trailing_pe": {"label": "P/E", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "forward_pe": {"label": "Forward P/E", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "ev_to_ebitda": {"label": "EV / EBITDA", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "roe": {"label": "ROE", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "operating_margin": {"label": "Operating margin", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "net_debt_to_ebitda": {"label": "Net debt / EBITDA", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "debt_to_equity": {"label": "Debt-to-equity", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "current_ratio": {"label": "Current ratio", "category": "Fundamentals", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte"]},
    "confirmation_score": {"label": "Confirmation Score", "category": "Walnut", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"]},
    "bullish_state": {"label": "Bullish state", "category": "Walnut", "kind": "boolean", "operators": ["is_true", "is_false"]},
    "bearish_state": {"label": "Bearish state", "category": "Walnut", "kind": "boolean", "operators": ["is_true", "is_false"]},
    "cross_source_count": {"label": "Cross-source confirmation count", "category": "Walnut", "kind": "numeric", "operators": ["gt", "gte", "lt", "lte", "crosses_above", "crosses_below"]},
    "congress_purchase_count": {"label": "Congress purchase count", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "congress_sale_count": {"label": "Congress sale count", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "congress_unique_buyers": {"label": "Unique Congress purchasers", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "congress_unique_sellers": {"label": "Unique Congress sellers", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "congress_purchase_value": {"label": "Congress purchase value", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "congress_sale_value": {"label": "Congress sale value", "category": "Congress", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_purchase_count": {"label": "Insider purchase count", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_sale_count": {"label": "Insider sale count", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_unique_buyers": {"label": "Unique insider purchasers", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_unique_sellers": {"label": "Unique insider sellers", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_purchase_value": {"label": "Insider purchase value", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "insider_sale_value": {"label": "Insider sale value", "category": "Insiders", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "government_contract_count": {"label": "Government contract count", "category": "Government Contracts", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
    "government_contract_value": {"label": "Government contract value", "category": "Government Contracts", "kind": "event", "operators": ["gte", "gt"], "requires_window": True},
}


def metric_registry_payload() -> list[dict[str, Any]]:
    return [{"key": key, **value} for key, value in METRIC_REGISTRY.items()]


def _window_delta(value: Any) -> timedelta:
    if not isinstance(value, dict):
        raise ValueError("This metric requires a time window.")
    amount = value.get("value")
    unit = str(value.get("unit") or "").lower()
    if not isinstance(amount, int) or amount < 1 or amount > 365 or unit not in WINDOW_UNITS:
        raise ValueError("Time windows must use 1–365 hours, days, or months.")
    return timedelta(hours=amount if unit == "hour" else amount * (24 if unit == "day" else 24 * 30))


def _condition_metric_key(condition: dict[str, Any], key: str = "metric") -> str:
    value = str(condition.get(key) or "").strip().lower()
    if value not in METRIC_REGISTRY:
        raise ValueError("Choose a supported metric.")
    return value


def validate_conditions(conditions: Any) -> list[dict[str, Any]]:
    if not isinstance(conditions, list) or not conditions or len(conditions) > MAX_CONDITIONS:
        raise ValueError(f"A custom alert needs between 1 and {MAX_CONDITIONS} conditions.")
    normalized: list[dict[str, Any]] = []
    for raw in conditions:
        if not isinstance(raw, dict):
            raise ValueError("Each condition must be a structured object.")
        metric = _condition_metric_key(raw)
        registry = METRIC_REGISTRY[metric]
        operator = str(raw.get("operator") or "").strip().lower()
        if operator not in registry["operators"]:
            raise ValueError(f"{registry['label']} does not support that operator.")
        comparison_type = str(raw.get("comparison_type") or "value").strip().lower()
        if comparison_type not in {"value", "metric", "none"}:
            raise ValueError("Comparison type must be value, metric, or none.")
        if registry["kind"] == "boolean":
            if comparison_type != "none":
                raise ValueError(f"{registry['label']} does not take a comparison value.")
            comparison_metric = None
            value = None
        elif comparison_type == "none":
            raise ValueError("Only state metrics may omit a comparison value.")
        elif comparison_type == "metric":
            if not registry.get("metric_comparison"):
                raise ValueError(f"{registry['label']} cannot be compared with another metric.")
            comparison_metric = _condition_metric_key(raw, "comparison_metric")
            if METRIC_REGISTRY[comparison_metric]["kind"] != "numeric":
                raise ValueError("A metric comparison must use a numeric metric.")
        else:
            comparison_metric = None
            value = raw.get("comparison_value")
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise ValueError("Enter a numeric comparison value.")
            if operator in {"increases_by", "decreases_by"} and not 0 < float(value) <= 1000:
                raise ValueError("Percentage changes must be greater than 0 and at most 1000%.")
        params = raw.get("metric_params") if isinstance(raw.get("metric_params"), dict) else {}
        param_spec = registry.get("params") or {}
        clean_params: dict[str, int] = {}
        for key, spec in param_spec.items():
            raw_param = params.get(key, spec["default"])
            if not isinstance(raw_param, int) or not spec["min"] <= raw_param <= spec["max"]:
                raise ValueError(f"{registry['label']} {key} must be between {spec['min']} and {spec['max']}.")
            clean_params[key] = raw_param
        window = raw.get("time_window")
        if registry.get("requires_window"):
            _window_delta(window)
        elif window is not None:
            _window_delta(window)
        normalized.append({
            "metric": metric,
            "metric_params": clean_params,
            "operator": operator,
            "comparison_type": comparison_type,
            "comparison_value": None if comparison_type in {"metric", "none"} else float(raw["comparison_value"]),
            "comparison_metric": comparison_metric,
            "comparison_metric_params": raw.get("comparison_metric_params") if isinstance(raw.get("comparison_metric_params"), dict) else {},
            "time_window": window if window is not None else None,
        })
    return normalized


def default_intraday_price_move_alerts() -> tuple[tuple[str, list[dict[str, Any]]], ...]:
    """The two existing immediate price-move rules applied to each watchlist."""
    return (
        ("5% Price Increase", validate_conditions([{
            "metric": "price_change_pct",
            "operator": "increases_by",
            "comparison_type": "value",
            "comparison_value": 5,
            "time_window": {"value": 1, "unit": "day"},
        }])),
        ("5% Price Decrease", validate_conditions([{
            "metric": "price_change_pct",
            "operator": "decreases_by",
            "comparison_type": "value",
            "comparison_value": 5,
            "time_window": {"value": 1, "unit": "day"},
        }])),
    )


def is_default_intraday_price_move_alert(rule: WatchlistAlertRule) -> bool:
    """Identify the built-in rule so non-Pro users receive only this default."""
    return any(rule.name == name and is_intraday_five_percent_price_move_alert(rule, conditions) for name, conditions in default_intraday_price_move_alerts())


def is_intraday_five_percent_price_move_alert(rule: WatchlistAlertRule, conditions: list[dict[str, Any]]) -> bool:
    """Recognize an equivalent configured rule to avoid duplicate defaults."""
    if rule.scope_type != "any_watchlist_ticker" or rule.match_type != "all" or rule.delivery != "immediate":
        return False
    return _loads(rule.conditions_json, []) == conditions


def ensure_default_intraday_price_move_alert(db: Session, *, user_id: int, watchlist_id: int) -> int:
    """Add missing defaults while leaving equivalent rules unchanged."""
    existing = db.execute(
        select(WatchlistAlertRule).where(
            WatchlistAlertRule.user_id == user_id,
            WatchlistAlertRule.watchlist_id == watchlist_id,
        )
    ).scalars().all()
    added = 0
    for name, conditions in default_intraday_price_move_alerts():
        if any(is_intraday_five_percent_price_move_alert(rule, conditions) for rule in existing):
            continue
        db.add(
            WatchlistAlertRule(
                user_id=user_id,
                watchlist_id=watchlist_id,
                name=name,
                enabled=True,
                scope_type="any_watchlist_ticker",
                match_type="all",
                conditions_json=json.dumps(conditions),
                delivery="immediate",
            )
        )
        added += 1
    return added


def format_condition(condition: dict[str, Any]) -> str:
    metric = str(condition.get("metric") or "").lower()
    label = METRIC_REGISTRY.get(metric, {}).get("label", metric.replace("_", " ").title())
    params = condition.get("metric_params") if isinstance(condition.get("metric_params"), dict) else {}
    if "period" in params:
        label = f"{label} ({params['period']})"
    operators = {"gt": ">", "gte": "≥", "lt": "<", "lte": "≤", "crosses_above": "crosses above", "crosses_below": "crosses below", "increases_by": "increases by", "decreases_by": "decreases by"}
    operator = operators.get(str(condition.get("operator") or ""), str(condition.get("operator") or "").replace("_", " "))
    if condition.get("comparison_type") == "none":
        target = "true" if condition.get("operator") == "is_true" else "false"
    elif condition.get("comparison_type") == "metric":
        other = str(condition.get("comparison_metric") or "").lower()
        target = METRIC_REGISTRY.get(other, {}).get("label", other.replace("_", " ").title())
        other_params = condition.get("comparison_metric_params") if isinstance(condition.get("comparison_metric_params"), dict) else {}
        if "period" in other_params:
            target = f"{target} ({other_params['period']})"
    else:
        value = condition.get("comparison_value")
        target = f"{value:g}" if isinstance(value, (int, float)) else "—"
        if str(condition.get("operator")) in {"increases_by", "decreases_by"}:
            target += "%"
    text = f"{label} {operator} {target}"
    window = condition.get("time_window")
    if isinstance(window, dict):
        amount = window.get("value")
        unit = str(window.get("unit") or "day").lower()
        text += f" {'over' if metric == 'price_change_pct' else 'within'} {amount} {unit}{'' if amount == 1 else 's'}"
    return text


def format_rule_summary(rule: WatchlistAlertRule | dict[str, Any]) -> str:
    conditions = _loads(rule.conditions_json if isinstance(rule, WatchlistAlertRule) else rule.get("conditions", []), [])
    match_type = rule.match_type if isinstance(rule, WatchlistAlertRule) else rule.get("match_type", "all")
    separator = " AND " if str(match_type).lower() == "all" else " OR "
    return separator.join(format_condition(item) for item in conditions if isinstance(item, dict)) or "Custom condition"


def rule_payload(rule: WatchlistAlertRule) -> dict[str, Any]:
    conditions = _loads(rule.conditions_json, [])
    return {
        "id": rule.id, "name": rule.name, "enabled": rule.enabled, "scope": {"type": rule.scope_type, "ticker": rule.scope_ticker},
        "match_type": rule.match_type, "conditions": conditions, "delivery": rule.delivery,
        "summary": format_rule_summary(rule), "last_triggered_at": rule.last_triggered_at, "last_triggered_ticker": rule.last_triggered_ticker,
        "created_at": rule.created_at, "updated_at": rule.updated_at,
    }


def _loads(value: Any, default: Any) -> Any:
    try:
        parsed = json.loads(value) if isinstance(value, str) else value
        return parsed if isinstance(parsed, type(default)) else default
    except (TypeError, ValueError):
        return default


def _price_rows(db: Session, ticker: str) -> list[PriceCache]:
    return db.execute(select(PriceCache).where(func.upper(PriceCache.symbol) == ticker).order_by(PriceCache.date.asc())).scalars().all()


def _metric_value(db: Session, ticker: str, condition: dict[str, Any], now: datetime) -> tuple[float | None, list[int]]:
    metric = condition["metric"]
    if metric == "price_change_pct" and condition.get("time_window") == {"value": 1, "unit": "day"}:
        return daily_price_observation(db, ticker, now)["change_pct"], []
    if metric == "price" and massive_stocks_selected():
        return selected_current_price_observation(db, ticker, now)["current_price"], []
    price_metrics = {"price", "price_change_pct", "volume", "relative_volume", "rsi", "sma", "ema", "macd", "macd_signal", "vwap", "bollinger_upper", "bollinger_lower", "week_52_high", "week_52_low"}
    rows = _price_rows(db, ticker) if metric in price_metrics else []
    closes = [float(row.adjusted_close or row.close) for row in rows if (row.adjusted_close or row.close) is not None]
    if metric == "price":
        quote = db.get(QuoteCache, ticker)
        current = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
        session = current.astimezone(ZoneInfo("America/New_York")).date()
        asof = quote.asof_ts if quote is not None else None
        if isinstance(asof, datetime) and asof.tzinfo is None:
            asof = asof.replace(tzinfo=timezone.utc)
        if (quote is not None and quote.price is not None and isinstance(asof, datetime)
                and current - PRICE_QUOTE_FRESHNESS <= asof <= current
                and asof.astimezone(ZoneInfo("America/New_York")).date() == session):
            return float(quote.price), []
        # A historical quote or prior-session close is not a current threshold
        # observation. Missing data leaves durable alert state unchanged.
        today = next((row for row in reversed(rows) if row.date == session.isoformat()), None)
        return (float(today.adjusted_close or today.close) if today is not None
                and (today.adjusted_close or today.close) is not None else None), []
    if metric == "price_change_pct":
        delta = _window_delta(condition["time_window"])
        # Daily price moves follow the exchange's date, not UTC midnight.
        market_now = now.astimezone(ZoneInfo("America/New_York"))
        cutoff = (market_now - delta).date().isoformat()
        prior = next((float(row.adjusted_close or row.close) for row in reversed(rows) if row.date <= cutoff and (row.adjusted_close or row.close) is not None), None)
        quote = db.get(QuoteCache, ticker)
        quote_asof = quote.asof_ts if quote is not None else None
        if isinstance(quote_asof, datetime) and quote_asof.tzinfo is None:
            quote_asof = quote_asof.replace(tzinfo=timezone.utc)
        fresh_quote = bool(
            quote is not None
            and quote.price is not None
            and isinstance(quote_asof, datetime)
            and now - PRICE_QUOTE_FRESHNESS <= quote_asof <= now
            and quote_asof.astimezone(ZoneInfo("America/New_York")).date() == market_now.date()
        )
        if fresh_quote:
            current = float(quote.price)
        else:
            # Daily bars are a valid fallback only when a newer bar exists
            # than the comparison point. Reusing the prior close as both
            # values turns every live 1-day move into 0%.
            current = next(
                (
                    float(row.adjusted_close or row.close)
                    for row in reversed(rows)
                    if cutoff < row.date <= market_now.date().isoformat()
                    and (row.adjusted_close or row.close) is not None
                ),
                None,
            )
        return (((current - prior) / prior * 100) if prior and current is not None else None, [])
    if metric == "volume": return (float(rows[-1].volume) if rows and rows[-1].volume is not None else None, [])
    if metric == "relative_volume":
        values = [float(row.volume) for row in rows if row.volume is not None]
        return ((values[-1] / (sum(values[-21:-1]) / len(values[-21:-1]))) if len(values) > 2 and sum(values[-21:-1]) else None, [])
    if metric == "market_cap":
        quote = db.get(QuoteCache, ticker)
        return (float(quote.market_cap) if quote and quote.market_cap is not None else None, [])
    if metric == "rsi": return (_rsi(closes, int(condition.get("metric_params", {}).get("period", 14))), [])
    if metric in {"sma", "ema"}:
        period = int(condition.get("metric_params", {}).get("period", 20))
        if len(closes) < period: return (None, [])
        return ((sum(closes[-period:]) / period) if metric == "sma" else _ema(closes, period)[-1], [])
    if metric in {"macd", "macd_signal"}:
        if len(closes) < 35: return (None, [])
        line = [short - long for short, long in zip(_ema(closes, 12), _ema(closes, 26))]
        return ((line[-1] if metric == "macd" else _ema(line, 9)[-1]), [])
    if metric == "vwap":
        period = int(condition.get("metric_params", {}).get("period", 20))
        sample = [(float(row.adjusted_close or row.close), float(row.volume)) for row in rows[-period:] if (row.adjusted_close or row.close) is not None and row.volume]
        total_volume = sum(volume for _, volume in sample)
        return (sum(close * volume for close, volume in sample) / total_volume if total_volume else None, [])
    if metric in {"bollinger_upper", "bollinger_lower"}:
        period = int(condition.get("metric_params", {}).get("period", 20))
        sample = closes[-period:]
        if len(sample) < period:
            return None, []
        average = sum(sample) / period
        deviation = (sum((value - average) ** 2 for value in sample) / period) ** 0.5
        return average + (2 * deviation if metric == "bollinger_upper" else -2 * deviation), []
    if metric == "week_52_high":
        return (max(closes[-252:]) if closes else None, [])
    if metric == "week_52_low":
        return (min(closes[-252:]) if closes else None, [])
    if metric in FUNDAMENTAL_METRICS:
        fundamentals = _fundamentals_row(db, ticker)
        raw = getattr(fundamentals, metric, None) if fundamentals is not None else None
        return (float(raw) if raw is not None else None, [])
    if metric in {"confirmation_score", "cross_source_count", "bullish_state", "bearish_state"}:
        snapshot = db.execute(select(ConfirmationMonitoringSnapshot).where(ConfirmationMonitoringSnapshot.ticker == ticker).order_by(ConfirmationMonitoringSnapshot.observed_at.desc()).limit(1)).scalar_one_or_none()
        if snapshot is None:
            return None, []
        if metric == "confirmation_score":
            return float(snapshot.score), []
        if metric == "cross_source_count":
            return float(snapshot.source_count), []
        return float(str(snapshot.direction).lower() == ("bullish" if metric == "bullish_state" else "bearish")), []
    return _event_metric_value(db, ticker, condition, now)


def _event_metric_value(db: Session, ticker: str, condition: dict[str, Any], now: datetime) -> tuple[float | None, list[int]]:
    metric = condition["metric"]
    since = now - _window_delta(condition["time_window"])
    event_type = "congress" if metric.startswith("congress_") else "insider" if metric.startswith("insider_") else "government_contract"
    rows = db.execute(select(Event).where(func.upper(Event.symbol) == ticker).where(Event.event_type.like(f"{event_type}%")).where(func.coalesce(Event.event_date, Event.ts) >= since)).scalars().all()
    if event_type != "government_contract":
        is_purchase = "purchase" in metric or "buyers" in metric
        rows = [
            row
            for row in rows
            if (
                "purchase" in str(getattr(row, "trade_type", None) or getattr(row, "transaction_type", None) or "").lower()
                or "buy" in str(getattr(row, "trade_type", None) or getattr(row, "transaction_type", None) or "").lower()
            )
            == is_purchase
        ]
    ids = [int(row.id) for row in rows if row.id is not None]
    if "unique" in metric:
        people = {str(row.member_bioguide_id or row.member_name or row.id) for row in rows}
        return float(len(people)), ids
    if metric.endswith("_value"):
        return float(sum(float(row.amount_max or row.amount_min or 0) for row in rows)), ids
    return float(len(rows)), ids


def _compare(value: float | None, target: float | None, operator: str, previous_value: float | None) -> bool:
    if value is None: return False
    if operator == "is_true": return bool(value)
    if operator == "is_false": return not bool(value)
    if target is None: return False
    if operator == "gt": return value > target
    if operator == "gte": return value >= target
    if operator == "lt": return value < target
    if operator == "lte": return value <= target
    if operator == "increases_by": return value >= target
    if operator == "decreases_by": return value <= -abs(target)
    if operator == "crosses_above": return previous_value is not None and previous_value < target <= value
    if operator == "crosses_below": return previous_value is not None and previous_value > target >= value
    return False


@dataclass(frozen=True)
class Evaluation:
    matched: bool
    condition_results: list[dict[str, Any]]
    values: dict[str, Any]
    dedupe_key: str


def evaluate_rule(db: Session, rule: WatchlistAlertRule, ticker: str, state: WatchlistAlertRuleState | None, now: datetime) -> Evaluation:
    conditions = _loads(rule.conditions_json, [])
    old_values = _loads(state.values_json, {}) if state else {}
    results: list[dict[str, Any]] = []
    fingerprints: list[str] = []
    values: dict[str, Any] = {}
    price_metric = any(c.get("metric") == "price" or (
        c.get("comparison_type") == "metric" and c.get("comparison_metric") == "price") for c in conditions)
    price_observation = selected_current_price_observation(db, ticker, now) if price_metric and massive_stocks_selected() else None
    if price_metric and (price_observation is not None or "__price_basis" in old_values):
        values["__price_basis"] = "massive_stock_price_v1" if price_observation is not None else "fmp_legacy_price_v1"
        if price_observation is not None:
            values["__price_observation"] = price_observation
        if old_values.get("__price_basis") != values["__price_basis"]:
            old_values = {}
    financial_metrics = {metric for condition in conditions
        for metric in (condition.get("metric"), condition.get("comparison_metric")
            if condition.get("comparison_type") == "metric" else None)
        if metric in FUNDAMENTAL_METRICS}
    fundamentals = _fundamentals_row(db, ticker) if financial_metrics else None
    if financial_metrics:
        values["__fundamental_basis"] = _fundamental_basis(fundamentals, financial_metrics)
        if old_values.get("__fundamental_basis") != values["__fundamental_basis"]:
            old_values = {}

    def read_metric(condition):
        # Read value and provenance from the same cached row, once per rule.
        if condition.get("metric") == "price" and price_observation is not None:
            return price_observation["current_price"], []
        if condition.get("metric") in FUNDAMENTAL_METRICS:
            raw = getattr(fundamentals, condition["metric"], None)
            return (float(raw) if raw is not None else None), []
        return _metric_value(db, ticker, condition, now)

    if any(c.get("metric") in {"confirmation_score", "cross_source_count", "bullish_state", "bearish_state"} or c.get("comparison_metric") in {"confirmation_score", "cross_source_count", "bullish_state", "bearish_state"} for c in conditions):
        from app.services.confirmation_score import CONFIRMATION_CLASSIFICATION_VERSION
        values["__confirmation_version"] = CONFIRMATION_CLASSIFICATION_VERSION
        if old_values.get("__confirmation_version") != CONFIRMATION_CLASSIFICATION_VERSION:
            old_values = {}
    for index, condition in enumerate(conditions):
        value, event_ids = read_metric(condition)
        target: float | None
        if condition["comparison_type"] == "metric":
            target, _ = read_metric({"metric": condition["comparison_metric"], "metric_params": condition.get("comparison_metric_params") or {}, "time_window": condition.get("time_window")})
        elif condition["comparison_type"] == "none":
            target = None
        else:
            target = condition.get("comparison_value")
        previous = old_values.get(str(index)) if isinstance(old_values.get(str(index)), (int, float)) else None
        matched = _compare(value, target, condition["operator"], previous)
        # For ordinary thresholds the durable condition state, rather than the
        # raw prior metric, controls re-arming.  Crossing operators use both.
        if condition["operator"] in {"crosses_above", "crosses_below"}:
            matched = _compare(value, target, condition["operator"], previous)
        results.append({"condition": format_condition(condition), "matched": matched, "value": value, "target": target, "event_ids": event_ids})
        values[str(index)] = value
        fingerprints.extend(str(event_id) for event_id in event_ids)
    matched = all(item["matched"] for item in results) if rule.match_type == "all" else any(item["matched"] for item in results)
    # Activity rules dedupe on their durable event identities. Threshold and
    # crossing rules are already protected by their false -> true state, so a
    # fresh transition must receive a fresh identity after it has re-armed.
    fingerprint = "|".join(sorted(fingerprints)) if fingerprints else f"transition:{now.isoformat()}:{'|'.join(f'{item['value']}:{item['target']}' for item in results)}"
    if _is_daily_price_rule(conditions):
        fingerprint = f"price-session:{now.astimezone(ZoneInfo('America/New_York')).date()}:{rule.conditions_json}"
    return Evaluation(matched=matched, condition_results=results, values=values, dedupe_key=hashlib.sha256(f"{rule.id}:{ticker}:{fingerprint}".encode()).hexdigest()[:40])


def _is_daily_price_rule(conditions: list[dict[str, Any]]) -> bool:
    return bool(conditions) and all(
        item.get("metric") == "price_change_pct"
        and item.get("time_window") == {"value": 1, "unit": "day"}
        for item in conditions
    )


def _watchlist_tickers(db: Session, watchlist_id: int) -> list[str]:
    return sorted({str(symbol).upper() for symbol in db.execute(select(Security.symbol).join(WatchlistItem, WatchlistItem.security_id == Security.id).where(WatchlistItem.watchlist_id == watchlist_id, WatchlistItem.target_type == "ticker")).scalars().all() if symbol})


def evaluate_watchlist_custom_alerts(
    db: Session,
    *,
    user_id: int,
    watchlist_id: int,
    now: datetime | None = None,
    rule_names: set[str] | None = None,
    daily_price_only: bool = False,
    include_absolute_price_rules: bool = False,
) -> dict[str, int]:
    current = now or datetime.now(timezone.utc)
    rules_query = select(WatchlistAlertRule).where(
        WatchlistAlertRule.user_id == user_id,
        WatchlistAlertRule.watchlist_id == watchlist_id,
        WatchlistAlertRule.enabled.is_(True),
    )
    if rule_names is not None:
        rules_query = rules_query.where(WatchlistAlertRule.name.in_(rule_names))
    # Serialize competing evaluators before reading per-ticker state.
    rules = db.execute(rules_query.order_by(WatchlistAlertRule.id).with_for_update()).scalars().all()
    tickers = _watchlist_tickers(db, watchlist_id)
    states = {(state.rule_id, state.ticker): state for state in db.execute(select(WatchlistAlertRuleState).where(WatchlistAlertRuleState.rule_id.in_([rule.id for rule in rules] or [-1]))).scalars().all()}
    evaluated = triggered = initialized = unavailable = 0
    for rule in rules:
        conditions = _loads(rule.conditions_json, [])
        daily_price_rule = _is_daily_price_rule(conditions)
        absolute_price_rule = bool(conditions) and all(
            item.get("metric") == "price" and item.get("comparison_type") == "value"
            for item in conditions)
        if daily_price_only and not daily_price_rule and not (include_absolute_price_rules and absolute_price_rule):
            continue
        scoped = [rule.scope_ticker.upper()] if rule.scope_type == "specific_ticker" and rule.scope_ticker else tickers
        for ticker in scoped:
            if ticker not in tickers: continue
            state = states.get((rule.id, ticker))
            result = evaluate_rule(db, rule, ticker, state, current)
            evaluated += 1
            # Missing observations are unknown, not a reset below threshold.
            # Retain the last valid state until prices become available again.
            if not result.matched and any(item["value"] is None or (
                    condition.get("comparison_type") == "metric" and item["target"] is None)
                    for item, condition in zip(result.condition_results, conditions)):
                unavailable += 1
                continue
            # A missing or stale state is a fresh baseline, not a historical
            # transition. This also prevents a Pro re-upgrade from replaying
            # alerts that could have occurred while evaluation was suspended.
            last_evaluated_at = state.last_evaluated_at if state is not None else None
            if last_evaluated_at is not None and last_evaluated_at.tzinfo is None:
                last_evaluated_at = last_evaluated_at.replace(tzinfo=timezone.utc)
            version_changed = bool(result.values.get("__confirmation_version") and result.values["__confirmation_version"] != (_loads(state.values_json, {}) if state else {}).get("__confirmation_version"))
            basis_changed = ("__fundamental_basis" in result.values and
                result.values["__fundamental_basis"] != (_loads(state.values_json, {}) if state else {}).get("__fundamental_basis"))
            price_basis_changed = ("__price_basis" in result.values and
                result.values["__price_basis"] != (_loads(state.values_json, {}) if state else {}).get("__price_basis"))
            if not daily_price_rule and (state is None or version_changed or basis_changed or price_basis_changed or (last_evaluated_at is not None and last_evaluated_at < current - timedelta(hours=2))):
                if state is None:
                    db.add(WatchlistAlertRuleState(rule_id=rule.id, ticker=ticker, previous_result=result.matched, current_result=result.matched, last_evaluated_at=current, values_json=json.dumps(result.values)))
                else:
                    state.previous_result = result.matched
                    state.current_result = result.matched
                    state.last_evaluated_at = current
                    state.values_json = json.dumps(result.values)
                initialized += 1
                continue
            if state is None:
                state = WatchlistAlertRuleState(rule_id=rule.id, ticker=ticker, current_result=False, previous_result=False)
                db.add(state)
            # A daily move is eligible on its first qualifying observation,
            # including gap opens and recovery after downtime. Durable session
            # triggers below enforce once-per-day, not a fragile false->true edge.
            should_trigger = result.matched and (daily_price_rule or not state.current_result)
            state.previous_result, state.current_result, state.last_evaluated_at, state.values_json = state.current_result, result.matched, current, json.dumps(result.values)
            if not should_trigger:
                continue
            if daily_price_rule:
                session_tz = ZoneInfo("America/New_York")
                session_start = current.astimezone(session_tz).replace(hour=0, minute=0, second=0, microsecond=0)
                already_triggered = db.execute(select(WatchlistAlertRuleTrigger.id).where(
                    WatchlistAlertRuleTrigger.rule_id == rule.id,
                    WatchlistAlertRuleTrigger.ticker == ticker,
                    WatchlistAlertRuleTrigger.created_at >= session_start,
                    WatchlistAlertRuleTrigger.created_at < session_start + timedelta(days=1),
                ).limit(1)).scalar_one_or_none()
                if already_triggered is not None:
                    continue
            trigger = WatchlistAlertRuleTrigger(user_id=user_id, rule_id=rule.id, watchlist_id=watchlist_id, ticker=ticker, dedupe_key=result.dedupe_key, title=f"Custom Alert - {rule.name}", body=f"{ticker}: " + "; ".join(item["condition"] for item in result.condition_results if item["matched"]), conditions_json=json.dumps(result.condition_results), created_at=current)
            db.add(trigger)
            db.flush()
            state.last_triggered_at, state.dedupe_key = current, result.dedupe_key
            rule.last_triggered_at, rule.last_triggered_ticker = current, ticker
            # Persist the observed quote with price-based alerts. The email is
            # delivered later by a separate job, so looking up the price then
            # could show a different value from the one that caused the rule
            # to transition to matched.
            matched_price_condition = any(
                item["matched"] and conditions[index].get("metric") in {"price", "price_change_pct"}
                for index, item in enumerate(result.condition_results)
                if index < len(conditions)
            )
            trigger_price: float | None = None
            observation = None
            if matched_price_condition:
                if daily_price_rule:
                    observation = daily_price_observation(db, ticker, current)
                    trigger_price = observation["current_price"]
                elif isinstance(result.values.get("__price_observation"), dict):
                    observation = result.values["__price_observation"]
                    trigger_price = observation["current_price"]
                else:
                    trigger_price, _ = _metric_value(db, ticker, {"metric": "price"}, current)
            alert_payload = {
                "custom_alert": True,
                "rule_id": rule.id,
                "rule_name": rule.name,
                "delivery": rule.delivery,
                "conditions": result.condition_results,
                "price_alert": matched_price_condition,
                "trigger_price": trigger_price,
                "daily_price_rule": _is_daily_price_rule(conditions),
                "builtin_move": is_default_intraday_price_move_alert(rule),
                "price_observation": observation,
                "href": f"/watchlists/{watchlist_id}",
            }
            # Negative IDs live in a distinct namespace from canonical Event IDs.
            db.add(MonitoringAlert(
                user_id=user_id,
                source_type="watchlist",
                source_id=str(watchlist_id),
                source_name=db.get(Watchlist, watchlist_id).name,
                event_id=-int(trigger.id),
                alert_type="custom_alert",
                symbol=ticker,
                title=trigger.title,
                body=trigger.body,
                payload_json=json.dumps(alert_payload),
                event_created_at=current,
            ))
            triggered += 1
            logger.info("custom_alert_rule_triggered rule_id=%s watchlist_id=%s ticker=%s", rule.id, watchlist_id, ticker)
    if unavailable:
        logger.warning("custom_alert_observations_unavailable watchlist_id=%s count=%s", watchlist_id, unavailable)
    return {"evaluated": evaluated, "triggered": triggered, "initialized": initialized, "unavailable": unavailable}
