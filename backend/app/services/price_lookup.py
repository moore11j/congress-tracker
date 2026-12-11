from __future__ import annotations

import logging
import os
import time
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import and_, case, select as sqlalchemy_select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from app.clients.fmp import FMP_BASE_URL
from app.clients.massive_stocks import MassiveStocksClient, MassiveStocksError, _number, selected as massive_stocks_selected
from app.services.massive_session_dates import daily_session_date, NEW_DAILY_CONTRACT
from app.models import PriceCache
from app.request_priority import get_request_context
from app.services.provider_usage import (
    ProviderUnavailable,
    ensure_fmp_live_allowed,
    record_cache_hit,
    record_cache_miss,
    record_fallback,
    record_provider_response,
)
from app.services.data_enrichment_queue import enqueue_data_enrichment_job
from app.utils.symbols import classify_symbol, symbol_variants

logger = logging.getLogger(__name__)

_NEGATIVE_EOD_CACHE: dict[tuple[str, str], tuple[str, float]] = {}
_PROVIDER_EOD_SERIES_CACHE: dict[tuple[str, str, str, str], tuple[float, Any]] = {}
_PROVIDER_429_COOLDOWN_UNTIL: float = 0.0


def _enqueue_eod_refresh(symbol: str | None, date_key: str | None = None, *, reason: str, window_key: str | None = None) -> None:
    if not symbol:
        return
    enqueue_data_enrichment_job(
        job_type="price_eod" if date_key else "price_series",
        symbol=symbol,
        date_key=date_key,
        window_key=window_key,
        source="page_load",
        reason=reason,
        priority=30,
    )
_DEFAULT_APP_TIMEZONE = "America/Los_Angeles"
_MARKET_TIMEZONE = "America/New_York"
_DEFAULT_MAX_PRIOR_FALLBACK_DAYS = 7
_DEFAULT_DAILY_SERIES_MIN_DENSITY = 0.55
_PROVIDER_EOD_SERIES_CACHE_TTL_SECONDS = 15 * 60
_DEFAULT_RECENT_REFRESH_TRADING_DAYS = 15
_DEFAULT_EOD_READY_HOUR_ET = 18


@dataclass(frozen=True)
class EodPriceBar:
    date: str
    close: float
    volume: float | None = None
    adjusted_close: float | None = None
    raw_close: float | None = None
    open_price: float | None = None
    high_price: float | None = None
    low_price: float | None = None
    split_coefficient: float | None = None
    dividend_amount: float | None = None
    price_source: str | None = None
    provider_symbol: str | None = None
    adjustment_status: str | None = None


def _max_prior_fallback_days() -> int:
    raw = os.getenv("PRICE_LOOKUP_MAX_PRIOR_FALLBACK_DAYS", "").strip()
    try:
        parsed = int(raw) if raw else _DEFAULT_MAX_PRIOR_FALLBACK_DAYS
    except ValueError:
        parsed = _DEFAULT_MAX_PRIOR_FALLBACK_DAYS
    return max(0, min(parsed, 14))


def _prior_fallback_within_bounds(requested_date: str, resolved_date: str, max_days: int) -> tuple[bool, int]:
    requested = datetime.strptime(requested_date, "%Y-%m-%d").date()
    resolved = datetime.strptime(resolved_date, "%Y-%m-%d").date()
    delta_days = (requested - resolved).days
    return 0 <= delta_days <= max_days, delta_days


def _price_cache_insert(db: Session):
    get_bind = getattr(db, "get_bind", None)
    dialect_name = get_bind().dialect.name if callable(get_bind) else "sqlite"
    if dialect_name == "postgresql":
        return postgres_insert(PriceCache.__table__)
    return sqlite_insert(PriceCache.__table__)


def _safe_cache_upsert(
    db: Session,
    symbol: str,
    day: str,
    close_value: float,
    volume_value: float | None = None,
    day_volume_value: float | None = None,
    *,
    adjusted_close_value: float | None = None,
    raw_close_value: float | None = None,
    open_price_value: float | None = None,
    high_price_value: float | None = None,
    low_price_value: float | None = None,
    split_coefficient_value: float | None = None,
    dividend_amount_value: float | None = None,
    price_source: str | None = None,
    provider_symbol: str | None = None,
    adjustment_status: str | None = None,
) -> bool:
    values: dict[str, Any] = {"symbol": symbol, "date": day, "close": close_value}
    now = datetime.now(timezone.utc)
    update_values: dict[str, Any] = {"close": close_value, "updated_at": now}
    optional_values = {
        "adjusted_close": adjusted_close_value,
        "raw_close": raw_close_value,
        "open_price": open_price_value,
        "high_price": high_price_value,
        "low_price": low_price_value,
        "split_coefficient": split_coefficient_value,
        "dividend_amount": dividend_amount_value,
        "price_source": price_source,
        "provider_symbol": provider_symbol,
        "adjustment_status": adjustment_status,
    }
    for column_name, column_value in optional_values.items():
        if column_value is not None:
            values[column_name] = column_value
            update_values[column_name] = column_value
    if volume_value is not None:
        values["volume"] = volume_value
        update_values["volume"] = volume_value
        values["day_volume"] = volume_value if day_volume_value is None else day_volume_value
        update_values["day_volume"] = values["day_volume"]
        values["dollar_volume"] = close_value * volume_value
        update_values["dollar_volume"] = values["dollar_volume"]

    if price_source == 'massive' and adjustment_status == 'split_adjusted_price_return':
        # A partial selected-provider write cannot inherit a different provider's
        # OHLC, raw close or split basis. Preserve richer same-source observations
        # only if identity, adjusted close and basis all still agree exactly.
        compatible = and_(
            PriceCache.price_source.in_(['massive', 'massive+corporate_actions']),
            PriceCache.provider_symbol == provider_symbol,
            PriceCache.adjustment_status == adjustment_status,
            PriceCache.close == close_value,
            PriceCache.adjusted_close == adjusted_close_value,
        )
        for name in ('raw_close', 'open_price', 'high_price', 'low_price',
                     'split_coefficient', 'dividend_amount', 'volume', 'day_volume', 'dollar_volume'):
            if name not in update_values:
                update_values[name] = case((compatible, getattr(PriceCache, name)), else_=None)

    stmt = _price_cache_insert(db).values(**values)
    stmt = stmt.on_conflict_do_update(index_elements=["symbol", "date"], set_=update_values)
    try:
        with db.begin_nested():
            db.execute(stmt)
            db.flush()
        return True
    except (IntegrityError, OperationalError):
        logger.warning("price_cache upsert skipped symbol=%s date=%s", symbol, day, exc_info=True)
        return False


def _is_valid_yyyy_mm_dd(value: str) -> bool:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return parsed.strftime("%Y-%m-%d") == value


def effective_lookup_max_date(now_utc: datetime | None = None) -> date:
    """Return the latest allowed lookup date based on app-local calendar day."""
    tz_name = os.getenv("APP_TIMEZONE", _DEFAULT_APP_TIMEZONE).strip() or _DEFAULT_APP_TIMEZONE
    try:
        app_tz = ZoneInfo(tz_name)
    except Exception:
        app_tz = ZoneInfo(_DEFAULT_APP_TIMEZONE)
    current_utc = now_utc if now_utc is not None else datetime.now(timezone.utc)
    if current_utc.tzinfo is None:
        current_utc = current_utc.replace(tzinfo=timezone.utc)
    else:
        current_utc = current_utc.astimezone(timezone.utc)
    return current_utc.astimezone(app_tz).date()


def clamp_lookup_date(date_str: str) -> tuple[str, bool]:
    """Clamp input date to app-local max date to avoid future-day lookups."""
    parsed = datetime.strptime(date_str, "%Y-%m-%d").date()
    max_date = effective_lookup_max_date()
    if parsed <= max_date:
        return date_str, False
    return max_date.isoformat(), True


def _extract_close_from_payload(payload: Any, target_date: str) -> float | None:
    rows: list[Any]
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, dict):
        data = payload.get("data")
        rows = data if isinstance(data, list) else []
    else:
        return None

    for row in rows:
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "").strip()
        if row_date != target_date:
            continue
        close_raw = row.get("close") or row.get("adjClose") or row.get("price")
        try:
            close_value = float(close_raw)
        except (TypeError, ValueError):
            return None
        return close_value
    return None


def _extract_close_on_or_prior_from_payload(payload: Any, target_date: str) -> tuple[float, str] | None:
    rows: list[Any]
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, dict):
        data = payload.get("data")
        rows = data if isinstance(data, list) else []
    else:
        return None

    closes_by_day: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date > target_date:
            continue
        close_raw = row.get("close") or row.get("adjClose") or row.get("price")
        try:
            close_value = float(close_raw)
        except (TypeError, ValueError):
            continue
        closes_by_day[row_date] = close_value

    if not closes_by_day:
        return None

    sorted_days = sorted(closes_by_day.keys())
    idx = bisect_right(sorted_days, target_date) - 1
    if idx < 0:
        return None
    resolved_date = sorted_days[idx]
    return closes_by_day[resolved_date], resolved_date


def _rows_from_series_payload(payload: Any) -> list[Any]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        data = payload.get("data")
        return data if isinstance(data, list) else []
    return []


def _extract_close_series_from_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    price_map: dict[str, float] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date < start_date or row_date > end_date:
            continue
        close_raw = row.get("close") or row.get("adjClose") or row.get("price")
        try:
            close_value = float(close_raw)
        except (TypeError, ValueError):
            continue
        if close_value <= 0:
            continue
        price_map[row_date] = close_value
    return dict(sorted(price_map.items()))


def _float_or_none(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _extract_price_bars_from_payload(
    payload: Any,
    start_date: str,
    end_date: str,
    *,
    price_source: str,
    provider_symbol: str | None = None,
) -> dict[str, EodPriceBar]:
    bars: dict[str, EodPriceBar] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date < start_date or row_date > end_date:
            continue
        raw_close = _float_or_none(row.get("close") or row.get("price"))
        adjusted_close = _float_or_none(row.get("adjClose") or row.get("adj_close") or row.get("adjustedClose"))
        close_value = adjusted_close or raw_close
        if close_value is None:
            continue
        adjustment_status = "adjusted" if adjusted_close is not None else "raw"
        bars[row_date] = EodPriceBar(
            date=row_date,
            close=close_value,
            volume=_float_or_none(row.get("volume")),
            adjusted_close=adjusted_close,
            raw_close=raw_close,
            open_price=_float_or_none(row.get("open")),
            high_price=_float_or_none(row.get("high")),
            low_price=_float_or_none(row.get("low")),
            split_coefficient=_float_or_none(row.get("splitCoefficient") or row.get("split_coefficient")),
            dividend_amount=_float_or_none(row.get("dividend") or row.get("dividendAmount") or row.get("dividend_amount")),
            price_source=price_source,
            provider_symbol=provider_symbol,
            adjustment_status=adjustment_status,
        )
    return dict(sorted(bars.items()))


def _extract_volume_series_from_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    volume_map: dict[str, float] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date < start_date or row_date > end_date:
            continue
        volume_raw = row.get("volume")
        try:
            volume_value = float(volume_raw)
        except (TypeError, ValueError):
            continue
        if volume_value <= 0:
            continue
        volume_map[row_date] = volume_value
    return dict(sorted(volume_map.items()))


def _intraday_timestamp_key(value: Any) -> str | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    normalized = raw.replace(" ", "T")
    if normalized.endswith("Z"):
        normalized = normalized[:-1]
    normalized = normalized.split("+", 1)[0].split(".", 1)[0]
    if "T" not in normalized:
        normalized = f"{normalized}T00:00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return parsed.replace(tzinfo=None).strftime("%Y-%m-%dT%H:%M:%SZ")


def _extract_intraday_chart_points_from_payload(
    payload: Any,
    start_date: str,
    end_date: str,
    *,
    limit_days: int,
) -> list[dict[str, float | str | None]]:
    points_by_ts: dict[str, dict[str, float | str | None]] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        timestamp = _intraday_timestamp_key(row.get("date") or row.get("datetime") or row.get("timestamp"))
        if not timestamp:
            continue
        day = timestamp[:10]
        if day < start_date or day > end_date:
            continue
        try:
            close_value = float(row.get("close") or row.get("adjClose") or row.get("price"))
        except (TypeError, ValueError):
            continue
        if close_value <= 0:
            continue

        def optional_float(*keys: str) -> float | None:
            for key in keys:
                raw_value = row.get(key)
                if raw_value is None:
                    continue
                try:
                    parsed = float(raw_value)
                except (TypeError, ValueError):
                    continue
                if parsed > 0:
                    return parsed
            return None

        volume = optional_float("volume")
        points_by_ts[timestamp] = {
            "date": timestamp,
            "close": close_value,
            "open": optional_float("open") or close_value,
            "high": optional_float("high") or close_value,
            "low": optional_float("low") or close_value,
            "volume": volume,
        }

    points = [points_by_ts[key] for key in sorted(points_by_ts)]
    if not points:
        return []
    days = sorted({str(point["date"])[:10] for point in points})
    keep_days = set(days[-max(1, int(limit_days or 1)):])
    return [point for point in points if str(point["date"])[:10] in keep_days]


def _weekday_count(start_date: str, end_date: str) -> int:
    start = datetime.strptime(start_date, "%Y-%m-%d").date()
    end = datetime.strptime(end_date, "%Y-%m-%d").date()
    if start > end:
        start, end = end, start

    days = (end - start).days + 1
    full_weeks, remainder = divmod(days, 7)
    weekdays = full_weeks * 5
    for offset in range(remainder):
        if (start + timedelta(days=offset)).weekday() < 5:
            weekdays += 1
    return weekdays


def _daily_series_min_density() -> float:
    raw = os.getenv("PRICE_LOOKUP_DAILY_SERIES_MIN_DENSITY", "").strip()
    try:
        parsed = float(raw) if raw else _DEFAULT_DAILY_SERIES_MIN_DENSITY
    except ValueError:
        parsed = _DEFAULT_DAILY_SERIES_MIN_DENSITY
    return max(0.1, min(parsed, 0.95))


def _observed_fixed_holiday(year: int, month: int, day: int) -> date:
    holiday = date(year, month, day)
    if holiday.weekday() == 5:
        return holiday - timedelta(days=1)
    if holiday.weekday() == 6:
        return holiday + timedelta(days=1)
    return holiday


def _nth_weekday(year: int, month: int, weekday: int, nth: int) -> date:
    cursor = date(year, month, 1)
    while cursor.weekday() != weekday:
        cursor += timedelta(days=1)
    return cursor + timedelta(days=7 * (nth - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    cursor = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    while cursor.weekday() != weekday:
        cursor -= timedelta(days=1)
    return cursor


def _easter_date(year: int) -> date:
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _us_market_holidays(year: int) -> set[date]:
    return {
        _observed_fixed_holiday(year, 1, 1),
        _nth_weekday(year, 1, 0, 3),
        _nth_weekday(year, 2, 0, 3),
        _easter_date(year) - timedelta(days=2),
        _last_weekday(year, 5, 0),
        _observed_fixed_holiday(year, 6, 19),
        _observed_fixed_holiday(year, 7, 4),
        _nth_weekday(year, 9, 0, 1),
        _nth_weekday(year, 11, 3, 4),
        _observed_fixed_holiday(year, 12, 25),
    }


def is_market_trading_day(day: date) -> bool:
    return day.weekday() < 5 and day not in _us_market_holidays(day.year)


def previous_market_trading_day(day: date) -> date:
    cursor = day - timedelta(days=1)
    while not is_market_trading_day(cursor):
        cursor -= timedelta(days=1)
    return cursor


def _recent_market_window_start(end_day: date, trading_days: int) -> date:
    remaining = max(1, trading_days)
    cursor = end_day
    while remaining > 1:
        cursor = previous_market_trading_day(cursor)
        remaining -= 1
    return cursor


def _eod_ready_hour_et() -> int:
    raw = os.getenv("PRICE_HISTORY_EOD_READY_HOUR_ET", "").strip()
    try:
        parsed = int(raw) if raw else _DEFAULT_EOD_READY_HOUR_ET
    except ValueError:
        parsed = _DEFAULT_EOD_READY_HOUR_ET
    return max(14, min(parsed, 23))


def get_expected_latest_market_date(now_utc: datetime | None = None, *, provider: str | None = None) -> date:
    """Latest completed trading session expected to have EOD chart data."""
    try:
        market_tz = ZoneInfo(_MARKET_TIMEZONE)
    except Exception:
        market_tz = timezone.utc
    current_utc = now_utc if now_utc is not None else datetime.now(timezone.utc)
    if current_utc.tzinfo is None:
        current_utc = current_utc.replace(tzinfo=timezone.utc)
    local_now = current_utc.astimezone(market_tz)
    candidate = local_now.date()
    ready_minute = _eod_ready_hour_et() * 60
    if (provider == 'massive' or (provider is None and massive_stocks_selected())) and candidate >= NEW_DAILY_CONTRACT:
        # The day aggregate includes after-hours through20:00; allow the
        # subscribed15-minute delay before treating it as a completed bar.
        ready_minute = max(ready_minute, 20 * 60 + 15)
    if is_market_trading_day(candidate) and local_now.hour * 60 + local_now.minute < ready_minute:
        candidate = previous_market_trading_day(candidate)
    while not is_market_trading_day(candidate):
        candidate = previous_market_trading_day(candidate)
    return candidate


def _is_foreground_request_context() -> bool:
    context = get_request_context() or {}
    path = str(context.get("path") or "")
    return bool(path and path != "background")


def _release_read_transaction(db: Session, *, reason: str) -> None:
    try:
        if db.in_transaction():
            db.rollback()
    except Exception:
        logger.debug("price_lookup transaction release failed reason=%s", reason, exc_info=True)


def latest_price_history_row(db: Session, symbol: str) -> dict[str, Any]:
    status, normalized_symbol, classify_error = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {
            "symbol": normalized_symbol,
            "status": status,
            "error": classify_error,
            "latest_date": None,
            "close": None,
            "updated_at": None,
        }

    best: dict[str, Any] | None = None
    for candidate_symbol in symbol_variants(normalized_symbol):
        row = db.execute(
            sqlalchemy_select(PriceCache.date, PriceCache.close, PriceCache.updated_at)
            .where(PriceCache.symbol == candidate_symbol)
            .where(_valid_price_cache_date_clause())
            .order_by(PriceCache.date.desc())
            .limit(1)
        ).first()
        if row is None:
            continue
        payload = {
            "symbol": candidate_symbol,
            "status": "ok",
            "error": None,
            "latest_date": str(row[0]),
            "close": float(row[1]),
            "updated_at": row[2],
        }
        if best is None or str(payload["latest_date"]) > str(best["latest_date"]):
            best = payload

    if best is not None:
        return best
    return {
        "symbol": normalized_symbol,
        "status": "missing",
        "error": None,
        "latest_date": None,
        "close": None,
        "updated_at": None,
    }


def is_price_history_stale(
    db: Session,
    symbol: str,
    *,
    expected_date: date | str | None = None,
) -> dict[str, Any]:
    expected = date.fromisoformat(expected_date) if isinstance(expected_date, str) else expected_date
    expected = expected or get_expected_latest_market_date()
    latest = latest_price_history_row(db, symbol)
    latest_date = latest.get("latest_date")
    is_stale = latest_date is None or str(latest_date) < expected.isoformat()
    return {
        "symbol": latest.get("symbol"),
        "expected_latest_date": expected.isoformat(),
        "latest_date": latest_date,
        "latest_close": latest.get("close"),
        "updated_at": latest.get("updated_at"),
        "is_stale": is_stale,
        "status": "stale" if is_stale and latest_date else "missing" if is_stale else "ok",
    }


def refresh_recent_price_history(
    db: Session,
    symbol: str,
    *,
    lookback_days: int = _DEFAULT_RECENT_REFRESH_TRADING_DAYS,
    end_date: date | str | None = None,
) -> dict[str, Any]:
    status, normalized_symbol, classify_error = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {
            "symbol": normalized_symbol,
            "status": status,
            "error": classify_error,
            "start_date": None,
            "end_date": None,
            "rows": 0,
        }

    end_day = date.fromisoformat(end_date) if isinstance(end_date, str) else end_date
    end_day = end_day or get_expected_latest_market_date()
    start_day = _recent_market_window_start(end_day, max(1, min(int(lookback_days or 1), 45)))
    start_key = start_day.isoformat()
    end_key = end_day.isoformat()

    provider_map, provider_volume_map, provider_symbol = _fetch_provider_eod_price_volume_series(
        normalized_symbol,
        start_key,
        end_key,
        allow_user_request=True,
    )
    if not provider_map:
        logger.warning(
            "price_history_recent_refresh_no_data symbol=%s start=%s end=%s",
            normalized_symbol,
            start_key,
            end_key,
        )
        return {
            "symbol": normalized_symbol,
            "status": "no_data",
            "error": "no_recent_price_history",
            "start_date": start_key,
            "end_date": end_key,
            "rows": 0,
        }

    cache_symbol = normalized_symbol if massive_stocks_selected() else provider_symbol or normalized_symbol
    wrote_any = False
    for day, close_value in provider_map.items():
        metadata = ({'adjusted_close_value': close_value, 'price_source': 'massive',
                     'provider_symbol': provider_symbol, 'adjustment_status': 'split_adjusted_price_return'}
                    if massive_stocks_selected() else {})
        wrote_any = _safe_cache_upsert(db, cache_symbol, day, close_value, provider_volume_map.get(day), **metadata) or wrote_any
    if wrote_any:
        try:
            db.commit()
        except Exception:
            db.rollback()
            logger.warning(
                "price_history_recent_refresh_commit_failed symbol=%s refresh_symbol=%s start=%s end=%s",
                normalized_symbol,
                cache_symbol,
                start_key,
                end_key,
                exc_info=True,
            )
            raise

    logger.info(
        "price_history_recent_refresh_done symbol=%s refresh_symbol=%s rows=%s start=%s end=%s latest=%s",
        normalized_symbol,
        cache_symbol,
        len(provider_map),
        start_key,
        end_key,
        max(provider_map) if provider_map else None,
    )
    return {
        "symbol": cache_symbol,
        "status": "ok",
        "error": None,
        "start_date": start_key,
        "end_date": end_key,
        "rows": len(provider_map),
        "latest_date": max(provider_map) if provider_map else None,
    }


def ensure_fresh_price_history(
    db: Session,
    symbol: str,
    *,
    expected_date: date | str | None = None,
    lookback_days: int = _DEFAULT_RECENT_REFRESH_TRADING_DAYS,
) -> dict[str, Any]:
    expected = date.fromisoformat(expected_date) if isinstance(expected_date, str) else expected_date
    expected = expected or get_expected_latest_market_date()
    before = is_price_history_stale(db, symbol, expected_date=expected)
    if not before["is_stale"]:
        return {
            **before,
            "refresh_attempted": False,
            "refresh_status": "not_needed",
            "message": f"Updated through {before['latest_date']}.",
        }

    logger.warning(
        "price_history_stale_detected symbol=%s latest=%s expected=%s",
        symbol,
        before.get("latest_date"),
        expected.isoformat(),
    )
    refresh_status = "failed"
    refresh_error = None
    _release_read_transaction(db, reason="price_history_recent_refresh")
    try:
        refresh = refresh_recent_price_history(
            db,
            symbol,
            lookback_days=lookback_days,
            end_date=expected,
        )
        refresh_status = str(refresh.get("status") or "failed")
        refresh_error = refresh.get("error")
    except Exception as exc:
        db.rollback()
        refresh_error = exc.__class__.__name__
        logger.warning(
            "price_history_recent_refresh_failed symbol=%s latest=%s expected=%s",
            symbol,
            before.get("latest_date"),
            expected.isoformat(),
            exc_info=True,
        )

    after = is_price_history_stale(db, symbol, expected_date=expected)
    if after["is_stale"]:
        logger.warning(
            "price_history_stale_after_refresh symbol=%s latest=%s expected=%s refresh_status=%s",
            symbol,
            after.get("latest_date"),
            expected.isoformat(),
            refresh_status,
        )
    return {
        **after,
        "refresh_attempted": True,
        "refresh_status": refresh_status,
        "refresh_error": refresh_error,
        "message": (
            f"Updated through {after['latest_date']}."
            if not after["is_stale"] and after.get("latest_date")
            else "Latest market data is temporarily unavailable."
        ),
    }


def is_sparse_daily_close_series(price_map: dict[str, float], start_date: str, end_date: str) -> bool:
    expected_weekdays = _weekday_count(start_date, end_date)
    if expected_weekdays <= 0:
        return not price_map

    min_points = max(8, int(expected_weekdays * _daily_series_min_density()))
    return len(price_map) < min_points


def _series_has_stale_tail(price_map: dict[str, float], end_date: str) -> bool:
    if not price_map or not _is_valid_yyyy_mm_dd(end_date):
        return False
    latest_day = max(price_map)
    if latest_day >= end_date:
        return False
    # Allow the current trading day to be missing before the EOD provider has
    # published the close, but do not accept dense series with a multi-day stale tail.
    return _weekday_count(latest_day, end_date) > 2


def _negative_cache_get(symbol: str, date: str) -> str | None:
    cached = _NEGATIVE_EOD_CACHE.get((symbol, date))
    if not cached:
        return None
    status, expires_at = cached
    if time.time() >= expires_at:
        _NEGATIVE_EOD_CACHE.pop((symbol, date), None)
        return None
    return status


def _negative_cache_set(symbol: str, date: str, status: str, ttl_seconds: int) -> None:
    _NEGATIVE_EOD_CACHE[(symbol, date)] = (status, time.time() + max(ttl_seconds, 60))


def _fetch_with_backoff(url: str, params: dict[str, str], retries: int = 2) -> requests.Response | None:
    global _PROVIDER_429_COOLDOWN_UNTIL
    now = time.time()
    if now < _PROVIDER_429_COOLDOWN_UNTIL:
        return None

    for attempt in range(retries + 1):
        try:
            response = requests.get(url, params=params, timeout=10)
        except requests.RequestException:
            return None

        if response.status_code != 429:
            return response

        if attempt < retries:
            time.sleep(1 * (2 ** attempt))
            continue

        _PROVIDER_429_COOLDOWN_UNTIL = time.time() + 120
        return response

    return None


def get_index_eod_map(symbol: str, start_date: str, end_date: str) -> dict[str, float]:
    """Fetch benchmark closes from the selected provider, without substituting symbols."""
    if massive_stocks_selected():
        bars, _ = _selected_massive_bars(symbol, start_date, end_date, adjusted=True)
        return {day: bar.close for day, bar in bars.items()}
    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("FMP_API_KEY not configured")

    ensure_fmp_live_allowed(category="price:index-eod", symbol=symbol)
    response = requests.get(
        f"{FMP_BASE_URL}/historical-price-eod/light",
        params={
            "symbol": symbol,
            "from": start_date,
            "to": end_date,
            "apikey": api_key,
        },
        timeout=15,
    )
    record_provider_response(category="price:index-eod", symbol=symbol, status_code=response.status_code, response=response, request_api_key=api_key)
    response.raise_for_status()

    data = response.json()
    price_map: dict[str, float] = {}
    if isinstance(data, list):
        rows = data
    elif isinstance(data, dict):
        rows = data.get("data") if isinstance(data.get("data"), list) else []
    else:
        rows = []

    for row in rows:
        if not isinstance(row, dict):
            continue
        date = row.get("date")
        close = row.get("close")
        if date and close is not None:
            price_map[str(date)] = float(close)

    return price_map


def get_close_for_date(date_str: str, price_map: dict[str, float]) -> float | None:
    """Returns close for same date or nearest prior trading day."""
    dt = datetime.strptime(date_str[:10], "%Y-%m-%d")

    for _ in range(7):
        key = dt.strftime("%Y-%m-%d")
        if key in price_map:
            return price_map[key]
        dt -= timedelta(days=1)

    return None


def get_index_series_with_dates(symbol: str, start_date: str, end_date: str) -> tuple[dict[str, float], list[str]]:
    """Fetch benchmark closes and return both date->close map and sorted dates."""
    series_map = get_index_eod_map(symbol=symbol, start_date=start_date, end_date=end_date)
    sorted_dates = sorted(series_map.keys())
    return series_map, sorted_dates


def get_close_for_date_or_prior(date_str: str, price_map: dict[str, float], sorted_dates: list[str]) -> float | None:
    """Return close on date, else closest prior available close."""
    if not price_map or not sorted_dates:
        return None

    target = (date_str or "")[:10]
    if not _is_valid_yyyy_mm_dd(target):
        return None

    if target in price_map:
        return price_map[target]

    idx = bisect_right(sorted_dates, target) - 1
    if idx < 0:
        return None
    return price_map.get(sorted_dates[idx])


def get_eod_close_with_meta(
    db: Session,
    symbol: str,
    date: str,
    *,
    allow_cache_write: bool = True,
) -> dict[str, Any]:
    normalized_date = (date or "").strip()
    status, normalized_symbol, classify_error = classify_symbol(symbol)
    if status != "eligible":
        return {"close": None, "status": status, "error": classify_error, "symbol": normalized_symbol}

    if not normalized_symbol or not _is_valid_yyyy_mm_dd(normalized_date):
        return {"close": None, "status": "unsupported_symbol", "error": "Invalid symbol/date", "symbol": normalized_symbol}
    normalized_date, was_clamped = clamp_lookup_date(normalized_date)
    if was_clamped:
        logger.info(
            "price_lookup future_date_clamped symbol=%s requested=%s effective=%s",
            normalized_symbol,
            (date or "").strip(),
            normalized_date,
        )

    if massive_stocks_selected():
        cached = db.get(PriceCache, (normalized_symbol, normalized_date))
        if normalized_date == '2026-12-06' and cached is not None and (cached.price_source or '').startswith('massive'):
            cached = db.get(PriceCache, (normalized_symbol, '2026-12-04'))
        if (cached is not None and cached.close is not None and cached.close > 0
                and (cached.price_source or '').startswith('massive')
                and cached.adjustment_status == 'split_adjusted_price_return'):
            return {'close': float(cached.close), 'status': 'ok', 'error': None, 'symbol': normalized_symbol,
                    'price_date': cached.date, 'source': cached.price_source}
        if _is_foreground_request_context():
            return {'close': None, 'status': 'page_fetch_blocked', 'error': 'page_fetch_blocked', 'symbol': normalized_symbol}
        start = (datetime.strptime(normalized_date, '%Y-%m-%d').date() - timedelta(days=_max_prior_fallback_days())).isoformat()
        bars, provider_symbol = _selected_massive_bars(normalized_symbol, start, normalized_date, adjusted=True)
        if not bars:
            return {'close': None, 'status': 'provider_unavailable', 'error': 'massive_no_verified_bars', 'symbol': normalized_symbol}
        day = max(bars)
        bar = bars[day]
        if allow_cache_write:
            # Never write a prior-session observation under the requested date.
            _safe_cache_upsert(db, normalized_symbol, day, bar.close, bar.volume,
                               adjusted_close_value=bar.adjusted_close, price_source='massive', provider_symbol=provider_symbol,
                               adjustment_status='split_adjusted_price_return')
        return {'close': bar.close, 'status': 'ok', 'error': None, 'symbol': normalized_symbol,
                'provider_symbol': provider_symbol, 'price_date': day, 'source': 'massive',
                'fallback_days': (datetime.strptime(normalized_date, '%Y-%m-%d') - datetime.strptime(day, '%Y-%m-%d')).days}

    saw_402 = False
    saw_429 = False
    saw_cooldown = False
    saw_stale_prior_candidate = False
    max_prior_days = _max_prior_fallback_days()

    for candidate_symbol in symbol_variants(normalized_symbol):
        negative_status = _negative_cache_get(candidate_symbol, normalized_date)
        if negative_status is not None:
            if negative_status == "provider_402":
                saw_402 = True
            elif negative_status == "provider_429":
                saw_429 = True
            continue

        cached = db.get(PriceCache, (candidate_symbol, normalized_date))
        if cached is not None:
            logger.debug("price_cache hit symbol=%s date=%s", candidate_symbol, normalized_date)
            record_cache_hit(category="price:eod", symbol=candidate_symbol)
            return {"close": float(cached.close), "status": "ok", "error": None, "symbol": candidate_symbol}
        record_cache_miss(category="price:eod", symbol=candidate_symbol)

        api_key = os.getenv("FMP_API_KEY", "").strip()
        if not api_key:
            record_fallback(category="price:eod", symbol=candidate_symbol, reason="provider_disabled")
            _enqueue_eod_refresh(candidate_symbol, normalized_date, reason="missing_api_key")
            return {"close": None, "status": "provider_unavailable", "error": "missing_api_key", "symbol": candidate_symbol}

        try:
            ensure_fmp_live_allowed(category="price:eod", symbol=candidate_symbol)
        except ProviderUnavailable as exc:
            reason = getattr(exc, "reason", "provider_unavailable")
            record_fallback(category="price:eod", symbol=candidate_symbol, reason=reason)
            _enqueue_eod_refresh(candidate_symbol, normalized_date, reason=reason)
            return {"close": None, "status": reason, "error": reason, "symbol": candidate_symbol}

        _release_read_transaction(db, reason="price_eod_provider_fetch")
        response = _fetch_with_backoff(
            f"{FMP_BASE_URL}/historical-price-eod/full",
            {
                "symbol": candidate_symbol,
                "from": normalized_date,
                "to": normalized_date,
                "apikey": api_key,
            },
        )
        if response is None:
            saw_cooldown = True
            continue
        record_provider_response(category="price:eod", symbol=candidate_symbol, status_code=response.status_code, response=response, request_api_key=api_key)

        if response.status_code == 402:
            saw_402 = True
            _negative_cache_set(candidate_symbol, normalized_date, "provider_402", ttl_seconds=86400)
            continue
        if response.status_code == 429:
            saw_429 = True
            _negative_cache_set(candidate_symbol, normalized_date, "provider_429", ttl_seconds=600)
            continue
        if response.status_code != 200:
            continue

        try:
            payload = response.json()
        except ValueError:
            continue

        close_value = _extract_close_from_payload(payload, normalized_date)
        volume_value = _extract_volume_series_from_payload(payload, normalized_date, normalized_date).get(normalized_date)
        resolved_close_date = normalized_date
        if close_value is None:
            logger.info(
                "price_lookup miss with date filter; retrying full series symbol=%s date=%s",
                candidate_symbol,
                normalized_date,
            )
            retry_response = _fetch_with_backoff(
                f"{FMP_BASE_URL}/historical-price-eod/full",
                {
                    "symbol": candidate_symbol,
                    "apikey": api_key,
                },
            )
            if retry_response is not None and retry_response.status_code == 200:
                try:
                    retry_payload = retry_response.json()
                    close_value = _extract_close_from_payload(retry_payload, normalized_date)
                    volume_value = _extract_volume_series_from_payload(retry_payload, normalized_date, normalized_date).get(normalized_date)
                    if close_value is None:
                        prior_close = _extract_close_on_or_prior_from_payload(retry_payload, normalized_date)
                        if prior_close is not None:
                            candidate_close_value, candidate_close_date = prior_close
                            within_bounds, delta_days = _prior_fallback_within_bounds(
                                normalized_date, candidate_close_date, max_prior_days
                            )
                            if within_bounds:
                                close_value, resolved_close_date = candidate_close_value, candidate_close_date
                                volume_value = None
                                logger.info(
                                    "price_lookup resolved prior trading day symbol=%s requested_date=%s resolved_date=%s delta_days=%s max_days=%s",
                                    candidate_symbol,
                                    normalized_date,
                                    resolved_close_date,
                                    delta_days,
                                    max_prior_days,
                                )
                            else:
                                saw_stale_prior_candidate = True
                                logger.info(
                                    "price_lookup rejected stale prior trading day symbol=%s requested_date=%s resolved_date=%s delta_days=%s max_days=%s",
                                    candidate_symbol,
                                    normalized_date,
                                    candidate_close_date,
                                    delta_days,
                                    max_prior_days,
                                )
                                close_value = None
                except ValueError:
                    close_value = None

        if close_value is None:
            _negative_cache_set(candidate_symbol, normalized_date, "no_data", ttl_seconds=21600)
            logger.info("price_lookup upstream no_data symbol=%s date=%s", candidate_symbol, normalized_date)
            continue

        if allow_cache_write:
            _safe_cache_upsert(db, candidate_symbol, normalized_date, close_value, volume_value)
        return {
            "close": close_value,
            "status": "ok",
            "error": None,
            "symbol": candidate_symbol,
            "price_date": resolved_close_date,
            "fallback_days": (datetime.strptime(normalized_date, "%Y-%m-%d").date() - datetime.strptime(resolved_close_date, "%Y-%m-%d").date()).days,
        }

    if saw_402:
        _enqueue_eod_refresh(normalized_symbol, normalized_date, reason="provider_402")
        return {"close": None, "status": "provider_402", "error": "Provider plan does not cover symbol", "symbol": normalized_symbol}
    if saw_429 or saw_cooldown:
        _enqueue_eod_refresh(normalized_symbol, normalized_date, reason="provider_429")
        return {"close": None, "status": "provider_429", "error": "Provider rate-limited request", "symbol": normalized_symbol}
    _enqueue_eod_refresh(normalized_symbol, normalized_date, reason="no_data")
    return {
        "close": None,
        "status": "no_data",
        "error": (
            f"No EOD data for symbol variants: {symbol_variants(normalized_symbol)}"
            + (f"; prior candidate exceeded max fallback window ({max_prior_days} days)" if saw_stale_prior_candidate else "")
        ),
        "symbol": normalized_symbol,
    }


def get_eod_close(db: Session, symbol: str, date: str, *, allow_cache_write: bool = False) -> Optional[float]:
    """Backward-compatible close-only lookup."""
    try:
        result = get_eod_close_with_meta(db, symbol, date, allow_cache_write=allow_cache_write)
        close = result.get("close")
        return float(close) if close is not None else None
    except Exception:
        db.rollback()
        logger.exception("price_lookup unexpected failure")
        return None


def get_eod_close_series(db: Session, symbol: str, start_date: str, end_date: str) -> dict[str, float]:
    """Return cached EOD history for a date window (emergency lean read path)."""
    status, normalized_symbol, _ = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {}

    start_key = (start_date or "")[:10]
    end_key = (end_date or "")[:10]
    if not _is_valid_yyyy_mm_dd(start_key) or not _is_valid_yyyy_mm_dd(end_key):
        return {}
    if start_key > end_key:
        start_key, end_key = end_key, start_key

    rows = db.execute(
        sqlalchemy_select(PriceCache.date, PriceCache.close)
        .where(PriceCache.symbol == normalized_symbol)
        .where(_valid_price_cache_date_clause())
        .where(PriceCache.date >= start_key)
        .where(PriceCache.date <= end_key)
    ).all()
    if rows:
        record_cache_hit(category="price:series", symbol=normalized_symbol)
    else:
        record_cache_miss(category="price:series", symbol=normalized_symbol)
    return dict(sorted((str(row[0]), float(row[1])) for row in rows))


def get_eod_volume_series(db: Session, symbol: str, start_date: str, end_date: str) -> dict[str, float]:
    status, normalized_symbol, _ = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {}

    start_key = (start_date or "")[:10]
    end_key = (end_date or "")[:10]
    if not _is_valid_yyyy_mm_dd(start_key) or not _is_valid_yyyy_mm_dd(end_key):
        return {}
    if start_key > end_key:
        start_key, end_key = end_key, start_key

    rows = db.execute(
        sqlalchemy_select(PriceCache.date, PriceCache.volume, PriceCache.day_volume)
        .where(PriceCache.symbol == normalized_symbol)
        .where(_valid_price_cache_date_clause())
        .where(PriceCache.date >= start_key)
        .where(PriceCache.date <= end_key)
    ).all()
    volume_map: dict[str, float] = {}
    for day, volume, day_volume in rows:
        raw_volume = volume if volume is not None else day_volume
        try:
            parsed = float(raw_volume)
        except (TypeError, ValueError):
            continue
        if parsed > 0:
            volume_map[str(day)] = parsed
    return dict(sorted(volume_map.items()))


def _price_series_missing_volumes(price_map: dict[str, float], volume_map: dict[str, float]) -> bool:
    return bool(price_map) and any(day not in volume_map for day in price_map)


def _fetch_provider_eod_payload(
    endpoint: str,
    candidate_symbol: str,
    start_date: str,
    end_date: str,
    api_key: str,
    *,
    allow_user_request: bool = False,
):
    cache_key = (endpoint, candidate_symbol, start_date, end_date)
    cached = _PROVIDER_EOD_SERIES_CACHE.get(cache_key)
    if cached and time.time() < cached[0]:
        record_cache_hit(category=f"price:{endpoint}", symbol=candidate_symbol)
        return cached[1]
    record_cache_miss(category=f"price:{endpoint}", symbol=candidate_symbol)

    try:
        ensure_fmp_live_allowed(
            category=f"price:{endpoint}",
            symbol=candidate_symbol,
            allow_user_request=allow_user_request,
        )
    except ProviderUnavailable as exc:
        record_fallback(category=f"price:{endpoint}", symbol=candidate_symbol, reason=getattr(exc, "reason", "provider_unavailable"))
        return None

    response = _fetch_with_backoff(
        f"{FMP_BASE_URL}/{endpoint}",
        {
            "symbol": candidate_symbol,
            "from": start_date,
            "to": end_date,
            "apikey": api_key,
        },
        retries=1,
    )
    if response is not None:
        record_provider_response(category=f"price:{endpoint}", symbol=candidate_symbol, status_code=response.status_code, response=response, request_api_key=api_key)
    if response is None or response.status_code != 200:
        return response

    try:
        payload = response.json()
    except ValueError:
        return response

    _PROVIDER_EOD_SERIES_CACHE[cache_key] = (
        time.time() + _PROVIDER_EOD_SERIES_CACHE_TTL_SECONDS,
        payload,
    )
    return payload


def _valid_price_cache_date_clause(*, as_of: datetime | None = None):
    """Exclude the incident row and respect the Massive cutoff for timed reads."""
    from app.services.massive_session_dates import daily_bar_available_at

    other_source = PriceCache.price_source.is_(None) | ~PriceCache.price_source.like('massive%')
    valid_session = (PriceCache.date != '2026-12-06') | other_source
    if as_of is None:
        return valid_session
    if as_of.tzinfo is None:
        as_of = as_of.replace(tzinfo=timezone.utc)
    local_day = as_of.astimezone(ZoneInfo(_MARKET_TIMEZONE)).date()
    available_at = daily_bar_available_at(local_day, 'massive')
    last_visible_day = local_day
    if available_at is not None and as_of < available_at:
        last_visible_day -= timedelta(days=1)
    return valid_session & (
        other_source
        | (PriceCache.date < NEW_DAILY_CONTRACT.isoformat())
        | (PriceCache.date <= last_visible_day.isoformat())
    )


def _massive_daily_date(timestamp, *, legacy_timezone="America/New_York"):
    day = daily_session_date(timestamp, legacy_timezone=legacy_timezone)
    # Do not roll a holiday/weekend window into an unrelated market session.
    if day >= NEW_DAILY_CONTRACT and not is_market_trading_day(day):
        raise ValueError("Massive daily bar attributed to a closed market date")
    return day.isoformat()


def _extract_close_series_from_massive_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("results")
    if not isinstance(rows, list):
        return {}

    price_map: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        timestamp = row.get("t")
        close_raw = row.get("c")
        try:
            close_value = float(close_raw)
            day = _massive_daily_date(timestamp, legacy_timezone="UTC")
        except (TypeError, ValueError, OSError):
            continue
        if start_date <= day <= min(end_date, get_expected_latest_market_date(provider='massive').isoformat()) and close_value > 0:
            if day in price_map and price_map[day] != close_value:return {}
            price_map[day] = close_value
    return dict(sorted(price_map.items()))


def _extract_volume_series_from_massive_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("results")
    if not isinstance(rows, list):
        return {}

    volume_map: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        timestamp = row.get("t")
        volume_raw = row.get("v")
        try:
            volume_value = float(volume_raw)
            day = _massive_daily_date(timestamp, legacy_timezone="UTC")
        except (TypeError, ValueError, OSError):
            continue
        if start_date <= day <= min(end_date, get_expected_latest_market_date(provider='massive').isoformat()) and volume_value > 0:
            if day in volume_map and volume_map[day] != volume_value:return {}
            volume_map[day] = volume_value
    return dict(sorted(volume_map.items()))


def _extract_price_bars_from_massive_payload(
    payload: Any,
    start_date: str,
    end_date: str,
    *,
    provider_symbol: str | None = None,
) -> dict[str, EodPriceBar]:
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("results")
    if not isinstance(rows, list):
        return {}

    bars: dict[str, EodPriceBar] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            day = _massive_daily_date(row.get("t"), legacy_timezone="UTC")
        except (TypeError, ValueError, OSError):
            continue
        if day < start_date or day > min(end_date, get_expected_latest_market_date(provider='massive').isoformat()):
            continue
        if day in bars:return {}
        close_value = _float_or_none(row.get("c"))
        if close_value is None:
            continue
        volume_value = _float_or_none(row.get("v"))
        bars[day] = EodPriceBar(
            date=day,
            close=close_value,
            volume=volume_value,
            adjusted_close=close_value,
            raw_close=None,
            open_price=_float_or_none(row.get("o")),
            high_price=_float_or_none(row.get("h")),
            low_price=_float_or_none(row.get("l")),
            price_source="massive",
            provider_symbol=provider_symbol,
            adjustment_status="adjusted",
        )
    return dict(sorted(bars.items()))


def _extract_dividend_series_from_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    dividends: dict[str, float] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or row.get("exDividendDate") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date < start_date or row_date > end_date:
            continue
        dividend = _float_or_none(row.get("adjDividend") or row.get("dividend") or row.get("cashAmount"))
        if dividend is not None:
            dividends[row_date] = dividends.get(row_date, 0.0) + dividend
    return dict(sorted(dividends.items()))


def _split_price_adjustment_factor(row: dict[str, Any]) -> float | None:
    numerator = _float_or_none(row.get("numerator"))
    denominator = _float_or_none(row.get("denominator"))
    if numerator and denominator:
        return denominator / numerator

    ratio = str(row.get("ratio") or row.get("splitRatio") or "").strip()
    if not ratio:
        return None
    for separator in (":", "/"):
        if separator not in ratio:
            continue
        left, right = [part.strip() for part in ratio.split(separator, 1)]
        numerator = _float_or_none(left)
        denominator = _float_or_none(right)
        if numerator and denominator:
            return denominator / numerator
    return _float_or_none(row.get("splitCoefficient") or row.get("split_coefficient"))


def _extract_split_factor_series_from_payload(payload: Any, start_date: str, end_date: str) -> dict[str, float]:
    split_factors: dict[str, float] = {}
    for row in _rows_from_series_payload(payload):
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or row.get("splitDate") or "").strip()[:10]
        if not _is_valid_yyyy_mm_dd(row_date) or row_date < start_date or row_date > end_date:
            continue
        factor = _split_price_adjustment_factor(row)
        if factor is not None and factor > 0 and abs(factor - 1.0) > 0.0000001:
            split_factors[row_date] = split_factors.get(row_date, 1.0) * factor
    return dict(sorted(split_factors.items()))


def _fetch_provider_corporate_actions(
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    allow_user_request: bool = False,
) -> tuple[dict[str, float], dict[str, float]]:
    if massive_stocks_selected():
        if _is_foreground_request_context() and not allow_user_request:
            raise MassiveStocksError('page_fetch_blocked')
        return MassiveStocksClient().actions(symbol, start_date, end_date)
    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        return {}, {}

    for candidate_symbol in symbol_variants(symbol):
        dividend_payload = _fetch_provider_eod_payload(
            "dividends",
            candidate_symbol,
            start_date,
            end_date,
            api_key,
            allow_user_request=allow_user_request,
        )
        split_payload = _fetch_provider_eod_payload(
            "splits",
            candidate_symbol,
            start_date,
            end_date,
            api_key,
            allow_user_request=allow_user_request,
        )
        dividends = _extract_dividend_series_from_payload(dividend_payload, start_date, end_date)
        split_factors = _extract_split_factor_series_from_payload(split_payload, start_date, end_date)
        if dividends or split_factors:
            return dividends, split_factors
    return {}, {}


def _fetch_provider_split_actions(
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    allow_user_request: bool = False,
) -> dict[str, float]:
    """Fetch only splits for price-return reconstruction; dividends are excluded."""
    if massive_stocks_selected():
        if _is_foreground_request_context() and not allow_user_request:
            raise MassiveStocksError('page_fetch_blocked')
        return MassiveStocksClient().actions(symbol, start_date, end_date, splits_only=True)[1]
    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        return {}
    for candidate_symbol in symbol_variants(symbol):
        payload = _fetch_provider_eod_payload(
            "splits",
            candidate_symbol,
            start_date,
            end_date,
            api_key,
            allow_user_request=allow_user_request,
        )
        split_factors = _extract_split_factor_series_from_payload(payload, start_date, end_date)
        if split_factors:
            return split_factors
    return {}


def reconstruct_adjusted_price_bars(
    raw_bars: dict[str, EodPriceBar],
    *,
    dividends: dict[str, float] | None = None,
    split_factors: dict[str, float] | None = None,
    apply_split_factors: bool = False,
) -> dict[str, EodPriceBar]:
    days = sorted(raw_bars)
    if not days:
        return {}

    dividends = dividends or {}
    split_factors = split_factors or {}
    factors_by_prior_index: dict[int, float] = {}

    if apply_split_factors:
        for action_date, factor in split_factors.items():
            prior_index = bisect_left(days, action_date) - 1
            if prior_index >= 0 and factor > 0:
                factors_by_prior_index[prior_index] = factors_by_prior_index.get(prior_index, 1.0) * factor

    for action_date, dividend in dividends.items():
        prior_index = bisect_left(days, action_date) - 1
        if prior_index < 0 or dividend <= 0:
            continue
        prior_bar = raw_bars[days[prior_index]]
        prior_close = prior_bar.raw_close or prior_bar.close
        if prior_close <= 0 or dividend >= prior_close:
            continue
        factors_by_prior_index[prior_index] = factors_by_prior_index.get(prior_index, 1.0) * ((prior_close - dividend) / prior_close)

    reconstructed: dict[str, EodPriceBar] = {}
    cumulative_factor = 1.0
    for index in range(len(days) - 1, -1, -1):
        if index in factors_by_prior_index:
            cumulative_factor *= factors_by_prior_index[index]
        day = days[index]
        bar = raw_bars[day]
        raw_close = bar.raw_close or bar.close
        adjusted_close = raw_close * cumulative_factor
        reconstructed[day] = EodPriceBar(
            date=day,
            close=adjusted_close,
            volume=bar.volume,
            adjusted_close=adjusted_close,
            raw_close=raw_close,
            open_price=(bar.open_price * cumulative_factor) if bar.open_price is not None else None,
            high_price=(bar.high_price * cumulative_factor) if bar.high_price is not None else None,
            low_price=(bar.low_price * cumulative_factor) if bar.low_price is not None else None,
            split_coefficient=split_factors.get(day),
            dividend_amount=dividends.get(day),
            price_source=f"{bar.price_source or 'provider'}+corporate_actions",
            provider_symbol=bar.provider_symbol,
            adjustment_status="reconstructed_adjusted" if not apply_split_factors else "reconstructed_adjusted_with_splits",
        )
    return dict(sorted(reconstructed.items()))


def hydrate_split_adjusted_ohlc(
    db: Session,
    symbol: str,
    start_date: str,
    end_date: str,
) -> int:
    """Hydrate a single, explicit price-return basis for Outcomes/Strategies.

    Dividends are deliberately excluded. Historical OHLC values are adjusted
    only for split factors, preventing a split from creating a fake return
    while keeping the metric a price return rather than a total return.
    """
    raw_bars, provider_symbol = _fetch_provider_eod_price_bars(
        symbol,
        start_date,
        end_date,
        require_adjusted=False,
    )
    if not raw_bars:
        return 0
    split_factors = _fetch_provider_split_actions(
        provider_symbol or symbol,
        start_date,
        end_date,
    )
    bars = reconstruct_adjusted_price_bars(
        raw_bars,
        dividends={},
        split_factors=split_factors,
        apply_split_factors=True,
    )
    updated = 0
    for day, bar in bars.items():
        if _safe_cache_upsert(
            db,
            symbol.strip().upper(),
            day,
            bar.close,
            bar.volume,
            adjusted_close_value=bar.adjusted_close,
            raw_close_value=bar.raw_close,
            open_price_value=bar.open_price,
            high_price_value=bar.high_price,
            low_price_value=bar.low_price,
            split_coefficient_value=bar.split_coefficient,
            dividend_amount_value=bar.dividend_amount,
            price_source=bar.price_source,
            provider_symbol=provider_symbol or symbol,
            adjustment_status="split_adjusted_price_return",
        ):
            updated += 1
    db.commit()
    return updated


def _selected_massive_bars(symbol, start, end, *, adjusted, allow_user_request=False):
    if _is_foreground_request_context() and not allow_user_request:
        return {}, None
    for candidate in symbol_variants(symbol):
        # Walnut stores share classes with a dash; Massive uses a dot.
        provider_symbol = candidate.replace('-', '.') if len(candidate.rsplit('-', 1)[-1]) == 1 else candidate
        try:
            rows = MassiveStocksClient().bars(provider_symbol, start, end, adjusted=adjusted)
        except MassiveStocksError as exc:
            logger.warning('massive_history_unavailable symbol=%s reason=%s', symbol, exc)
            return {}, None
        bars = {}
        latest_complete = get_expected_latest_market_date().isoformat()
        for row in rows:
            try:
                day = _massive_daily_date(row['t'])
            except (KeyError, ValueError, TypeError, OverflowError, OSError):
                continue
            close = _number(row.get('c'), positive=True)
            if close is None or not start <= day <= min(end, latest_complete):
                continue
            if day in bars:
                logger.warning("massive_daily_interval_conflict symbol=%s date=%s", symbol, day)
                return {}, None
            bars[day] = EodPriceBar(date=day, close=close, volume=_number(row.get('v')),
                adjusted_close=close if adjusted else None, raw_close=None if adjusted else close,
                open_price=_number(row.get('o'), positive=True), high_price=_number(row.get('h'), positive=True),
                low_price=_number(row.get('l'), positive=True), price_source='massive', provider_symbol=provider_symbol,
                adjustment_status='split_adjusted_price_return' if adjusted else 'raw')
        if bars:
            return dict(sorted(bars.items())), provider_symbol
    return {}, None


def _fetch_massive_eod_price_volume_series(symbol: str, start_date: str, end_date: str) -> tuple[dict[str, float], dict[str, float], str | None]:
    api_key = (os.getenv("MASSIVE_API_KEY") or os.getenv("POLYGON_API_KEY") or "").strip()
    if not api_key:
        return {}, {}, None
    base_url = (
        os.getenv("MASSIVE_BASE_URL")
        or os.getenv("POLYGON_BASE_URL")
        or "https://api.massive.com"
    ).rstrip("/")

    best_map: dict[str, float] = {}
    best_volume_map: dict[str, float] = {}
    best_symbol: str | None = None
    for candidate_symbol in symbol_variants(symbol):
        path_symbol = quote(candidate_symbol, safe="")
        response = _fetch_with_backoff(
            f"{base_url}/v2/aggs/ticker/{path_symbol}/range/1/day/{start_date}/{end_date}",
            {
                "adjusted": "true",
                "sort": "asc",
                "limit": 50000,
                "apiKey": api_key,
            },
            retries=1,
        )
        if response is None or response.status_code != 200:
            continue
        try:
            payload = response.json()
        except ValueError:
            continue
        provider_map = _extract_close_series_from_massive_payload(payload, start_date, end_date)
        volume_map = _extract_volume_series_from_massive_payload(payload, start_date, end_date)
        if len(provider_map) > len(best_map):
            best_map = provider_map
            best_volume_map = volume_map
            best_symbol = candidate_symbol
        if provider_map and not is_sparse_daily_close_series(provider_map, start_date, end_date):
            return provider_map, volume_map, candidate_symbol
    return best_map, best_volume_map, best_symbol


def _fetch_massive_eod_price_bars(symbol: str, start_date: str, end_date: str) -> tuple[dict[str, EodPriceBar], str | None]:
    api_key = (os.getenv("MASSIVE_API_KEY") or os.getenv("POLYGON_API_KEY") or "").strip()
    if not api_key:
        return {}, None
    base_url = (
        os.getenv("MASSIVE_BASE_URL")
        or os.getenv("POLYGON_BASE_URL")
        or "https://api.massive.com"
    ).rstrip("/")

    best_bars: dict[str, EodPriceBar] = {}
    best_symbol: str | None = None
    for candidate_symbol in symbol_variants(symbol):
        path_symbol = quote(candidate_symbol, safe="")
        response = _fetch_with_backoff(
            f"{base_url}/v2/aggs/ticker/{path_symbol}/range/1/day/{start_date}/{end_date}",
            {
                "adjusted": "true",
                "sort": "asc",
                "limit": 50000,
                "apiKey": api_key,
            },
            retries=1,
        )
        if response is None or response.status_code != 200:
            continue
        try:
            payload = response.json()
        except ValueError:
            continue
        bars = _extract_price_bars_from_massive_payload(payload, start_date, end_date, provider_symbol=candidate_symbol)
        if len(bars) > len(best_bars):
            best_bars = bars
            best_symbol = candidate_symbol
        if bars and not is_sparse_daily_close_series({day: bar.close for day, bar in bars.items()}, start_date, end_date):
            return bars, candidate_symbol
    return best_bars, best_symbol


def _fetch_massive_eod_close_series(symbol: str, start_date: str, end_date: str) -> tuple[dict[str, float], str | None]:
    price_map, _volume_map, provider_symbol = _fetch_massive_eod_price_volume_series(symbol, start_date, end_date)
    return price_map, provider_symbol


def _fetch_provider_eod_price_volume_series(
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    allow_user_request: bool = False,
) -> tuple[dict[str, float], dict[str, float], str | None]:
    if massive_stocks_selected():
        bars, provider_symbol = _selected_massive_bars(symbol, start_date, end_date, adjusted=True, allow_user_request=allow_user_request)
        return ({day: bar.close for day, bar in bars.items()},
                {day: bar.volume for day, bar in bars.items() if bar.volume is not None}, provider_symbol)
    api_key = os.getenv("FMP_API_KEY", "").strip()

    best_map: dict[str, float] = {}
    best_volume_map: dict[str, float] = {}
    best_symbol: str | None = None
    saw_402 = False
    saw_429 = False

    if api_key:
        for candidate_symbol in symbol_variants(symbol):
            for endpoint in ("historical-price-eod/full", "historical-price-eod/light"):
                provider_payload = _fetch_provider_eod_payload(
                    endpoint,
                    candidate_symbol,
                    start_date,
                    end_date,
                    api_key,
                    allow_user_request=allow_user_request,
                )
                if provider_payload is None:
                    continue
                status_code = getattr(provider_payload, "status_code", 200)
                if status_code == 402:
                    saw_402 = True
                    break
                if status_code == 429:
                    saw_429 = True
                    break
                if status_code != 200:
                    continue

                provider_map = _extract_close_series_from_payload(provider_payload, start_date, end_date)
                volume_map = _extract_volume_series_from_payload(provider_payload, start_date, end_date)
                if len(provider_map) > len(best_map) or (
                    len(provider_map) == len(best_map) and len(volume_map) > len(best_volume_map)
                ):
                    best_map = provider_map
                    best_volume_map = volume_map
                    best_symbol = candidate_symbol
                if (
                    provider_map
                    and not _series_has_stale_tail(provider_map, end_date)
                    and not is_sparse_daily_close_series(provider_map, start_date, end_date)
                ):
                    return provider_map, volume_map, candidate_symbol

    if saw_402:
        logger.info("price_lookup provider plan did not cover dense history symbol=%s", symbol)
    if saw_429:
        logger.info("price_lookup provider rate-limited dense history symbol=%s", symbol)
    if best_map and _series_has_stale_tail(best_map, end_date):
        logger.warning(
            "price_lookup provider dense history stale tail symbol=%s provider_symbol=%s latest=%s expected=%s",
            symbol,
            best_symbol,
            max(best_map),
            end_date,
        )
    massive_map, massive_volume_map, massive_symbol = _fetch_massive_eod_price_volume_series(symbol, start_date, end_date)
    if len(massive_map) > len(best_map) or (
        massive_map
        and _series_has_stale_tail(best_map, end_date)
        and not _series_has_stale_tail(massive_map, end_date)
    ):
        return massive_map, massive_volume_map, massive_symbol
    return best_map, best_volume_map, best_symbol


def _fetch_provider_eod_price_bars(
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    allow_user_request: bool = False,
    require_adjusted: bool = False,
) -> tuple[dict[str, EodPriceBar], str | None]:
    if massive_stocks_selected():
        return _selected_massive_bars(symbol, start_date, end_date, adjusted=require_adjusted, allow_user_request=allow_user_request)
    api_key = os.getenv("FMP_API_KEY", "").strip()

    best_bars: dict[str, EodPriceBar] = {}
    best_symbol: str | None = None
    if require_adjusted:
        massive_bars, massive_symbol = _fetch_massive_eod_price_bars(symbol, start_date, end_date)
        if massive_bars:
            return massive_bars, massive_symbol

    if api_key:
        for candidate_symbol in symbol_variants(symbol):
            for endpoint in ("historical-price-eod/full", "historical-price-eod/light"):
                provider_payload = _fetch_provider_eod_payload(
                    endpoint,
                    candidate_symbol,
                    start_date,
                    end_date,
                    api_key,
                    allow_user_request=allow_user_request,
                )
                if provider_payload is None or getattr(provider_payload, "status_code", 200) != 200:
                    continue
                bars = _extract_price_bars_from_payload(
                    provider_payload,
                    start_date,
                    end_date,
                    price_source=f"fmp:{endpoint}",
                    provider_symbol=candidate_symbol,
                )
                if require_adjusted:
                    bars = {day: bar for day, bar in bars.items() if bar.adjusted_close is not None}
                if len(bars) > len(best_bars):
                    best_bars = bars
                    best_symbol = candidate_symbol
                if bars and not _series_has_stale_tail({day: bar.close for day, bar in bars.items()}, end_date):
                    return bars, candidate_symbol

    if not require_adjusted:
        massive_bars, massive_symbol = _fetch_massive_eod_price_bars(symbol, start_date, end_date)
        if len(massive_bars) > len(best_bars):
            return massive_bars, massive_symbol
    return best_bars, best_symbol


def _fetch_provider_eod_close_series(symbol: str, start_date: str, end_date: str) -> tuple[dict[str, float], str | None]:
    price_map, _volume_map, provider_symbol = _fetch_provider_eod_price_volume_series(symbol, start_date, end_date)
    return price_map, provider_symbol


def get_intraday_chart_series_with_fallback(
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    limit_days: int = 1,
    allow_user_request: bool = False,
) -> list[dict[str, float | str | None]]:
    """Return short-range 1-minute chart points from the selected stock provider."""
    status, normalized_symbol, _ = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return []

    start_key = (start_date or "")[:10]
    end_key = (end_date or "")[:10]
    if not _is_valid_yyyy_mm_dd(start_key) or not _is_valid_yyyy_mm_dd(end_key):
        return []
    if start_key > end_key:
        start_key, end_key = end_key, start_key

    if massive_stocks_selected():
        if _is_foreground_request_context() and not allow_user_request:
            return []
        try:
            rows = MassiveStocksClient().bars(normalized_symbol, start_key, end_key, interval='minute')
        except MassiveStocksError as exc:
            logger.warning('massive_intraday_unavailable symbol=%s reason=%s', normalized_symbol, exc)
            return []
        points = {}
        for row in rows:
            try:
                observed = datetime.fromtimestamp(float(row['t']) / 1000, tz=timezone.utc)
            except (KeyError, ValueError, TypeError, OverflowError, OSError):
                continue
            session_day = observed.astimezone(ZoneInfo('America/New_York')).date().isoformat()
            close = _number(row.get('c'), positive=True)
            if observed > datetime.now(timezone.utc) or close is None or not start_key <= session_day <= end_key:
                continue
            timestamp = observed.strftime('%Y-%m-%dT%H:%M:%SZ')
            points[timestamp] = (session_day, {'date': timestamp, 'close': close,
                'open': _number(row.get('o'), positive=True) or close,
                'high': _number(row.get('h'), positive=True) or close,
                'low': _number(row.get('l'), positive=True) or close, 'volume': _number(row.get('v'))})
        keep_days = set(sorted({day for day, _ in points.values()})[-max(1, int(limit_days or 1)):])
        return [point for _, (day, point) in sorted(points.items()) if day in keep_days]

    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        record_fallback(category="price:historical-chart/1min", symbol=normalized_symbol, reason="provider_disabled")
        return []

    best_points: list[dict[str, float | str | None]] = []
    best_symbol: str | None = None
    for candidate_symbol in symbol_variants(normalized_symbol):
        provider_payload = _fetch_provider_eod_payload(
            "historical-chart/1min",
            candidate_symbol,
            start_key,
            end_key,
            api_key,
            allow_user_request=allow_user_request,
        )
        if provider_payload is None:
            continue
        status_code = getattr(provider_payload, "status_code", 200)
        if status_code != 200:
            continue
        provider_points = _extract_intraday_chart_points_from_payload(
            provider_payload,
            start_key,
            end_key,
            limit_days=limit_days,
        )
        if len(provider_points) > len(best_points):
            best_points = provider_points
            best_symbol = candidate_symbol
        if provider_points:
            break

    if best_points:
        logger.info(
            "price_lookup intraday chart hydrated symbol=%s provider_symbol=%s points=%s start=%s end=%s limit_days=%s",
            normalized_symbol,
            best_symbol or normalized_symbol,
            len(best_points),
            start_key,
            end_key,
            limit_days,
        )
    else:
        record_fallback(category="price:historical-chart/1min", symbol=normalized_symbol, reason="no_data")
    return best_points


def get_daily_close_series_with_fallback(
    db: Session,
    symbol: str,
    start_date: str,
    end_date: str,
    *,
    release_connection_before_provider: bool = False,
) -> dict[str, float]:
    """Return chart-grade daily EOD history, hydrating sparse cache from provider when possible."""
    status, normalized_symbol, _ = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {}

    start_key = (start_date or "")[:10]
    end_key = (end_date or "")[:10]
    if not _is_valid_yyyy_mm_dd(start_key) or not _is_valid_yyyy_mm_dd(end_key):
        return {}
    if start_key > end_key:
        start_key, end_key = end_key, start_key

    cached_map = get_eod_close_series(db, normalized_symbol, start_key, end_key)
    cached_volume_map = get_eod_volume_series(db, normalized_symbol, start_key, end_key) if cached_map else {}
    cached_volume_incomplete = _price_series_missing_volumes(cached_map, cached_volume_map)
    cached_tail_stale = _series_has_stale_tail(cached_map, end_key)
    if (
        cached_map
        and not cached_tail_stale
        and not is_sparse_daily_close_series(cached_map, start_key, end_key)
        and not cached_volume_incomplete
    ):
        return cached_map

    if _is_foreground_request_context():
        _release_read_transaction(db, reason="price_series_foreground_enqueue")
        _enqueue_eod_refresh(
            normalized_symbol,
            reason="missing_volume_series" if cached_volume_incomplete else "stale_or_missing_series",
            window_key=f"{start_key}:{end_key}",
        )
        return cached_map

    if release_connection_before_provider:
        _release_read_transaction(db, reason="price_series_provider_fetch")

    provider_map, provider_volume_map, provider_symbol = _fetch_provider_eod_price_volume_series(normalized_symbol, start_key, end_key)
    if provider_map and _series_has_stale_tail(provider_map, end_key):
        tail_start = (date.fromisoformat(max(provider_map)) + timedelta(days=1)).isoformat()
        tail_window_start = max(tail_start, (date.fromisoformat(end_key) - timedelta(days=45)).isoformat())
        tail_map, tail_volume_map, tail_symbol = _fetch_provider_eod_price_volume_series(normalized_symbol, tail_window_start, end_key)
        if tail_map:
            provider_map = {**provider_map, **tail_map}
            provider_volume_map = {**provider_volume_map, **tail_volume_map}
            provider_symbol = tail_symbol or provider_symbol
    if provider_map:
        cache_symbol = normalized_symbol if massive_stocks_selected() else provider_symbol or normalized_symbol
        wrote_any = False
        for day, close_value in provider_map.items():
            metadata = ({'adjusted_close_value': close_value, 'price_source': 'massive',
                         'provider_symbol': provider_symbol, 'adjustment_status': 'split_adjusted_price_return'}
                        if massive_stocks_selected() else {})
            wrote_any = _safe_cache_upsert(db, cache_symbol, day, close_value, provider_volume_map.get(day), **metadata) or wrote_any
        if wrote_any:
            try:
                db.commit()
            except Exception:
                db.rollback()
                logger.warning(
                    "price_lookup dense history cache commit failed symbol=%s provider_symbol=%s",
                    normalized_symbol,
                    cache_symbol,
                    exc_info=True,
                )
        if len(provider_map) >= len(cached_map) or cached_tail_stale or cached_volume_incomplete:
            logger.info(
                "price_lookup dense history hydrated symbol=%s provider_symbol=%s cached_points=%s provider_points=%s start=%s end=%s",
                normalized_symbol,
                cache_symbol,
                len(cached_map),
                len(provider_map),
                start_key,
                end_key,
            )
            return provider_map

    return cached_map


def get_daily_volume_series_from_provider(
    symbol: str,
    start_date: str,
    end_date: str,
) -> dict[str, float]:
    """Return daily volume observations from the same FMP EOD history source used for chart hydration."""
    status, normalized_symbol, _ = classify_symbol(symbol)
    if status != "eligible" or not normalized_symbol:
        return {}

    start_key = (start_date or "")[:10]
    end_key = (end_date or "")[:10]
    if not _is_valid_yyyy_mm_dd(start_key) or not _is_valid_yyyy_mm_dd(end_key):
        return {}
    if start_key > end_key:
        start_key, end_key = end_key, start_key

    if massive_stocks_selected():
        return _fetch_provider_eod_price_volume_series(normalized_symbol, start_key, end_key)[1]

    api_key = os.getenv("FMP_API_KEY", "").strip()
    if not api_key:
        return {}

    best_map: dict[str, float] = {}
    for candidate_symbol in symbol_variants(normalized_symbol):
        provider_payload = _fetch_provider_eod_payload(
            "historical-price-eod/full",
            candidate_symbol,
            start_key,
            end_key,
            api_key,
        )
        if provider_payload is None or getattr(provider_payload, "status_code", 200) != 200:
            continue
        provider_map = _extract_volume_series_from_payload(provider_payload, start_key, end_key)
        if len(provider_map) > len(best_map):
            best_map = provider_map
        if len(provider_map) >= 30:
            return provider_map
    return best_map
