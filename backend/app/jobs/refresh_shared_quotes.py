"""Maintain index membership and shared delayed quotes without building map tiles."""
from datetime import datetime, timezone
import logging
from zoneinfo import ZoneInfo

from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from app.clients.massive_stocks import selected as massive_stocks_selected
from app.db import SessionLocal
from app.models import Security
from app.services.index_memberships import (
    INDEX_UNIVERSES,
    active_index_membership_snapshot,
    refresh_due_wikipedia_memberships,
)
from app.services.quote_lookup import get_current_prices_meta_db
from app.utils.symbols import normalize_symbol

logger = logging.getLogger(__name__)
# Retain the prior per-universe ceiling, including for broad fund classifications.
MAX_SYMBOLS = 800
ETF_ASSET_CLASS_VALUES = {
    "etf",
    "etfs",
    "etf_fund",
    "etf fund",
    "fund",
    "mutual fund",
    "exchange traded fund",
    "exchange-traded fund",
}


def is_market_hours(now: datetime | None = None) -> bool:
    local_now = (now or datetime.now(timezone.utc)).astimezone(ZoneInfo("America/New_York"))
    if local_now.weekday() >= 5:
        return False
    market_open = local_now.replace(hour=9, minute=30, second=0, microsecond=0)
    market_close = local_now.replace(hour=16, minute=15, second=0, microsecond=0)
    return market_open <= local_now <= market_close


def _resolve_etf_universe_symbols(db: Session) -> list[str]:
    asset_class = func.lower(func.coalesce(Security.asset_class, ""))
    security_name = func.lower(func.coalesce(Security.name, ""))
    rows = db.execute(
        select(Security.symbol)
        .where(
            Security.symbol.is_not(None),
            or_(
                asset_class.in_(ETF_ASSET_CLASS_VALUES),
                security_name.like("% etf%"),
                security_name.like("% exchange traded fund%"),
                security_name.like("% exchange-traded fund%"),
            ),
        )
        .order_by(Security.symbol.asc())
        .limit(MAX_SYMBOLS)
    ).scalars()
    return sorted({normalized for symbol in rows if (normalized := normalize_symbol(symbol))})


def refresh_shared_quotes(db: Session) -> dict[str, int]:
    if not massive_stocks_selected():
        return {"symbols": 0, "quotes": 0}

    symbols = set(_resolve_etf_universe_symbols(db))
    for code in INDEX_UNIVERSES:
        snapshot = active_index_membership_snapshot(db, code)
        if snapshot.supported:
            symbols.update(snapshot.symbols[:MAX_SYMBOLS])

    # A company can belong to both indices. Fetch each symbol at most once.
    if not symbols:
        return {"symbols": 0, "quotes": 0}
    quotes = get_current_prices_meta_db(
        db, sorted(symbols), lane="background_quote", max_network_fetch=len(symbols),
        release_connection_before_fetch=True,
    )
    return {"symbols": len(symbols), "quotes": len(quotes)}


def run() -> None:
    if not is_market_hours():
        return
    with SessionLocal() as db:
        reviewed = refresh_due_wikipedia_memberships(db)
        logger.info("membership_checks results=%s", [result.__dict__ for result in reviewed])
        logger.info("shared_quote_refresh results=%s", refresh_shared_quotes(db))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
