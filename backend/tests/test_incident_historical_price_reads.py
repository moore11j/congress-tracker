"""Point-in-time reads across the December 7 Massive daily-bar transition."""
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.models import ConfirmationScoreSnapshot, OutcomeEntry, OutcomeHorizonObservation, PriceCache, QuoteCache
from app.services import confirmation_score, outcome_ledger
from app.services.chart_session_returns import intraday_session_returns
from app.services.feed_pnl_enrichment import _cached_entry_close
from app.services.market_pressure_ingest import _previous_closes
from app.services.outcome_integrity import (
    canonical_price_path, entry_price_invariant, materialize_outcome_horizons, regular_session_price,
)
from app.services.strategy_prices import position_prices
from app.services.backtesting.queries import load_price_histories
from app.services.research_memory_market import market_context


NY = ZoneInfo("America/New_York")
FRIDAY = date(2026, 12, 4)
SUNDAY = date(2026, 12, 6)
MONDAY = date(2026, 12, 7)


@pytest.fixture
def db():
    engine = create_engine("sqlite://")
    for model in (PriceCache, ConfirmationScoreSnapshot, QuoteCache):
        model.__table__.create(engine)
    with Session(engine) as session:
        for symbol, source in (("NBIS", "massive"), ("NVDA", "massive+corporate_actions"), ("IBM", "legacy")):
            for day, close in ((FRIDAY, 101.65), (SUNDAY, 93.71), (MONDAY, 93.71)):
                session.add(PriceCache(symbol=symbol, date=day.isoformat(), close=close, price_source=source,
                                       adjustment_status='split_adjusted_price_return', open_price=100, low_price=90, high_price=110))
        session.commit()
        yield session
    engine.dispose()


def test_date_only_backtest_and_outcome_keep_friday_for_sunday(db):
    symbols = ["NBIS", "NVDA", "IBM"]
    histories = load_price_histories(db, symbols, FRIDAY, SUNDAY)
    for symbol in symbols[:2]:
        assert histories[symbol] == {"2026-12-04": 101.65}
        assert outcome_ledger._price_on_or_before(db, symbol, SUNDAY).date == FRIDAY.isoformat()
        assert outcome_ledger._price_on_or_after(db, symbol, SUNDAY).date == MONDAY.isoformat()
    assert histories["IBM"]["2026-12-06"] == 93.71
    assert outcome_ledger._price_on_or_before(db, "IBM", SUNDAY).date == SUNDAY.isoformat()


@pytest.mark.parametrize("cutoff, expected_day", [
    (datetime(2026, 12, 7, 17, tzinfo=NY), FRIDAY),
    (datetime(2026, 12, 7, 20, 14, 59, tzinfo=NY), FRIDAY),
    (datetime(2026, 12, 7, 20, 15, tzinfo=NY), MONDAY),
])
def test_as_of_research_and_confirmation_snapshot_use_available_close(db, cutoff, expected_day):
    thesis = SimpleNamespace(ticker_at_creation="NBIS", security_id=1)
    context = market_context(db, thesis, cutoff, historical=True)
    close, price_at, _, day = outcome_ledger._latest_reference_price(
        db, "NBIS", as_of_date=MONDAY, as_of_at=cutoff
    )
    expected_at = (datetime(2026, 12, 7, 20, 15, tzinfo=NY) if expected_day == MONDAY
                   else datetime(2026, 12, 4, 16, tzinfo=NY))
    assert day == expected_day
    assert context["price"] == close == (93.71 if expected_day == MONDAY else 101.65)
    assert datetime.fromisoformat(context["price_as_of"]) == price_at == expected_at


def test_batch_confirmation_uses_only_available_market_observations(db):
    times = [datetime(2026, 12, 7, hour, minute, tzinfo=NY) for hour, minute in ((17, 0), (20, 15))]
    before, after = [confirmation_score._price_volume_sources(db, ["NBIS"], "SPY", 7, clock) for clock in times]
    assert "NBIS" not in before
    assert after["NBIS"].direction == "bearish"


def test_single_confirmation_requests_only_dates_available_at_calculation(db, monkeypatch):
    monkeypatch.setenv("STOCK_PRICE_PROVIDER", "massive")
    monkeypatch.delenv("PRICE_HISTORY_EOD_READY_HOUR_ET", raising=False)
    requests = []

    def load_prices(db, symbol, start, end):
        requests.append(end)
        return {"2026-12-03": 100, "2026-12-04": 101}

    monkeypatch.setattr(confirmation_score, "get_daily_close_series_with_fallback", load_prices)
    clock = datetime(2026, 12, 7, 22, tzinfo=timezone.utc)
    confirmation_score._price_volume_source(db, "NBIS", "SPY", 7, clock)
    assert requests == [FRIDAY.isoformat(), FRIDAY.isoformat()]


def test_legacy_source_keeps_regular_session_clock(db):
    cutoff = datetime(2026, 12, 7, 17, tzinfo=NY)
    thesis = SimpleNamespace(ticker_at_creation="IBM", security_id=2)
    context = market_context(db, thesis, cutoff, historical=True)
    assert context["price"] == 93.71
    assert datetime.fromisoformat(context["price_as_of"]) == datetime(2026, 12, 7, 16, tzinfo=NY)

def test_market_pressure_feed_and_strategy_all_use_friday_for_sunday(db):
    assert _previous_closes(db, ["NBIS", "IBM"], MONDAY) == {
        "NBIS": ("2026-12-04", 101.65), "IBM": ("2026-12-06", 93.71),
    }
    assert _cached_entry_close(db, "NBIS", SUNDAY.isoformat()).date == FRIDAY.isoformat()
    result = position_prices(db, symbol="NBIS", entry_date=FRIDAY, as_of=SUNDAY)
    assert result["lastPrice"] == 101.65 and result["priceAsOfDate"] == FRIDAY.isoformat()


def test_outcomes_and_strategies_hold_unverified_regular_open(db):
    clock = datetime(2026, 12, 7, 9, 30, tzinfo=NY)
    for symbol in ("NBIS", "NVDA", "IBM"):
        row = db.get(PriceCache, (symbol, MONDAY.isoformat()))
        available = symbol == "IBM"
        assert (regular_session_price(row, "open") is not None) == available
        assert entry_price_invariant(row, Decimal("100"), clock, clock) == available
        result = position_prices(db, symbol=symbol, entry_date=MONDAY, as_of=MONDAY)
        assert result["entryPrice"] == (100 if available else None)
        assert result["lastPrice"] == 93.71
    assert regular_session_price(db.get(PriceCache, ("NBIS", FRIDAY.isoformat())), "open") == 100


def test_after_hours_chart_cannot_label_daily_overnight_close_regular(db):
    monday = {"date": "2026-12-07T17:00:00-05:00", "close": 98}
    tuesday = {"date": "2026-12-08T10:30:00-05:00", "close": 99}
    overnight = intraday_session_returns(db, "NBIS", monday, selected_massive=True)
    assert overnight["previous_close"] == 101.65
    assert overnight["regular_session_price"] is None
    assert overnight["extended_hours_change"] is None
    next_day = intraday_session_returns(db, "NBIS", tuesday, selected_massive=True)
    assert next_day["previous_close"] is None and next_day["regular_session_price"] == 99
    legacy = intraday_session_returns(db, "IBM", monday, selected_massive=False)
    assert legacy["regular_session_price"] == 93.71


@pytest.mark.parametrize("security, benchmark, supported", [
    ("NBIS", "IBM", False), ("IBM", "NBIS", False), ("IBM", "IBM", True),
])
@pytest.mark.parametrize("at_open", [False, True], ids=["pre_open", "opening_cutoff"])
def test_horizon_requires_regular_close_for_each_leg(db, security, benchmark, supported, at_open):
    for model in (OutcomeEntry, OutcomeHorizonObservation):
        model.__table__.create(db.get_bind())
    entry_at = datetime(2026, 11, 30, 9, 30, tzinfo=NY)
    # Only an event known before the open can use this same-session entry.
    event_at = entry_at if at_open else entry_at.replace(minute=29)
    entry = OutcomeEntry(
        snapshot_id=20, security_id=1, ticker_at_time=security, entry_key="pretransition",
        qualifying_event_at=event_at, evidence_cutoff_at=event_at, entry_session_date=entry_at.date(),
        entry_price=100, entry_price_at=entry_at, entry_price_type="official_open",
        entry_price_source="legacy", adjustment_type="split_adjusted_price_return",
        benchmark_symbol=benchmark, benchmark_entry_price=100, benchmark_entry_price_at=entry_at,
        benchmark_price_source="legacy", methodology_version="existing", audit_version="existing",
    )
    db.add(entry)
    db.flush()
    horizons = materialize_outcome_horizons(db, entry, as_of=MONDAY)
    path = canonical_price_path(db, entry.snapshot_id, horizon_days=7)
    if at_open:
        assert horizons == []
        assert path is None
        return
    assert path is not None
    point = next((p for p in path["points"] if p["session_date"] == MONDAY.isoformat()), None)
    if supported:
        assert len(horizons) == 1 and horizons[0].price_type == "official_close"
        assert horizons[0].security_price_at == datetime(2026, 12, 7, 16, tzinfo=NY)
        assert horizons[0].benchmark_price_at == horizons[0].security_price_at
        assert point["date"] == horizons[0].security_price_at.isoformat()
    else:
        assert horizons == [] and point is None
    assert any(p["session_date"] == FRIDAY.isoformat() for p in path["points"])
