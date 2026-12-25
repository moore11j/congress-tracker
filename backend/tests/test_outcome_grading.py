from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from app.services.outcome_integrity import canonical_outcome_payload
from app.services.outcome_ledger import _benchmark_directionally_correct, _headline_directionally_correct


@pytest.mark.parametrize("side,move,spy", [("bullish", -2, -5), ("bearish", 2, 5), ("bullish", 0, -3)])
def test_spy_never_rescues_a_direction_miss(side, move, spy):
    assert _benchmark_directionally_correct(side, move, spy)
    assert not _headline_directionally_correct(side, move, spy)


def test_rebased_prices_are_held_without_overwriting_the_observation():
    entry = SimpleNamespace(entry_price=.03, benchmark_entry_price=100,
                            qualifying_event_at=datetime(2026, 9, 8, 12, tzinfo=timezone.utc),
                            entry_session_date=date(2026, 9, 8), adjustment_type="split_adjusted_price_return")
    day = date(2026, 12, 7)
    row = SimpleNamespace(horizon_days=90, target_date=day, security_session_date=day,
                          benchmark_session_date=day, security_price=4.15, security_return_pct=13733.333333,
                          benchmark_return_pct=0., benchmark_price=100., excess_return_pct=13733.333333,
                          adjustment_type=entry.adjustment_type, price_type="official_close",
                          security_price_at=datetime(2026,12,7,21,tzinfo=timezone.utc), audit_version="test")
    before = vars(row).copy()
    outcome = canonical_outcome_payload(entry, [row], as_of=day)["90D"]
    assert outcome["status"] == "under_review" and "return_pct" not in outcome
    assert vars(row) == before
    row.security_price, row.security_return_pct, row.excess_return_pct = .033, 10., 10.
    assert canonical_outcome_payload(entry, [row], as_of=day)["90D"]["status"] == "matured"
    row.benchmark_session_date = date(2026, 12, 8)
    assert canonical_outcome_payload(entry, [row], as_of=day)["90D"]["review_reason"] == "session_conflict"
