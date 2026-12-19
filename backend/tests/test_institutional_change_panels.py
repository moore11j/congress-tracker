from datetime import date

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from app.models import InstitutionalPositionChange, Security, TickerMeta
from app.services import profile_overviews as profiles


def source_rows(symbols, mode):
    for i in range(symbols):
        for j, kind in enumerate(("new", "NEW_POSITION", "Exit", "exited", "increase")):
            if mode == "sparse" and i % 3 != j % 3:
                continue
            symbol = f"X{i}" if j % 2 else f"x{i}"
            amount = (i + 1) * (j + 3) * (-1 if j in (2, 3) else 1)
            if mode == "nulls" and i % 2 == 0:
                amount = None
            elif mode == "ties" and i < 14:
                amount = 10
            elif mode == "fraction":
                amount /= 7
            yield InstitutionalPositionChange(
                cik=str(j % 2), normalized_symbol=symbol, symbol=symbol, cusip=f"{i}-{j}",
                prev_value_usd=None if j % 2 else 0, curr_value_usd=amount,
                value_delta_usd=amount, change_type=kind, report_year=2026,
                report_quarter=2, filing_date=date(2026, 8, 3),
            )


@pytest.mark.parametrize("size,mode", [
    (0, "empty"), (1, "one"), (5, "nulls"), (11, "nulls"), (12, "full"),
    (19, "ties"), (60, "sparse"), (80, "fraction"), (128, "full"),
])
def test_same_rankings_and_values(size, mode):
    engine = create_engine("sqlite://")
    for table in (InstitutionalPositionChange, Security, TickerMeta):
        table.__table__.create(engine)
    with Session(engine) as db:
        db.add_all(list(source_rows(size, mode)))
        db.add(Security(symbol="X0", name="Example", asset_class="stock"))
        other = list(source_rows(1, "one"))
        for row in other:
            row.report_quarter = 1
            row.value_delta_usd = -1e12
        other[0].report_quarter = 2
        other[0].normalized_symbol = None
        other[0].cusip = "ignored"
        db.add_all(other)
        db.commit()
        old = profiles._institutional_position_changes
        expected = (old(db, 2026, 2), old(db, 2026, 2, change_types=("new", "new_position"), limit=8),
                    old(db, 2026, 2, change_types=("exit", "exited"), limit=8, descending=False))
        queries = []

        @event.listens_for(engine, "before_cursor_execute")
        def observe(conn, cursor, statement, params, ctx, many):
            if "institutional_position_changes" in statement:
                queries.append(statement)

        assert profiles._institutional_change_panels(db, 2026, 2) == expected
        if mode in ("full", "empty", "one"):
            assert len(queries) == 1
        if mode == "ties":
            assert len(queries) > 1
