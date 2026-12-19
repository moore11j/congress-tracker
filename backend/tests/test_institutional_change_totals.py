from datetime import date

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import Session

from app.models import InstitutionalPosition, InstitutionalPositionChange as Change
from app.services.profile_overviews import _institutional_activity


def test_one_read_per_quarter_preserves_counts_and_all_signed_values():
    engine = create_engine("sqlite://")
    Change.__table__.create(engine)
    InstitutionalPosition.__table__.create(engine)
    with Session(engine) as db:
        for i, (q, shares, value) in enumerate([
            (2, 1, 110), (2, -2, -125), (2, 0, 4.5), (2, None, 3),
            (2, 1, None), (1, -1, None), (3, 0, 0),
        ]):
            db.add(Change(cik=str(i), filing_date=date(2026, 11, 1), report_year=2026,
                          report_quarter=q, change_type="test", shares_delta=shares, value_delta_usd=value))
        db.commit()
        reads = []
        event.listen(engine, "before_cursor_execute", lambda *args: reads.append(args[2]))
        for year, quarter in [(2026, 2), (2026, 1), (2026, 3), (2025, 2)]:
            where = [Change.report_year == year, Change.report_quarter == quarter]
            old = (
                db.scalar(select(func.count()).where(*where, Change.shares_delta > 0)),
                db.scalar(select(func.count()).where(*where, Change.shares_delta < 0)),
                db.scalar(select(func.sum(Change.value_delta_usd)).where(*where)),
            )
            reads.clear()
            chart, totals = _institutional_activity(db, [], (year, quarter), (2026, 1))
            assert chart == []
            assert totals[year, quarter] == (0, None, *old)
            assert totals[2026, 1] == (0, None, 0, 1, None)
            assert len(reads) == 2
            assert sum("institutional_position_changes" in statement for statement in reads) == 1
