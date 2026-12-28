from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db import Base
from app.main import feed
from app.models import Event


def test_recent_days_applies_to_insider_and_combined_feed():
    engine = create_engine("sqlite:///:memory:", future=True)
    Base.metadata.create_all(bind=engine)
    with Session(engine) as db:
        db.add(Event(id=1, event_type="insider_trade", source="sec_edgar", payload_json="{}",
                     ts=datetime.now(timezone.utc), event_date=datetime(2020, 1, 1, tzinfo=timezone.utc)))
        db.commit()
        for tape in ("insider", "all"):
            assert feed(db=db, tape=tape, limit=10, recent_days=30)["items"] == []
    engine.dispose()


def test_future_effective_dates_never_displace_current_disclosures(monkeypatch):
    engine = create_engine("sqlite:///:memory:", future=True)
    Base.metadata.create_all(bind=engine)
    now = datetime.now(timezone.utc)
    monkeypatch.setattr("app.main.get_current_prices_db", lambda *a, **kw: {})
    with Session(engine) as db:
        for i, offset in enumerate((2, 1, -1, -2), 1):
            stamp = now + timedelta(hours=offset)
            db.add(Event(id=i, event_type="insider_trade", source="fmp", symbol="TEST",
                         payload_json="{}", ts=stamp if i % 2 else now - timedelta(days=1),
                         event_date=None if i % 2 else stamp))
        db.commit()
        for tape in ("insider", "all"):
            for days in (None, 30):
                first = feed(db=db, tape=tape, limit=1, recent_days=days)
                assert [r["id"] for r in first["items"]] == [3]
                assert first["next_cursor"]
                second = feed(db=db, tape=tape, limit=1, recent_days=days, cursor=first["next_cursor"])
                assert [r["id"] for r in second["items"]] == [4]
                assert not second["next_cursor"]
        assert db.query(Event).count() == 4
    engine.dispose()
