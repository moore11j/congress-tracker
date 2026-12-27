from datetime import datetime, timezone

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
