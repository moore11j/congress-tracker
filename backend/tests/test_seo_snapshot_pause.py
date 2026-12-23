from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db import Base


@pytest.fixture
def db():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session


@pytest.mark.parametrize("kind", ["ticker", "member", "insider"])
def test_batch_growth_hold_refreshes_only_published_keys(db, monkeypatch, kind):
    from argparse import Namespace
    from app.jobs import refresh_seo_snapshots as job
    from app.models import SeoEntitySnapshot

    args = Namespace(batch=True, include_existing=False, limit=250, entity_type=kind, entity_key=["EXPLICIT"])
    for key in ["A", "B", "C", "D"]:
        db.add(SeoEntitySnapshot(entity_type=kind if key != "D" else "other", entity_key=key,
                                 indexable=key != "C", title=key, canonical_path="/" + key,
                                 meta_description=key, generated_at=datetime.now(timezone.utc)))
    db.commit()
    def candidates(*args, **kwargs):
        return ["B", "NEW", "A", "C", "D"]
    monkeypatch.setattr(job, "list_seo_snapshot_batch_candidates", candidates)
    monkeypatch.delenv("SEO_SNAPSHOT_PAUSE_START_UTC", raising=False)
    assert job._selected_entity_keys(db, args, kind) == candidates()
    monkeypatch.setenv("SEO_SNAPSHOT_PAUSE_START_UTC", (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat())
    assert job._selected_entity_keys(db, args, kind) == []
    args.include_existing = True
    assert job._selected_entity_keys(db, args, kind) == ["B", "A"]
    args.batch = False
    assert job._selected_entity_keys(db, args, kind) == ["EXPLICIT"]


def test_growth_pause_expires_exactly_after_thirty_days(monkeypatch):
    from app.jobs.refresh_seo_snapshots import _expansion_paused

    start = datetime(2026, 12, 23, 18, 15, tzinfo=timezone.utc)
    monkeypatch.setenv("SEO_SNAPSHOT_PAUSE_START_UTC", "2026-12-23T18:15:00Z")
    assert not _expansion_paused(start - timedelta(microseconds=1))
    assert _expansion_paused(start)
    assert _expansion_paused(start + timedelta(days=30, microseconds=-1))
    assert not _expansion_paused(start + timedelta(days=30))


@pytest.mark.parametrize("invalid", ["no", "2026-12-23", "2026-12-23T18:15:00-08:00"])
def test_invalid_pause_stops_batch_selection(monkeypatch, invalid):
    from app.jobs.refresh_seo_snapshots import _expansion_paused

    monkeypatch.setenv("SEO_SNAPSHOT_PAUSE_START_UTC", invalid)
    with pytest.raises(ValueError):
        _expansion_paused()
