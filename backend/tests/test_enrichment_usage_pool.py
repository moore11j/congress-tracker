"""Exercise the actual SQLAlchemy checkout limit, independent of Fly."""
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from app import db
from app.models import DataEnrichmentJob, ProviderUsageEvent
from app.services import data_enrichment_queue as queue, provider_usage as usage


@pytest.fixture
def two_slots(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'queue.db'}", poolclass=QueuePool,
                           pool_size=2, max_overflow=0, pool_timeout=.03)
    db.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False)
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "SessionLocal", factory)
    monkeypatch.setattr(queue, "SessionLocal", factory)
    monkeypatch.setenv("FMP_PERSIST_USAGE_EVENTS", "true")
    monkeypatch.setenv("ENRICHMENT_QUEUE_ENABLED", "true")
    monkeypatch.setenv("FMP_BACKGROUND_REFRESH_ENABLED", "true")
    monkeypatch.setattr(queue, "_enrichment_queue_pressure_guard_enabled", lambda: False)
    monkeypatch.setattr(usage, "_PERSIST_FAILURE_LOGGED", False)
    usage.reset_provider_usage()
    yield engine, factory
    usage.reset_provider_usage()
    assert engine.pool.checkedout() == 0
    engine.dispose()


@pytest.mark.parametrize("fail", [False, True])
def test_nested_refresh_persists_usage_after_returning_connection(two_slots, monkeypatch, fail):
    engine, factory = two_slots
    assert queue.enqueue_data_enrichment_job(job_type="quote", symbol="NBIS", reason="test")
    seen = []

    def refresh(session, job):
        session.execute(text("select 1"))
        with engine.connect():
            seen.append(engine.pool.checkedout())
            with usage.enrichment_usage_scope():
                usage.record_cache_hit(category="quote", symbol="NBIS")
                usage.record_cache_hit(category="quote", symbol="TEST")
            assert not usage._PERSIST_FAILURE_LOGGED
            assert usage.provider_usage_summary()["totals"]["cache_hits"] == 2
        if fail:
            raise RuntimeError("job failure")

    monkeypatch.setattr(queue, "_process_one", refresh)
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    result = queue.process_data_enrichment_jobs(limit=1)
    assert seen == [2]
    assert result["succeeded"] == int(not fail) and result["failed"] == int(fail)
    assert usage._ENRICHMENT_USAGE.get() is None
    assert not usage._PERSIST_FAILURE_LOGGED
    with factory() as session:
        rows = session.scalars(select(ProviderUsageEvent).order_by(ProviderUsageEvent.id)).all()
        assert [r.symbol for r in rows] == ["NBIS", "TEST"]
        assert all(r.source == "scheduled_job" and r.created_at >= started for r in rows)
        assert session.scalar(select(DataEnrichmentJob.status)) == ("queued" if fail else "done")


def test_no_contention_keeps_immediate_persistence(two_slots):
    _, factory = two_slots
    with usage.enrichment_usage_scope():
        usage.record_cache_hit(category="quote", symbol="NBIS")
        with factory() as session:
            assert session.scalar(select(ProviderUsageEvent.symbol)) == "NBIS"


def test_disabled_logging_stays_disabled(two_slots, monkeypatch):
    engine, factory = two_slots
    monkeypatch.setenv("FMP_PERSIST_USAGE_EVENTS", "false")
    with usage.enrichment_usage_scope(), engine.connect(), engine.connect():
        usage.record_cache_hit(category="quote", symbol="NBIS")
    with factory() as session:
        assert session.scalar(select(ProviderUsageEvent.id)) is None
