import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from app.models import DataEnrichmentJob, TickerContextBundleCache
from app.services import data_enrichment_queue as queue
import app.main as main


@pytest.fixture
def setup(monkeypatch):
    engine = create_engine("sqlite:///:memory:")
    DataEnrichmentJob.__table__.create(engine)
    TickerContextBundleCache.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(queue, "SessionLocal", factory)
    monkeypatch.setenv("ENRICHMENT_QUEUE_ENABLED", "true")
    monkeypatch.setenv("FMP_BACKGROUND_REFRESH_ENABLED", "true")
    monkeypatch.setenv("DATA_ENRICHMENT_QUEUE_PER_JOB_GUARD_ENABLED", "false")
    monkeypatch.setattr(main, "_build_ticker_context_bundle", lambda **kwargs: {"status": "ok"})
    db = factory()
    now = datetime.now(timezone.utc)
    job = DataEnrichmentJob(job_type="ticker_context_bundle", symbol="NBIS",
        dedupe_key="receipt-test", priority=90, status="queued", attempts=0,
        max_attempts=3, next_run_at=now-timedelta(seconds=1))
    db.add(job)
    db.commit()
    yield db, job.id, now
    db.close()
    engine.dispose()


def add_cache(db, now, *, variant="valid"):
    from app.services.confirmation_score import CONFIRMATION_SCORING_VERSION
    payload = {"status": "ok", "confirmation_score_bundle": {"scoring_version": CONFIRMATION_SCORING_VERSION},
        "quote": {"current_price": 100, "stale": variant=="stale_quote"},
        "source_cards": {key: {} for key in ["price_volume", "fundamentals", "insiders", "congress", "government_contracts"]}}
    if variant=="incomplete": payload.pop("source_cards")
    db.add(TickerContextBundleCache(cache_key=main._ticker_context_bundle_cache_key("NBIS",
        user_segment="canonical", side="all", limit=3, lookback_days=main.CONFIRMATION_SIGNAL_WINDOW_DAYS),
        symbol="NBIS", user_segment="canonical", payload_json="{" if variant=="invalid" else json.dumps(payload),
        generated_at=now-timedelta(seconds=20), stale_after=now+timedelta(seconds=-1 if variant=="stale" else 180),
        expires_at=now+timedelta(seconds=-1 if variant=="expired" else 3600)))
    db.commit()


@pytest.mark.parametrize("variant", ["missing", "stale", "expired", "invalid", "incomplete", "stale_quote"])
def test_successful_builder_without_usable_output_retries_not_done(setup, variant):
    db, identifier, now = setup
    if variant!="missing": add_cache(db, now, variant=variant)
    result = queue.process_data_enrichment_jobs(limit=1)
    assert result == {"processed": 1, "succeeded": 0, "failed": 1, "skipped": 0}
    db.expire_all()
    row = db.get(DataEnrichmentJob, identifier)
    assert (row.status, row.attempts, row.reason)==("queued", 1, "ticker_bundle_not_prepared")
    assert row.next_run_at.replace(tzinfo=timezone.utc)>now


def test_usable_durable_output_is_done(setup):
    db, identifier, now = setup
    add_cache(db, now)
    assert queue.process_data_enrichment_jobs(limit=1)["succeeded"]==1
    db.expire_all()
    assert db.get(DataEnrichmentJob, identifier).status=="done"


def test_output_failure_honors_existing_attempt_ceiling(setup):
    db, identifier, now = setup
    db.get(DataEnrichmentJob, identifier).attempts=2
    db.commit()
    assert queue.process_data_enrichment_jobs(limit=1)["failed"]==1
    db.expire_all()
    assert db.get(DataEnrichmentJob, identifier).status=="failed"
    assert db.get(DataEnrichmentJob, identifier).attempts==3
