import hashlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from threading import Barrier
from time import sleep
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import main
from app.services import institutional_dashboard as dashboard, institutional_snapshot as snapshot


@pytest.mark.parametrize("paid", [False, True])
def test_summary_uses_landing_cache_without_returning_activity_or_mutating_it(monkeypatch, paid):
    monkeypatch.delenv(dashboard.PIN, raising=False)
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **kw: None)
    monkeypatch.setattr(main, "current_entitlements", lambda *a: SimpleNamespace(has_feature=lambda f: paid))
    original = {"activity": [{"event": "existing"}], "cards": [{"kind": "institutions", "locked": not paid}]}
    calls = []

    def cached(db, key, builder):
        calls.append(key)
        return original

    monkeypatch.setattr(main, "_cached_profile_overview_response", cached)
    result = main.profiles_summary(None, "insiders", 9, 3, False, None)
    assert result["activity"] == [] and result["cards"] == original["cards"]
    assert main.profiles_summary(None, "all", 25, 5, True, None)["activity"] == [{"event": "existing"}]
    assert calls == [("profiles_summary", "all", 25, paid, True, 5)] * 2


@pytest.mark.parametrize("scheduled", [True, False])
def test_pinned_warmup_preserves_both_summary_keys_and_locked_preview(monkeypatch, scheduled):
    monkeypatch.setenv(dashboard.PIN, dashboard.PRE_EXPANSION)
    monkeypatch.setenv("WALNUT_13F_HOLDINGS_DIR", "/pack")
    db = Mock()
    monkeypatch.setattr(main, "SessionLocal", lambda: db)
    monkeypatch.setattr(main, "_profile_prewarm_deferred", lambda *a: False)
    events = []
    monkeypatch.setattr(snapshot, "enabled", lambda: events.append("catalog") or object())
    monkeypatch.setattr(main, "_cached_profile_overview_response",
                        lambda db, key, *a, **kw: events.append(key))
    result = main._run_profile_overview_prewarm(force_refresh=scheduled)
    if not scheduled:
        assert events.pop(0) == "catalog"
    assert "catalog" not in events
    assert result["cache_entries_refreshed"] == 6
    assert events[0] == ("profiles_institutions_overview", None, None, False)
    assert ("profiles_institutions_overview", None, None, True) not in events
    assert events[1:3] == [("profiles_summary", "all", 25, paid, True, 5) for paid in (False, True)]
    db.close.assert_called_once()


def test_catalog_verifies_once_on_concurrent_misses_and_checks_files_on_each_read(monkeypatch):
    monkeypatch.setenv("WALNUT_13F_HOLDINGS_DIR", "/pack")
    cat = Mock()
    calls = []

    @lru_cache(maxsize=1)
    def load(path):
        calls.append(path)
        sleep(0.03)
        return cat

    monkeypatch.setattr(snapshot, "load", load)
    barrier = Barrier(6)

    def reader(_):
        barrier.wait(timeout=5)
        return snapshot.enabled()

    with ThreadPoolExecutor(max_workers=6) as pool:
        assert list(pool.map(reader, range(6))) == [cat] * 6
    assert calls == ["/pack"] and cat.intact.call_count == 6
    cat.intact.return_value = False
    assert snapshot.enabled() is None


def test_full_receipt_query_rechecks_sources_controls_and_reservations():
    db = sqlite3.connect(":memory:")
    db.create_function("convert_to", 2, lambda data, enc: data.encode(enc))
    db.create_function("sha256", 1, lambda data: hashlib.sha256(data).digest())
    db.create_function("encode", 2, lambda data, fmt: data.hex())
    db.executescript("""
        create table direct_feed_publications(document_id, source_hash, metadata_hash, report_json,
            source_generation, publish_since, status);
        create table direct_feed_documents(id, feed, status, content_hash, metadata_json, source_key, source_url);
        create table direct_13f_queue(document_id);
        create table feed_source_controls(feed, provider, generation, publish_since);
        insert into direct_feed_documents values (42,'sec_13f','parsed','hash','{}','accession','url');
        insert into feed_source_controls values ('sec_13f','sec_edgar',1,'2026-10-07');
    """)
    meta = hashlib.sha256(b"{}").hexdigest()
    db.execute("insert into direct_feed_publications values (42,'hash',?,'report',1,'2026-10-07','snapshot_holdings')", (meta,))
    db.commit()
    try:
        for change in (
            "insert into direct_13f_queue values (42)",
            "update direct_feed_documents set metadata_json='changed'",
            "update direct_feed_documents set content_hash='changed'",
            "update direct_feed_documents set status='quarantined'",
            "update direct_feed_documents set feed='sec_form4'",
            "update feed_source_controls set generation=2",
            "update feed_source_controls set provider='other'",
            "update feed_source_controls set publish_since='2026-10-08'",
            "update direct_feed_publications set source_generation=2",
            "update direct_feed_publications set publish_since='2026-10-08'",
            "update direct_feed_publications set status='pending'",
        ):
            assert db.execute(snapshot._ALL_RECEIPTS).fetchall() == [(42, "hash", meta, "report", "accession", "url")]
            db.execute(change)
            assert db.execute(snapshot._ALL_RECEIPTS).fetchall() == []
            db.rollback()
    finally:
        db.close()
