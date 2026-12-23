from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import main

NOW = datetime(2026, 12, 20, 18, tzinfo=timezone.utc)
KEY = ("profiles_summary", "all", 25, False, True, 5)


def cached(monkeypatch):
    db = Mock()
    db.get_bind.return_value.dialect.name = "postgresql"
    db.scalar.return_value = True
    row = SimpleNamespace(symbol="PROFILE_OVERVIEW", user_segment="shared", generated_at=NOW,
                          expires_at=NOW + timedelta(days=1))
    db.get.return_value = row
    payload = {"status": "ok", "cards": [{"kind": "institutions", "locked": True}], "activity_mix": []}
    monkeypatch.setattr(main, "_profile_overview_database_cache_get", lambda *args, **kw: payload)
    return db, row, payload


def test_only_eligible_writer_and_current_key_can_defer(monkeypatch):
    db, row, payload = cached(monkeypatch)
    assert main._profile_prewarm_deferred(db, KEY, NOW)
    assert str(db.execute.call_args.args[0]) == "SET LOCAL max_parallel_workers_per_gather = 0"
    sql = str(db.scalar.call_args.args[0])
    assert all(part in sql for part in ("84193690", "ExclusiveLock", "granted", "current_database()", "objsubid = 1"))
    assert db.get.call_args.args[1] == main._profile_overview_persistent_key(KEY)
    assert not main._profile_prewarm_deferred(db, (*KEY[:3], True, *KEY[4:]), NOW)
    db.scalar.return_value = False
    assert not main._profile_prewarm_deferred(db, KEY, NOW)
    db.commit.assert_not_called()


@pytest.mark.parametrize("change", [
    {"expires_at": NOW + timedelta(hours=13)}, {"expires_at": NOW + timedelta(days=2)},
    {"generated_at": NOW + timedelta(seconds=1)}, {"generated_at": None}, {"expires_at": None},
    {"symbol": "OTHER"}, {"user_segment": "pro"},
])
def test_bad_or_expiring_cache_does_not_defer(monkeypatch, change):
    db, row, _ = cached(monkeypatch)
    vars(row).update(change)
    assert not main._profile_prewarm_deferred(db, KEY, NOW)


def test_missing_or_corrupted_payload_requires_build(monkeypatch):
    db, row, payload = cached(monkeypatch)
    payload.clear()
    assert not main._profile_prewarm_deferred(db, KEY, NOW)
    db.get.return_value = None
    assert not main._profile_prewarm_deferred(db, KEY, NOW)


def test_check_each_key_separately_and_leave_startup_unchanged(monkeypatch):
    db = Mock()
    monkeypatch.setattr(main, "SessionLocal", lambda: db)
    guard = Mock(side_effect=[True, False, True, False, True, False, True])
    build = Mock()
    monkeypatch.setattr(main, "_profile_prewarm_deferred", guard)
    monkeypatch.setattr(main, "_cached_profile_overview_response", build)
    result = main._run_profile_overview_prewarm(force_refresh=True)
    assert guard.call_count == 7
    assert result["status"] == "deferred"
    assert result["cache_entries_deferred"] == db.rollback.call_count == 4
    assert result["cache_entries_refreshed"] == build.call_count == 3
    assert all(call.kwargs["force_refresh"] for call in build.call_args_list)
    db.close.assert_called_once()
    assert main._run_profile_overview_prewarm()["cache_entries_refreshed"] == 7
    assert guard.call_count == 7


def test_failed_lock_check_never_runs_an_unprotected_build(monkeypatch):
    db = Mock()
    db.get_bind.return_value.dialect.name = "postgresql"
    db.scalar.side_effect = RuntimeError("database unavailable")
    monkeypatch.setattr(main, "SessionLocal", lambda: db)
    build = Mock()
    monkeypatch.setattr(main, "_cached_profile_overview_response", build)
    with pytest.raises(RuntimeError, match="database unavailable"):
        main._run_profile_overview_prewarm(force_refresh=True)
    build.assert_not_called()
    db.close.assert_called_once()


@pytest.mark.parametrize("paid", [False, True])
def test_hourly_families_use_opposite_slots_and_only_fresh_exact_keys(monkeypatch, paid):
    db, row, payload = cached(monkeypatch)
    db.scalar.return_value = False
    monkeypatch.setenv("PROFILE_OVERVIEW_STAGGER_HOURLY", "1")
    key = (*KEY[:3], paid, *KEY[4:])
    payload["cards"][0]["locked"] = not paid
    row.stale_after = NOW + timedelta(hours=1)
    early = NOW + timedelta(minutes=8)
    late = NOW + timedelta(minutes=38)
    assert main._profile_prewarm_deferred(db, key, early)
    assert not main._profile_prewarm_deferred(db, key, late)
    assert not main._profile_prewarm_deferred(db, key, early + timedelta(hours=1))
    assert not main._profile_prewarm_deferred(db, ("profiles_insiders_overview", "", 365), early)
    assert not main._profile_prewarm_deferred(db, ("profiles_congress_overview", "all", 365, "v"), late)
    assert not main._profile_prewarm_deferred(db, ("profiles_departments_overview", None, 365, "v"), early)

    institution = ("profiles_institutions_overview", None, None, paid)
    payload.clear()
    payload.update(summary=[{}], status="ok" if paid else "pro_locked", locked=not paid)
    assert not main._profile_prewarm_deferred(db, institution, early)
    assert main._profile_prewarm_deferred(db, institution, late)
    assert not main._profile_prewarm_deferred(db, institution, NOW + timedelta(minutes=41))
    row.stale_after = late
    assert not main._profile_prewarm_deferred(db, institution, late)
    row.stale_after = None
    assert not main._profile_prewarm_deferred(db, institution, late)
    row.stale_after = NOW + timedelta(hours=1)
    payload["locked"] = paid
    assert not main._profile_prewarm_deferred(db, institution, late)
    db.commit.assert_not_called()


@pytest.mark.parametrize("dialect", ["postgresql", "sqlite"])
def test_intraday_scan_is_serial_only_in_its_postgres_transaction(monkeypatch, dialect):
    from app.jobs import send_intraday_email_alerts as job
    from unittest.mock import MagicMock

    db = MagicMock()
    db.get_bind.return_value.dialect.name = dialect
    session = MagicMock()
    session.return_value.__enter__.return_value = db
    monkeypatch.setattr(job, "SessionLocal", session)
    monkeypatch.setattr("sys.argv", ["alerts", "--dry-run"])
    sweep = Mock(return_value=[])
    monkeypatch.setattr(job, "run_intraday_alert_sweep", sweep)
    job.main()
    assert sweep.call_args.args[0] is db and sweep.call_args.kwargs["dry_run"]
    if dialect == "postgresql":
        assert str(db.execute.call_args.args[0]) == "SET LOCAL max_parallel_workers_per_gather = 0"
    else:
        db.execute.assert_not_called()
    db.commit.assert_not_called()
