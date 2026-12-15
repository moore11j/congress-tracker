from datetime import date, datetime, timezone
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import OutcomeHorizonObservation, PriceCache
from app.services.outcome_integrity import materialize_outcome_entry
from app.services.outcome_session_reconciliation import reconcile_sessions, BASIS
from test_outcome_integrity import _bar, _engine, _snapshot

DAY = date(2026, 12, 7)


@pytest.fixture
def ledger():
    with Session(_engine()) as db:
        start = date(2026, 11, 30)
        db.add_all([_bar("SPY", start, 500), _bar("CRM", start, 100)])
        snap = _snapshot(db, datetime(2026, 11, 30, 13, tzinfo=timezone.utc))
        entry = materialize_outcome_entry(db, snap)
        db.commit()
        records = [dict(symbol=symbol, day=day.isoformat(), kind=kind, price_type="official_" + kind,
            source="listing_exchange", exchange="TEST", listing_exchange="TEST", final=True, value=value,
            basis=BASIS, basis_sha256="a"*64, evidence_sha256="b"*64, rights_reference="fixture",
            instrument_id=symbol + "-id")
            for symbol, opened, closed in (("CRM", 100, 110), ("SPY", 500, 505))
            for day, kind, value in ((start, "open", opened), (DAY, "close", closed))]
        yield db, entry, records


def test_reviewed_append_repeat_and_chart(ledger):
    db, entry, records = ledger
    before = reconcile_sessions(db, as_of=DAY, records=[])
    assert before["counts"] == {"missing_official_price": 1} and len(before["requested"]) == 4
    result = reconcile_sessions(db, as_of=DAY, records=records)
    assert result["eligible"] == 1 and result["inserted"] == 0
    assert db.scalar(select(OutcomeHorizonObservation)) is None
    applied = reconcile_sessions(db, as_of=DAY, records=records, approved_digest=result["digest"])
    assert applied["inserted"] == 1
    obs = db.scalar(select(OutcomeHorizonObservation))
    assert (obs.security_return_pct, obs.benchmark_return_pct, obs.excess_return_pct) == (10, 1, 9)
    assert obs.security_price_source.startswith("official-session:") and obs.security_session_date == DAY
    assert db.get(PriceCache, ("CRM", DAY.isoformat())) is None
    assert reconcile_sessions(db, as_of=DAY, records=records)["due"] == 0
    with pytest.raises(ValueError, match="changed"):
        reconcile_sessions(db, as_of=DAY, records=records, approved_digest=result["digest"])
    assert entry.entry_price == 100 and obs.security_price == 110
    from app.services.outcome_integrity import canonical_price_path
    path = canonical_price_path(db, entry.snapshot_id, horizon_days=7)
    assert path["points"][-1]["session_date"] == "2026-12-07"
    assert path["points"][-1]["excess_return_pct"] == 9
    db.add_all([_bar("CRM", DAY, 900), _bar("SPY", DAY, 501)])
    db.flush()
    assert canonical_price_path(db, entry.snapshot_id, horizon_days=7) == path
    db.commit()
    assert reconcile_sessions(db, as_of=DAY, records=[])["due"] == 0


@pytest.mark.parametrize("key,value", [("value","NaN"),("value",0),("value","Infinity"),("value",-5),
    ("day","2026-12-06"),("day","2026-12-08"),("price_type","daily_close"),("final",False),
    ("rights_reference",""),("source","daily_bar"),("exchange","XXXX"),("evidence_sha256","bad"),
    ("basis","total_return")])
def test_refuse_unqualified_prices(ledger,key,value):
    db, _, records = ledger
    records[1][key] = value
    with pytest.raises(ValueError):
        reconcile_sessions(db, as_of=DAY, records=records)
    assert db.scalar(select(OutcomeHorizonObservation)) is None


@pytest.mark.parametrize("i,key,value", [(0,"value",15000),(2,"value",499),(1,"instrument_id","renamed"),
                                         (3,"basis_sha256","c"*64),(1,"day","2026-12-04")])
def test_freeze_both_bases_and_target(ledger,i,key,value):
    db, _, records = ledger
    records[i][key] = value
    result = reconcile_sessions(db, as_of=DAY, records=records)
    assert result["eligible"] == 0 and result["due"] == 1


def test_manifest_drift_and_ambiguity(ledger):
    db, _, records = ledger
    result = reconcile_sessions(db, as_of=DAY, records=records)
    records[1]["value"] = 111
    with pytest.raises(ValueError, match="changed"):
        reconcile_sessions(db, as_of=DAY, records=records, approved_digest=result["digest"])
    with pytest.raises(ValueError, match="Duplicate"):
        reconcile_sessions(db, as_of=DAY, records=records + [records[0]])
    assert db.scalar(select(OutcomeHorizonObservation)) is None


def test_public_repair_keeps_official_session_due_without_repeating_daily_bars(ledger, monkeypatch):
    from app.services import outcome_horizon_repair as repair
    db, _, _ = ledger
    monkeypatch.setenv("STOCK_PRICE_PROVIDER", "massive")
    monkeypatch.setattr(repair, "hydrate_split_adjusted_ohlc", lambda *a: pytest.fail("daily retry"))
    result = repair.repair_public_outcome_horizons(db, as_of=DAY)
    assert result["due_observations"] == result["due_symbols"] == result["official_session_required"] == 1
    assert result["attempted_symbols"] == result["observations_created"] == 0


def test_delayed_anchor_remains_held(ledger):
    db, entry, records = ledger
    entry.qualifying_event_at = datetime(2026, 11, 27, 12, tzinfo=timezone.utc)
    db.commit()
    assert reconcile_sessions(db, as_of=DAY, records=records)["counts"] == {"entry_session_conflict": 1}


def test_multi_horizon_failure_rolls_back_whole_supplement(ledger, monkeypatch):
    from app.services import outcome_session_reconciliation as repair
    db, entry, records = ledger
    last = date(2026, 12, 30)
    # Keep the test clock independent of the workstation date.
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2027, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(repair, "datetime", Clock)
    records.extend([dict(records[i], day=last.isoformat()) for i in (1, 3)])
    plan = repair.reconcile_sessions(db, as_of=last, records=records)
    assert plan["eligible"] == 2
    original = repair.materialize_outcome_horizons
    def interrupt(*args, **kwargs):
        if kwargs["as_of"] == last:
            assert db.scalar(select(OutcomeHorizonObservation)) is not None
            raise RuntimeError("interrupted")
        return original(*args, **kwargs)
    monkeypatch.setattr(repair, "materialize_outcome_horizons", interrupt)
    with pytest.raises(RuntimeError, match="interrupted"):
        repair.reconcile_sessions(db, as_of=last, records=records, approved_digest=plan["digest"])
    assert db.scalar(select(OutcomeHorizonObservation)) is None
    assert entry.entry_price == 100
