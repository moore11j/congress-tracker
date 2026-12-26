import sqlite3
from contextlib import closing

import pytest

from app.services import institutional_dashboard_build as builder
from app.services import institutional_report_reconciliation as repair


def test_checked_ledger_rejects_equal_total_shift():
    with closing(sqlite3.connect(":memory:")) as work:
        work.execute("create table archive(q,c,v)")
        rows = [[2, str(i).zfill(10), 1, 37] for i in range(14214)]
        work.executemany("insert into archive values (?,?,?)", ((q,c,v) for q,c,_,v in rows))
        repair.check_inputs(work, rows)
        work.execute("update archive set v=v+case rowid when 1 then 1 else -1 end where rowid<=2")
        with pytest.raises(ValueError, match="dollar drift"):
            repair.check_inputs(work, rows)


def test_bad_reconciliation_file_fails_before_calculation(tmp_path):
    path = tmp_path / (repair.PIN + ".jsonl.gz")
    path.write_bytes(b"partial")
    with pytest.raises(ValueError, match="Reconciliation file"):
        repair.reconcile(None, {}, tmp_path)
    with path.open("wb") as f:
        f.truncate(21804222)
    with pytest.raises(ValueError, match="digest"):
        repair.reconcile(None, {}, tmp_path)


def test_held_q2_never_becomes_a_sale():
    with closing(sqlite3.connect(":memory:")) as work:
        work.execute("create table positions(q,c,k,s,n,v,issuer)")
        work.executemany("insert into positions values(?,?,?,?,?,?,null)", [
            (2, "0001094584", "k", "X", 12, 500),
            (3, "0001094584", "z", None, None, 200),
            (2, "another", "k", "X", 1, 10),
            (3, "another", "k", "X", 2, 20),
        ])
        assert builder.compare(work, exclude_price_hold=True) == (1, 0, .1, 0, .1, 1, 1)


def test_corrected_delta_preserves_price_effect_without_share_change():
    with closing(sqlite3.connect(":memory:")) as work:
        work.execute("create table delta(c,s,prior_n,current_n,prior_v,current_v)")
        work.execute("insert into delta values('c','X',10,10,250,350)")
        assert builder.delta_metrics(work) == (0, 0, 1, 0, 1, 1, 1)


def test_preview_checks_every_destination_without_exposing_a_report(monkeypatch):
    from types import SimpleNamespace
    from app.services import institutional_snapshot_publication as writer
    rows = [SimpleNamespace(doc=i) for i in range(12106)]
    cat = SimpleNamespace(docs={f.doc: f for f in rows}, expanded_docs=set(range(10436,12106)))
    db = SimpleNamespace(scalar=lambda *args: False)
    checks = []
    monkeypatch.setattr(writer, "_destination", lambda db, files: checks.append(len(files)))
    assert builder._project_pending(db, cat, rows[:10436]) == rows
    assert checks == [1670]
    with pytest.raises(ValueError, match="inventory"):
        builder._project_pending(db, cat, rows[:10437])
    db.scalar = lambda *args: True
    with pytest.raises(ValueError, match="publication claim"):
        builder._project_pending(db, cat, rows[:10436])
    assert checks == [1670]


def test_preview_cannot_be_installed(monkeypatch):
    from types import SimpleNamespace
    from app.services import institutional_snapshot_publication as writer

    rows = [SimpleNamespace(doc=i) for i in range(12106)]
    cat = SimpleNamespace(docs={r.doc: r for r in rows}, expanded_docs=set(range(10436,12106)),
                          intact=lambda: True, file=SimpleNamespace(parent=None))
    db = SimpleNamespace(scalar=lambda *args: False)
    monkeypatch.setattr(writer, "_destination", lambda *args: None)
    monkeypatch.setattr(builder.report, "inventory", lambda *args: ("previous",rows[:10436],{}))
    monkeypatch.setattr(builder.report, "counters", lambda db: {"institutional_positions":"stable"})
    monkeypatch.setattr(builder, "prior_report", lambda *args: dict(factor={"preserve":1},
                        payload={"sec_full_filings":{"quarters":[1]}}))
    monkeypatch.setattr(builder, "stage", lambda *args: {})
    monkeypatch.setattr(repair, "reconcile", lambda *args: None)
    monkeypatch.setattr(builder, "calculate", lambda *args,**kwargs: dict(summary=[],
                        matched_institutions=6040, mapped_comparison_institutions=5967))
    monkeypatch.setattr(builder, "extend_history", lambda *args,**kwargs: None)
    from app.services import institutional_fixed
    with pytest.raises(ValueError, match="Missing reconciled"):
        builder.build(db, cat, preview=True)
    # Isolate the non-installable preview contract with the same synthetic inputs.
    monkeypatch.setattr(institutional_fixed, "qualify_expansion", lambda payload: {"managers": 8030})
    result = builder.build(db, cat, preview=True)
    assert "payload" not in result and "schema" not in result
    assert result == dict(inventory="previous", positions_version="stable", checks={"managers":8030}, summary=[],
                          matched=6040, compared=5967)
    with pytest.raises(ValueError, match="publication set"):
        builder.build(db, cat)
