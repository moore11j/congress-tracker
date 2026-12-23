from argparse import Namespace
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from app.jobs import refresh_seo_snapshots as job
from app.services import ticker_maintenance as m

NOW = datetime.now(timezone.utc)
OLD = NOW - timedelta(days=1)


def test_rotation_and_current_only():
    rows = [(str(i), OLD - timedelta(hours=i), NOW, 1000 - i, None) for i in range(300)]
    keys = m.choose(rows, NOW)
    assert keys == m.choose(rows[::-1], NOW)
    assert len(set(keys)) == 125
    assert keys[:50] == [str(i) for i in range(50)]
    assert keys[50:] == [str(i) for i in range(299, 224, -1)]
    future = NOW + timedelta(days=1)
    assert m.choose([("A", OLD, OLD, 1, None), ("B", OLD, OLD, 1, NOW),
                     ("C", OLD, future, 1, None), ("D", OLD, OLD, 1, future)], NOW) == ["B"]
    assert m.choose([], NOW) == []
    for limit in [0, 126]:
        with pytest.raises(ValueError):
            m.choose(rows, NOW, limit)


def test_real_event_symbols_and_ambiguous_input():
    row = ("BRK.B", OLD, OLD, 3, None, "brk.b")
    other = ("BRK.B", OLD, OLD, 5, NOW, "BRK.B")
    assert m.grouped([row, other]) == [("BRK.B", OLD, OLD, 8, NOW)]
    for invalid in [[row, row], [row] * 5001, [(*row[:-1], "OTHER")]]:
        with pytest.raises(ValueError):
            m.grouped(invalid)


def test_rollout_scope(monkeypatch):
    db = Mock()
    db.get_bind.return_value.dialect.name = "postgresql"
    args = Namespace(batch=True, include_existing=True, limit=250)
    monkeypatch.setenv("SEO_TICKER_MAINTENANCE_LIMIT", "125")
    assert job._maintenance_limit(db, args, "ticker") == 125
    assert job._maintenance_limit(db, args, "insider") == 0
    assert job._maintenance_limit(db, args, "member") == 0
    args.limit = 5
    assert job._maintenance_limit(db, args, "ticker") == 5
    args.batch = False
    assert job._maintenance_limit(db, args, "ticker") == 0
    args.batch, args.include_existing = True, False
    assert job._maintenance_limit(db, args, "ticker") == 0
    args.include_existing = True
    monkeypatch.setenv("SEO_TICKER_MAINTENANCE_LIMIT", "126")
    with pytest.raises(ValueError):
        job._maintenance_limit(db, args, "ticker")
    monkeypatch.delenv("SEO_TICKER_MAINTENANCE_LIMIT")
    assert job._maintenance_limit(db, args, "ticker") == 0


def test_stop_on_pressure_or_replaced_row(monkeypatch):
    db = Mock()
    render = Mock()
    monkeypatch.setattr(m, "refresh_ticker_seo_snapshot", render)
    db.scalar.return_value = True
    with pytest.raises(RuntimeError):
        m.refresh_existing(db, "AA", OLD)
    db.scalar.side_effect = [False, None]
    assert not m.refresh_existing(db, "AA", OLD)
    render.assert_not_called()


def test_read_only_budget_and_no_retry(monkeypatch):
    db = Mock()
    monkeypatch.setattr(m, "select_existing", lambda db, cap: [("A", OLD), ("B", OLD)])
    work = Mock(side_effect=[True, RuntimeError("busy")])
    monkeypatch.setattr(m, "refresh_existing", work)
    assert job._maintain_tickers(db, 2, True) == (["A", "B"], 0)
    work.assert_not_called()
    with pytest.raises(RuntimeError):
        job._maintain_tickers(db, 2, False)
    assert work.call_count == 2
    db.commit.assert_called_once()
    monkeypatch.setattr(job, "time", Mock(monotonic=Mock(side_effect=[0, 21])))
    assert job._maintain_tickers(db, 2, False) == (["A", "B"], 0)
    assert work.call_count == 2


def test_sparse_event_lookup_is_bounded_and_parameterized():
    from app.services.seo_snapshots import _ticker_event_evidence

    db = Mock()
    db.get_bind.return_value.dialect.name = "postgresql"
    _ticker_event_evidence(db, "BRK.B")
    statement, params = db.execute.call_args.args
    assert "CROSS JOIN LATERAL" in str(statement)
    assert str(statement).count("LIMIT 12") == 2
    assert len(set(params["spellings"])) == 16
    assert {"BRK.B", "brk.b", "BrK.b"} <= set(params["spellings"])
    _ticker_event_evidence(db, "ABCDEFG")
    statement, params = db.execute.call_args.args
    assert "upper(symbol) = :symbol" in str(statement) and params == {"symbol": "ABCDEFG"}


def test_mixed_case_ties_and_missing_history():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from app.models import Event
    from app.services.seo_snapshots import _ticker_event_evidence

    engine = create_engine("sqlite://")
    Event.__table__.create(engine)
    with Session(engine) as db:
        for index in range(16):
            db.add(Event(symbol="Ab" if index % 2 else "AB", event_type=str(index),
                         ts=NOW, source="test", payload_json="{}"))
        db.commit()
        rows = _ticker_event_evidence(db, "AB")
        assert [row.event_type for row in rows] == [str(i) for i in range(15, 3, -1)]
        assert not _ticker_event_evidence(db, "UNKNOWN")
