from contextlib import closing
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app import main
from app.models import Security, TickerMeta
from app.services import institutional_dashboard as gate
from app.services import institutional_dashboard_build as build


def local(rows):
    db = sqlite3.connect(":memory:")
    db.execute("create table positions(q int,c text,k text,s text,n real,v integer,issuer text)")
    db.executemany("insert into positions values(?,?,?,?,?,?,'Issuer')", rows)
    return closing(db)


def test_comparable_requires_matching_institutions():
    a = set(range(50))
    assert build.comparison_ready(a, set(range(25, 75)))
    assert not build.comparison_ready(a, set(range(26, 76)))
    assert not build.comparison_ready(a, set(range(24)))
    assert not build.comparison_ready(a, set(range(100, 160)))


def test_no_phantom_entries_exits_or_symbol_changes():
    with local([
        (2, "missing", "k", "A", 1, 100), (3, "first", "k", "A", 2, 300),
        (2, "same", "k", "A", 1, 100), (2, "same", "k", "A", 2, 200),
        (3, "same", "k", "A", 4, 600), (3, "same", "k", None, None, 100),
        (2, "same", "r", "OLD", 1, 230), (3, "same", "r", "NEW", 2, 100),
        (2, "same", "m", None, 1, 100), (3, "same", "m", "M", 1, 200),
        (2, "same", "p", "R", 4, 900), (3, "same", "q", "R", 6, 900),
        (2, "same", "z", "Z", 3, 200), (3, "same", "y", "Y", 2, 400),
    ]) as db:
        assert build.compare(db) == (2, 1, 7, -2, 5, 1, 3)


def test_value_basis_and_unknown_sectors():
    engine = create_engine("sqlite://")
    for model in (Security, TickerMeta):
        model.__table__.create(engine)
    rows = [(q, str(i), "k", "AAA", q, 100*q) for q in (2, 3) for i in range(25)]
    rows += [(2, "absent", "k", "AAA", 1000, 100000), (3, "0", "k", None, None, 500)]
    owners = {(c, q): (c, "2026-11-01", True) for q, c, *_ in rows}
    with local(rows) as work, Session(engine) as db:
        data = build.calculate(db, work, owners)
        assert data["matched_institutions"] == 25
        assert data["summary"][1]["value"] == 80
        assert data["summary"][1]["change_pct"] is None
        assert data["summary"][4]["value"] == 25
        assert data["institutional_activity_over_time"][0]["matched_portfolio_value"] == 50
        assert data["institutional_activity_over_time"][0]["position_increase_count"] is None
        assert data["sector_exposure"][1]["segments"][0]["label"] == "Unclassified"
        assert data["most_widely_held"][0]["holders"] == 25
        assert not data["largest_exits"]


@pytest.mark.parametrize("entitled,quarter,expected", [(True, None, 3), (True, 3, 3),
                                                       (True, 2, 2), (False, None, None)])
def test_endpoint_entitlement_and_cache_separation(monkeypatch, tmp_path, entitled, quarter, expected):
    payload = {"status": "ok", "report_quarter": 3}
    raw = json.dumps(dict(schema=gate.VERSION, positions_version="v", inventory="test", payload=payload)).encode()
    pin = hashlib.sha256(raw).hexdigest()
    path = tmp_path / (pin + ".json")
    path.write_bytes(raw)
    monkeypatch.setenv(gate.PIN, pin)
    monkeypatch.setenv("WALNUT_13F_DASHBOARD_DIR", str(tmp_path))
    monkeypatch.setattr(gate, "_verified", None)
    monkeypatch.setattr(gate.snapshot, "enabled", lambda: SimpleNamespace(identity="fixture"))
    monkeypatch.setattr(gate, "counters", lambda db: {"institutional_positions": "v"})
    monkeypatch.setattr(gate, "inventory", lambda *args: ("test", [], {}))
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **kw: None)
    monkeypatch.setattr(main, "current_entitlements", lambda *a: SimpleNamespace(
        has_feature=lambda feature: feature == "institutional_feed" and entitled))
    monkeypatch.setattr(main, "_cached_profile_overview_response",
                        lambda db, key, builder: {"report_quarter": 2 if key[3] else None})
    assert main.profiles_institutions_overview(None, None, quarter, None)["report_quarter"] == expected
    path.write_bytes(raw + b" ")
    assert gate.published(None, None, None, True) is None
    monkeypatch.delenv(gate.PIN)
    assert gate.published(None, None, None, True) is None
