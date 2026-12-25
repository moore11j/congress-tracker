import hashlib
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from app.services import institutional_dashboard as gate
from app.services import institutional_dashboard_build as build
from app.services import institutional_factor as factor
from app.services import intelligence_overlays as overlays
from app.services.confirmation_score import _institutional_activity_source


def test_first_delta_has_ninth_baseline_and_continuous_population():
    with sqlite3.connect(":memory:") as work:
        work.execute("create table archive(q, c, k, s, n, v, issuer)")
        work.executemany("insert into archive values(?, 'one','cusip','AAA',?,?, 'Issuer')",
                         [(q, q+10, (q+10)*100) for q in range(-5, 4)])
        work.execute("insert into archive values(-4, 'absent','cusip','AAA',1,99900, 'Issuer')")
        data = {"institutional_activity_over_time": [{"period": "Q3 2026", "net_value_change": 1}]}
        build.extend_history(work, data)
        rows = data["institutional_activity_over_time"]
        assert len(rows) == 8 and data["continuous_managers"] == 1
        assert [r["period"] for r in rows] == ["Q4 2024", "Q1 2025", "Q2 2025", "Q3 2025",
                                               "Q4 2025", "Q1 2026", "Q2 2026", "Q3 2026"]
        assert rows[0]["portfolio_value"] == 1005
        assert rows[0]["matched_portfolio_value"] == 6
        assert rows[0]["position_increase_count"] == 1
        assert rows[1]["position_decrease_count"] == 0
        assert all(r["net_value_change"] == 1 for r in rows)
        work.execute("delete from archive where q=-5")
        with pytest.raises(ValueError):
            build.extend_history(work, data)


def test_factor_reaches_single_and_batch_scoring_with_fresh_receipts(monkeypatch, tmp_path):
    today = datetime.now(timezone.utc).date()
    yesterday = (today - timedelta(days=1)).isoformat()
    with sqlite3.connect(":memory:") as work:
        work.execute("create table delta(c,s,prior_n,current_n,prior_v,current_v)")
        work.execute("insert into delta values('a','ABC',0,100,0,5000000000)")
        rows = factor.compile_factor(work, {("a", 3): ("Independent", yesterday, True)}, today=today)
        with pytest.raises(ValueError):
            factor.compile_factor(work, {("a", 3): ("Independent", "2999-01-01", True)}, today=today)
    report = dict(schema=gate.VERSION, inventory="original", positions_version="v", factor=rows,
                  payload={"status": "ok", "holdings_as_of": datetime.now(timezone.utc).isoformat()})
    raw = json.dumps(report).encode()
    pin = hashlib.sha256(raw).hexdigest()
    file = tmp_path / (pin + ".json")
    file.write_bytes(raw)
    monkeypatch.setenv(gate.PIN, pin)
    monkeypatch.setenv("WALNUT_MATCHED_13F", "1")
    monkeypatch.setenv("WALNUT_13F_DASHBOARD_DIR", str(tmp_path))
    monkeypatch.setattr(gate, "_verified", None)
    monkeypatch.setattr(gate.snapshot, "enabled", lambda: SimpleNamespace(identity="fixture"))
    monkeypatch.setattr(gate, "counters", lambda _: {"institutional_positions": "v"})
    monkeypatch.setattr(gate, "inventory", lambda *_: ("original", [], {}))
    assert "factor" not in gate.published(None, None, None, True)
    values, _ = overlays.get_institutional_activity_summaries_for_symbols(None, ["abc", "XYZ"])
    assert values["ABC"] == overlays.get_institutional_activity_summary(None, "ABC")
    source = _institutional_activity_source(values["ABC"])
    assert source.present and source.direction == "bullish"
    assert not _institutional_activity_source(values["XYZ"]).present
    assert not factor.summary(rows["ABC"], today=today+timedelta(days=30), lookback_days=90)["active"]
    assert not factor.summary(rows["ABC"], today=date(2000, 1, 1), lookback_days=30)["active"]
    monkeypatch.setattr(gate, "counters", lambda _: {"institutional_positions": "changed"})
    assert not _institutional_activity_source(overlays.get_institutional_activity_summary(None, "ABC")).present
    monkeypatch.setattr(gate, "counters", lambda _: {"institutional_positions": "v"})
    file.write_bytes(raw.replace(b"ABC", b"XYZ"))
    assert gate.published(None, None, None, True) is None
    assert not _institutional_activity_source(overlays.get_institutional_activity_summary(None, "ABC")).present
