"""The new receipts must never silently change the previous dashboard or score."""
import hashlib
import json
from types import SimpleNamespace

import pytest

from app.services import institutional_dashboard as gate
from app.services import institutional_dashboard_build as builder


def test_complete_scope_only():
    rows = [SimpleNamespace(doc=i) for i in range(12106)]
    cat = SimpleNamespace(docs={r.doc: r for r in rows}, expanded_docs=frozenset(range(1670)))
    assert builder.check_scope(cat, rows)
    for bad in (rows[:-1], rows[1:] + [rows[-1]]):
        with pytest.raises(ValueError, match="Unexpected publication"):
            builder.check_scope(cat, bad)
    cat.expanded_docs = {1}
    with pytest.raises(ValueError):
        builder.check_scope(cat, rows)
    cat.docs = {r.doc: r for r in rows[:10436]}
    cat.expanded_docs = frozenset()
    assert not builder.check_scope(cat, rows[:10436])


def test_prior_is_bound_to_its_inventory_and_signed_bytes(monkeypatch, tmp_path):
    cat = SimpleNamespace(identity="immutable", expanded_docs={7})
    state = {"institutional_positions": "version"}
    raw = json.dumps(dict(schema=gate.VERSION, positions_version="version", inventory="prior",
                          factor={"score": 123}, payload=dict(status="ok", report_year=2026,
                          report_quarter=3, sec_full_filings={"quarters": list(range(8))}))).encode()
    pin = hashlib.sha256(raw).hexdigest()
    path = tmp_path / (pin + ".json")
    path.write_bytes(raw)
    monkeypatch.setenv("WALNUT_13F_DASHBOARD_DIR", str(tmp_path))
    monkeypatch.setenv(gate.PIN, pin)
    monkeypatch.setattr(gate, "PRE_EXPANSION", pin)
    monkeypatch.setattr(gate, "_verified", None)
    monkeypatch.setattr(gate.snapshot, "enabled", lambda: cat)
    monkeypatch.setattr(gate, "counters", lambda db: state)
    previous = ["prior"]
    monkeypatch.setattr(gate, "inventory", lambda db, cat, before_expansion=False:
                        (previous[0] if before_expansion else "expanded", [], {}))
    assert gate.verified_report(None) == builder.prior_report(None, cat, state)
    previous[0] = "changed"
    state["direct_feed_publications"] = "new"
    assert gate.verified_report(None) is None
    with pytest.raises(ValueError, match="holdings changed"):
        builder.prior_report(None, cat, state)
    previous[0] = "prior"
    state["institutional_positions"] = "stale"
    assert gate.verified_report(None) is None
    with pytest.raises(ValueError, match="holdings changed"):
        builder.prior_report(None, cat, state)
    path.write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="report digest"):
        builder.prior_report(None, cat, state)
