import hashlib
import json

from app.services import institutional_fixed as fixed


def test_all_nine_endpoints_reconcile():
    data = fixed.PANEL.read_bytes()
    assert hashlib.sha256(data).hexdigest() == fixed.SHA
    panel = json.loads(data)
    last = panel["baseline"]
    assert last["period"] == "Q3 2024"
    assert len(panel["quarters"]) == 8
    for i, r in enumerate(panel["quarters"]):
        assert r["period"] == f"Q{(i+3)%4+1} {2024+(i+3)//4}"
        assert r["membership"] == panel["membership"]
        assert r["managers"] == panel["managers"] == 4800
        assert r["positions"] == last["positions"] + r["entered"] - r["exited"]
        assert r["positions"] + r["exited"] == sum(r[k] for k in ("up","down","flat","held"))
        assert r["change"] == r["value"] - last["value"]
        assert sum(r["sectors"].values()) == r["value"]
        assert r["quantity"] + r["price"] + r["unattributed"] + r.get("boundary", 0) == r["change"] * 100
        last = r
    assert "PS" not in {r["symbol"] for r in panel["increases"]}
    assert "AAPL" in {r["symbol"] for r in panel["decreases"]}
    for group in ("widely","increases","decreases"):
        for r in panel[group]:
            assert r["quantity"] + r["price"] + r["unattributed"] == (r["value"]-r["previous"])*100


def test_exact_alias_only():
    assert fixed.symbol_for("78464A854", "SPLG", "2025-09-30") == "SPLG"
    assert fixed.symbol_for("78464A854", "SPLG", "2025-10-31") == "SPYM"
    assert fixed.symbol_for("other", "SPLG", "2026-09-30") == "SPLG"
    assert fixed.symbol_for("29476L107", "EQR", "2026-08-17") == "EQR"
    assert fixed.symbol_for("29476L107", "EQR", "2026-08-18") == "VMRK"
    row = dict(cik="0001867057", filing_date="2026-12-15", symbol="SPLG", value=22470406)
    assert fixed.recent(row)["symbol"] == "SPYM"
    assert fixed.recent(dict(row, value=1))["symbol"] is None
    assert row["symbol"] == "SPLG"


def test_fail_closed_without_mutating_legacy_report(monkeypatch, tmp_path):
    payload = dict(report_year=2026, report_quarter=3, sec_full_filings={"test":True}, position_changes=[1])
    assert "fixed_history" not in fixed.for_page(payload)
    monkeypatch.setattr(fixed, "SOURCE", hashlib.sha256(json.dumps(payload["sec_full_filings"]).encode()).hexdigest())
    assert fixed.for_page(payload)["fixed_history"]["managers"] == 4800
    assert "fixed_history" not in fixed.for_page(dict(payload,locked=True))
    assert "fixed_history" not in fixed.for_page(dict(payload, report_quarter=2))
    monkeypatch.setattr(fixed, "PANEL", tmp_path/"broken.json")
    assert "fixed_history" not in fixed.for_page(payload)
    fixed.PANEL.write_text("{}")
    assert "fixed_history" not in fixed.for_page(payload)
    assert fixed.for_page(payload)["position_changes"] == []
    assert payload["position_changes"] == [1]


def test_q2_explains_original_and_reconciles_reorganization():
    p = json.loads(fixed.PANEL.read_bytes())
    review = p["q2_review"]
    t = review["totals"]
    assert t["old"] == 263193982901800
    assert t["old_count"] == 192642
    assert t["legacy"] == t["original_price"] + t["original_quantity"]
    assert t["old"] + t["legacy"] == sum(t[k] for k in ("price", "quantity", "boundary", "remaining"))
    assert sum(r["count"] for r in review["groups"].values()) == t["old_count"] + t["legacy_count"]
    assert review["groups"]["SpaceX IPO"]["net"] == 43966753715400
    assert all(g.get("positive",0)+g.get("negative",0)==g["net"] for g in review["groups"].values())
    assert p["quarters"][6]["unattributed"] == t["remaining"]


def test_expansion_guard_rejects_unverified_data():
    import pytest
    with pytest.raises(ValueError, match="Missing reconciled"):
        fixed.qualify_expansion({"report_year":2026, "report_quarter":3})
