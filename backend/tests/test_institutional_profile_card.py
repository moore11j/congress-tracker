"""Exercise the profile summary and the holdings page against the same report."""
import copy
import hashlib
import json
from types import SimpleNamespace

import pytest

from app import main
from app.services import institutional_dashboard as gate, institutional_fixed as fixed


@pytest.fixture
def setup_card(monkeypatch, tmp_path):
    quarters = [dict(period=f"Q{(i+3)%4+1} {2024+(i+3)//4}", reporters=200+i, value=1000+i)
                for i in range(8)]
    quarters[6].update(reporters=8962, value=79404450920828)
    quarters[7].update(reporters=8881, value=80434537228445)
    sec = dict(basis="sec-full-13f-v1", as_of="2026-11-30", quarters=quarters)
    monkeypatch.setattr(fixed, "SOURCE", gate.digest(sec))
    page = dict(status="ok", report_year=2026, report_quarter=3, sec_full_filings=sec,
                latest_available_institution_count=6360, top_institutions=["private"])
    cached = dict(cards=[dict(kind="congress", metrics=[]),
                         dict(kind="institutions", href="/institutions", title="Institutions",
                              metrics=[dict(value=2276)], comparison_label="Q2 2026 vs Q1 2026",
                              trend={"points": [{"label": "Q2 2026", "value": 42300000000000}]})],
                  activity=[1, 2], directories=[3])
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **kw: None)
    monkeypatch.setattr(main, "current_entitlements", lambda *a: SimpleNamespace(has_feature=lambda k: k == "institutional_feed"))
    monkeypatch.setattr(main, "_cached_profile_overview_response", lambda db, key, builder: cached)
    monkeypatch.setenv("WALNUT_13F_DASHBOARD_DIR", str(tmp_path))
    monkeypatch.setattr(gate, "_verified", None)
    monkeypatch.setattr(gate.snapshot, "enabled", lambda: SimpleNamespace(identity="fixture"))
    monkeypatch.setattr(gate, "counters", lambda db: {"institutional_positions": "v"})
    monkeypatch.setattr(gate, "inventory", lambda *a, **kw: ("test", [], {}))

    def publish():
        raw = json.dumps(dict(schema=gate.VERSION, positions_version="v", inventory="test", payload=page)).encode()
        pin = hashlib.sha256(raw).hexdigest()
        path = tmp_path / (pin + ".json")
        path.write_bytes(raw)
        monkeypatch.setenv(gate.PIN, pin)
        return path

    return cached, page, publish, publish()


def summary():
    return main.profiles_summary(None, "all", 25, 5, True, None)


def test_cached_card_uses_eight_verified_quarters_and_survives_expansion(setup_card):
    cached, page, publish, _ = setup_card
    before = copy.deepcopy(cached)
    result = summary()
    card = result["cards"][1]
    report = main.profiles_institutions_overview(None, None, None, None)
    quarters = report["sec_full_filings"]["quarters"]
    assert card["trend"]["points"] == [{"label": q["period"], "value": q["value"]} for q in quarters]
    assert len(card["trend"]["points"]) == 8 and card["trend"]["cadence"] == "quarterly filings"
    assert card["comparison_label"] == "Q3 2026 vs Q2 2026" and card["href"] == "/institutions"
    managers, value = card["metrics"]
    assert (managers["value"], managers["previous_value"]) == (8881, 8962)
    assert managers["change_pct"] == pytest.approx(-81 / 8962 * 100)
    assert (value["value"], value["previous_value"]) == (80434537228445, 79404450920828)
    assert value["change_pct"] == pytest.approx((80434537228445 / 79404450920828 - 1) * 100)
    assert result["cards"][0] == before["cards"][0] and result["activity"] == before["activity"]
    assert result["directories"] == before["directories"] and "private" not in json.dumps(result)
    page["latest_available_institution_count"] = 8030
    publish()
    assert summary() == result and cached == before


@pytest.mark.parametrize("fault", ["file", "positions", "inventory", "order", "short", "locked", "period", "amount"])
def test_unverified_data_cannot_revive_cached_numbers(setup_card, monkeypatch, fault):
    cached, page, publish, path = setup_card
    assert summary()["cards"][1]["metrics"][0]["value"] == 8881
    if fault == "file":
        path.write_bytes(b"invalid")
    elif fault == "positions":
        monkeypatch.setattr(gate, "counters", lambda db: {"institutional_positions": "changed"})
    elif fault == "inventory":
        monkeypatch.setattr(gate, "_verified", None)
        monkeypatch.setattr(gate, "inventory", lambda *a: ("changed", [], {}))
    else:
        rows = page["sec_full_filings"]["quarters"]
        if fault == "order":
            rows.reverse()
        elif fault == "short":
            rows.pop()
        elif fault == "locked":
            page["locked"] = True
        elif fault == "period":
            page["report_quarter"] = 2
        else:
            rows[0]["value"] += 1
        publish()
    card = summary()["cards"][1]
    assert card["metrics"] == [] and card["trend"] is None
    assert card["comparison_label"] == "13F report unavailable"
    assert cached["cards"][1]["metrics"][0]["value"] == 2276


def test_rollback_and_restricted_requests_keep_their_previous_scope(setup_card, monkeypatch):
    cached, _, _, _ = setup_card
    monkeypatch.setattr(gate, "verified_report", lambda *a: pytest.fail("unexpected private report read"))
    with monkeypatch.context() as patch:
        patch.setattr(main, "current_entitlements", lambda *a: SimpleNamespace(has_feature=lambda k: False))
        assert summary() == cached
    cached["cards"][1]["locked"] = True
    assert summary() == cached
    cached["cards"][1]["locked"] = False
    monkeypatch.delenv(gate.PIN)
    assert summary() == cached
