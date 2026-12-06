import json
import pytest
from app.services.research_credits import CreditError
from scripts import verify_research_credit_key as probe


@pytest.mark.parametrize("key", ["", "sk_live_not_accepted", "rk_test_not_accepted", "rk_live_has space"])
def test_probe_rejects_wrong_credential_kind_before_network(key):
    with pytest.raises(CreditError):
        probe.check_key(key)


@pytest.mark.parametrize("denied", [None, "events"])
def test_probe_uses_only_bounded_reads_and_receipt_contains_no_objects_or_secrets(monkeypatch, denied):
    calls = []
    class Stripe:
        def __init__(self, config):
            assert config.checkout_enabled is False
            assert config.database_url == "" and config.webhook_secret == ""
        def _request(self, method, path, data):
            calls.append((method, path, data))
            if path == denied:
                raise CreditError("Stripe live request failed (403)")
            return {"object":"list", "data":[{"livemode":True, "private_data":"MUST_NOT_BE_SAVED"}]}
    monkeypatch.setattr(probe, "LiveStripe", Stripe)
    monkeypatch.setattr(probe, "verify_live_catalogue", lambda _: {"livemode":True, "credit_unit_amount":2})
    result = probe.check_key("rk_live_synthetic_probe")
    assert result["read_permissions_passed"] is (denied is None)
    assert len(calls) == 5 and all(method == "GET" and data == {"limit":1} for method, _, data in calls)
    assert result["mutations"] == 0 and not result["database_access"]
    assert "rk_live_synthetic_probe" not in json.dumps(result)
    assert "MUST_NOT_BE_SAVED" not in json.dumps(result)
