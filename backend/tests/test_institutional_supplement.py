"""Scope, unit and immutable receipt regression tests for the private supplement."""
from contextlib import contextmanager
import json
from types import SimpleNamespace

import pytest

from app.services import institutional_snapshot as snap
from app.services import institutional_snapshot_publication as pub
from app.services import institutional_supplement as extra


def test_supplement_cannot_replay_the_previous_snapshot():
    catalog = SimpleNamespace(docs={1: None, 2: None}, added={2})
    with pytest.raises(ValueError, match="Outside supplement"):
        pub.transact(None, catalog, None, [1], expanded=True, permit=lambda _: True)


def test_supplement_does_not_change_legacy_receipt_identity():
    fields = (1, "0000000001", "a", "2026-10-01", "2026-09-30", 2026, 3, "u", "s", 2, "holder", "m")
    old = json.loads(snap.Filing(*fields).report())
    new = json.loads(snap.Filing(*fields, artifact=extra.VERSION).report())
    assert old["artifact"] == snap.VERSION != extra.VERSION
    assert {**old, "artifact": extra.VERSION} == new
    assert new["holdings_only"] and not new["feed_events"] and not new["email_deliveries"]


def test_bad_supplement_digest_rejected_before_open(tmp_path):
    (tmp_path / (extra.VERSION + ".sqlite")).write_bytes(b"incorrect digest")
    with pytest.raises(ValueError, match="Supplement hash"):
        extra.load(SimpleNamespace(), tmp_path, None, None, snap.file_id)


def test_principal_and_option_amounts_are_not_shares(monkeypatch):
    base = dict(id=1, issuer_name="Issuer", security_class="NOTE", principal=1000,
                option_quantity=None, shares=None, normalized_symbol=None, cusip="000000001",
                put_call=None, value_usd=200, portfolio_weight=50, seq=1, unit="PRN")
    option = dict(base, id=2, seq=2, security_class="COM", principal=None,
                  option_quantity=35, put_call="PUT", unit="SH")

    @contextmanager
    def fixture(*args):
        yield SimpleNamespace(execute=lambda *args: [base, option])

    monkeypatch.setattr(extra, "connect", fixture)
    f = SimpleNamespace(cik="1", year=2026, quarter=3, day="2026-10-01", doc=1)
    debt, put = extra.positions(None, f, 0, 2, None)
    assert debt["shares"] is put["shares"] is None
    assert debt["symbol"] is put["symbol"] is None
    assert debt["principal"] == 1000 and put["option_quantity"] == 35
    assert "Principal" in debt["issuer_name"] and "PUT" in put["issuer_name"]
