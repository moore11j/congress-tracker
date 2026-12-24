"""Exercise the deployed runner against PostgreSQL without a network or live sources."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import runpy
import time

import pytest
from sqlalchemy import select, delete
from sqlalchemy.orm import Session
from test_direct_13f_queue import pg, setup_queue, queue, Receipt


def load(monkeypatch, ids):
    now = time.time()
    plan = dict(run="w1-four-20-trial-0123456789abcdef", start=now-5, end=now+600,
                groups=[[[i, 10, "2023-04-24"] for i in ids]], pending=[], prepared=[])
    raw = json.dumps(plan).encode()
    monkeypatch.setenv("WALNUT_MANIFEST_SHA", hashlib.sha256(raw).hexdigest())
    monkeypatch.setenv("WALNUT_NIGHT_END", datetime.fromtimestamp(plan["end"], timezone.utc).isoformat())
    monkeypatch.setenv("FLY_MACHINE_ID", "test-machine")
    orig = Path.read_bytes
    def read(p):
        if str(p) == "/tmp/walnut-queue.json":
            return raw
        if str(p) == "/tmp/w1-permit.json":
            return json.dumps(dict(run=plan["run"], machine="test-machine", seq=1, mode="open",
                                   at=now, until=now+18)).encode()
        return orig(p)
    monkeypatch.setattr(Path, "read_bytes", read)
    return runpy.run_path("/app/worker.py")


@pytest.mark.parametrize("change_guard", [False, True])
def test_resume_runner(pg, monkeypatch, change_guard):
    monkeypatch.delenv("WALNUT_13F_CHANGE_GUARD", raising=False)
    if change_guard:
        from app.services.direct_13f_change_guard import provision
        with pg.begin() as conn:
            provision(conn)
        monkeypatch.setenv("WALNUT_13F_CHANGE_GUARD", "1")
    setup_queue(pg, 3)
    with Session(pg) as db:
        db.execute(delete(queue.slots))
        db.commit()
    runner = load(monkeypatch, [1,2,3])
    with pytest.raises(ValueError, match="Manifest changed"):
        runner["read_manifest"](b"{}", "0"*64)
    def lost(_):
        raise RuntimeError("lost acknowledgement")
    with Session(pg) as db:
        runner["permit"]().install(db)
        runner["install_pacing"](db, Receipt, sleep=lost)
        with pytest.raises(RuntimeError, match="lost acknowledgement"):
            runner["drain"](db, [], 3)
    runner = load(monkeypatch, [2,3])
    with Session(pg) as db:
        runner["permit"]().install(db)
        committed = runner["install_pacing"](db, Receipt)
        assert runner["drain"](db, [], 2)["processed"] == 2
        assert committed == [2,3]
        assert list(db.scalars(select(Receipt.document_id).order_by(Receipt.id))) == [1,2,3]
        assert len(set(db.scalars(select(queue.slots.c.receipt_id)))) == 3


@pytest.mark.parametrize("phase", ["trial", "continuation"])
def test_transfer_cannot_fall_back_to_standard_queue(monkeypatch, phase):
    from transfer import PACKET_SHA
    from transfer_wire import WIRE
    monkeypatch.setenv("WALNUT_13F_TRANSFER_SHA", PACKET_SHA if phase == "trial" else WIRE)
    monkeypatch.delenv("WALNUT_13F_CHANGE_GUARD", raising=False)
    with pytest.raises(ValueError, match="explicit pin"):
        load(monkeypatch,[1])
    monkeypatch.setenv("WALNUT_13F_CHANGE_GUARD","1")
    # A guard alone cannot authorize a manifest without its own digest.
    with pytest.raises(ValueError, match="explicit pin"):
        load(monkeypatch,[1])


def test_transfer_refuses_changed_bytes_and_window(tmp_path,monkeypatch):
    import transfer
    file=tmp_path/"proof"
    file.write_bytes(b"{}")
    monkeypatch.setattr(transfer,"PACKET",file)
    plan=dict(transfer_sha256=transfer.PACKET_SHA,run="a-trial-b",pending=[],prepared=[],groups=[[]],start=0,end=600)
    with pytest.raises(ValueError, match="digest changed"):
        transfer.payload(plan)
    with pytest.raises(ValueError, match="Outside reviewed"):
        transfer.payload(dict(plan,end=601))


def test_transfer_migration_requires_correct_database(pg,monkeypatch):
    import transfer_receipts as receipts
    from sqlalchemy import text
    with Session(pg) as db:
        with pytest.raises(ValueError,match="Wrong transfer destination"):
            receipts.provision(db)
        assert db.scalar(text("select to_regclass('public.direct_13f_peer_set')")) is None
        db.rollback()
        monkeypatch.setattr(receipts,"DESTINATION","institutional_preparation_test")
        # Reject the random fixture schema before exercising a transaction in
        # public on the disposable PostgreSQL test instance.
        assert db.scalar(text("select current_schema()")).startswith("prep_")
        with pytest.raises(ValueError,match="Wrong transfer destination"):
            receipts.provision(db)
        db.execute(text("SET LOCAL search_path=public"))
        db.execute(text("CREATE TABLE public.direct_feed_publications(document_id integer primary key)"))
        receipts.provision(db)
        assert db.scalar(text("select to_regclass('public.direct_13f_peer_receipt')")) is not None
        db.rollback()
        assert db.scalar(text("select to_regclass('public.direct_13f_peer_set')")) is None
        assert db.scalar(text("select to_regclass('public.direct_13f_peer_receipt')")) is None


def test_compact_evidence_cannot_be_substituted():
    import transfer_receipts as receipts
    from app.services.direct_feed_store import dumps
    from common import encode
    from packet import sha
    members=["a"*64,"b"*64]
    raw=encode(members).decode()
    key=sha(raw.encode())
    report={"status":"published","evidence":{"comparisons":members}}
    expected=sha(dumps(report).encode())
    compact=receipts.reduce_report(dict(report=report,cohort=key))
    assert receipts.decode(compact,(key,expected),{key:raw},expected)==dumps(report)
    assert receipts.decode(dumps(report),None,{},expected)==dumps(report)
    for link,groups in ((None,{}), ((key,expected),{}), ((key,expected),{key:raw+" "}),
                        ((key,"0"*64),{key:raw})):
        with pytest.raises(ValueError):
            receipts.decode(compact,link,groups,expected)


@pytest.mark.parametrize("kind", ["truncated", "trailing", "chained", "malformed", "expanded",
                                  "content", "dictionary", "wire", "size", "scope"])
def test_transfer_compression(monkeypatch, kind):
    import lzma
    import transfer_wire as wire

    raw = b"{}"
    stream = lzma.compress(raw, preset=1)
    if kind == "truncated":
        stream = stream[:-1]
    elif kind == "trailing":
        stream += b"x"
    elif kind == "chained":
        stream += stream
    elif kind == "malformed":
        stream = b"malformed"
    elif kind == "expanded":
        monkeypatch.setattr(wire, "MAX_PLAIN", 1)
    elif kind == "dictionary":
        stream = lzma.compress(raw, format=lzma.FORMAT_XZ, filters=[
            dict(id=lzma.FILTER_LZMA2, dict_size=32 << 20)])
    elif kind == "size":
        monkeypatch.setattr(wire, "MAX_WIRE", len(stream) - 1)
    elif kind == "scope":
        raw = b'{"version":1}'
        stream = lzma.compress(raw, preset=1)
    if kind != "wire":
        monkeypatch.setattr(wire, "WIRE", hashlib.sha256(stream).hexdigest())
    if kind != "content":
        monkeypatch.setattr(wire, "PLAIN", hashlib.sha256(raw).hexdigest())
    with pytest.raises(ValueError):
        wire.unpack(stream)
