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
