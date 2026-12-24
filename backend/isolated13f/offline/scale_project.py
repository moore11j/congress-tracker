"""Rebuild the approved five and project the following 100 in the offline lab only."""
import sys
from pathlib import Path
import json
import lzma
from sqlalchemy import select, text
from sqlalchemy.orm import Session
from common import local, require, save, encode, OUT
from packet import sha
from qualify_canary import stage, qualify
from app.services import direct_13f_queue as queue
from app.services.direct_13f_change_guard import PageGuard
sys.path.insert(0, "/candidate")
import transfer
import transfer_receipts as receipts


def seed_previous(engine):
    old = Path("/scope/previous.json").read_bytes()
    claims = Path("/scope/claims.json").read_bytes()
    require(sha(old) == transfer.PACKET_SHA and
            sha(claims) == "d9bdace2992b29e928269564d07e5fe1ce7027c63825ba5c1a2bf4bc1372f1b3",
            "Unreviewed previous canary")
    identifiers = stage(engine)
    prior = json.loads(old)
    with Session(engine) as db:
        require(db.scalar(text("select current_database()")) == "shadow13f", "Local only")
        receipts.DESTINATION = "shadow13f"
        if not db.scalar(text("select to_regclass('public.direct_13f_peer_set')")):
            receipts.provision(db)
            db.commit()
        if not db.scalar(select(queue.slots.c.plan).where(queue.slots.c.plan == prior["plan"])):
            db.execute(text("select setval(pg_get_serial_sequence('direct_feed_publications','id'),29037,false)"))
            db.commit()
            transfer.PACKET.write_bytes(old)
            data = transfer.payload(dict(run="offline-trial-replay", pending=[], prepared=[],
                transfer_sha256=transfer.PACKET_SHA, start=1, end=590, groups=[prior["targets"]]))
            token = transfer.preflight(db, data, lambda _: True)
            plan = transfer.reserve(db, data, token, identifiers, lambda _: True)
            work, done = queue._resume(db, plan, identifiers, False, lambda _: True)
            db.rollback()
            guard = PageGuard(db, token)
            for item, row, target in zip(work, data["rows"], data["targets"], strict=True):
                transfer._write(db, item, guard, row, target[1])
        found = [list(r) for r in db.execute(select(queue.slots).order_by(queue.slots.c.plan,queue.slots.c.ordinal))]
        require(found == json.loads(claims), "Previous receipt or claim drift")
        require(receipts.logical_read(db, prior["rows"])["compact"] == 5, "Previous reports changed")
    print("Five receipts and 110 claims verified", flush=True)


if __name__ == "__main__":
    engine = local(shadow=True)
    seed_previous(engine)
    qualify(engine, scale=True)
    data = json.loads((OUT/"scale_full.json").read_bytes())
    groups = data.pop("groups")
    require(len(groups) == 1 and len(data["rows"]) == 100 and
            all(r["cohort"] in groups for r in data["rows"]), "Cohort mismatch")
    plain = encode(data)
    wire = lzma.compress(plain, format=lzma.FORMAT_XZ, preset=4)
    (OUT/"scale.xz").write_bytes(wire)
    result = dict(wire=sha(wire), plain=sha(plain), wire_size=len(wire), plain_size=len(plain),
                  claims=data["queue"], count=len(data["rows"]), plan=data["plan"],
                  positions=sum(len(r["positions"]) for r in data["rows"]), cohort=next(iter(groups)))
    save("scope.json",result)
    print(result, flush=True)
