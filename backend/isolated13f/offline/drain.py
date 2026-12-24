"""Use the unchanged worker, including its source locks, COPY writer and per-visit proofs."""
from collections import Counter
from indexed import Snapshot
import hashlib
import json
import time

from sqlalchemy import select, func, text
from sqlalchemy.orm import Session
from sqlalchemy.exc import OperationalError
from app.models import Event, EmailDelivery, InstitutionalPosition, InstitutionalFiling
from app.services import direct_13f_queue as queue
from common import local, require, OUT, save, encode


def count(db, model):
    return db.scalar(select(func.count()).select_from(model))


def run(engine=None, synthetic=False):
    engine = engine or local()
    data = json.loads((OUT/"plan.json").read_bytes())
    ids, plan = data["ids"], data["plan"]
    with Session(engine) as db:
        initial = count(db, InstitutionalPosition)
        require(initial == (2 if synthetic else 1010031) and not count(db, queue.Receipt), "Unexpected baseline")
    start = time.monotonic()
    with Session(engine) as db:
        snapshot = Snapshot(db, ids, data["peers"])
    indexed = time.monotonic() - start
    compared = 0
    if not synthetic:
        from checks import compare_real
        with Session(engine) as db:
            compared = compare_real(db, ids, snapshot)
        print("Original peer decisions matched", compared)
    checked = time.monotonic()-start-indexed
    committed = []
    counts = Counter()
    checkpoints = []
    def after(doc, status):
        require(doc == ids[len(committed)], "Queue order drift")
        counts[status] += 1
        committed.append(doc)
        n = len(committed)
        if n in (1,5,20,50) or n % 100 == 0:
            elapsed = round(time.monotonic()-start, 3)
            print(n, counts, elapsed)
            checkpoints.append([n, elapsed])
            save("progress.json", dict(committed=n, counts=counts, seconds=elapsed, checkpoints=checkpoints))
    locks = []
    def drain(limit):
        start_at = len(committed)
        while True:
            try:
                with Session(engine) as db:
                    left = limit - (len(committed) - start_at)
                    result = snapshot.drain(db, plan, left, after)
                require(result["previous"] + result["processed"] == len(committed), "Resume drift")
                return dict(previous=start_at, processed=len(committed)-start_at, remaining=result["remaining"],
                            last_attempt=result)
            except OperationalError as exc:
                if getattr(exc.orig, "sqlstate", None) != "55P03" or len(locks) >= 10:
                    raise
                with Session(engine) as db:
                    require(count(db, queue.Receipt) == len(committed), "Uncertain commit")
                locks.append(len(committed))
                time.sleep(1)
    first = drain(2500)
    require(first["remaining"] == 2500, "Unexpected checkpoint")
    second = drain(2500)
    require(second["previous"] == 2500 and second["remaining"] == 0 and committed == ids, "Resume drift")
    seconds = time.monotonic()-start
    replay = drain(5000)
    require(replay["processed"] == 0 and replay["previous"] == 5000, "Replay wrote new rows")
    with Session(engine) as db:
        Receipt = queue.Receipt
        rows = db.execute(select(Receipt.document_id, Receipt.status, Receipt.source_hash)
                          .order_by(Receipt.document_id)).all()
        require(len(rows) == 5000 and set(ids) == {r[0] for r in rows}, "Receipt set drift")
        require(not count(db, Event) and not count(db, EmailDelivery), "Customer effects")
        result = dict(real_controls=compared, control_seconds=round(checked,3), index_seconds=round(indexed,3), seconds=round(seconds,3), filings_per_hour=round(len(ids)*3600/seconds),
                      counts=counts, positions=count(db, InstitutionalPosition)-initial,
                      locks=locks, filings=count(db, InstitutionalFiling)-(0 if synthetic else 1686), events=0, emails=0,
                      database_bytes=db.scalar(text("select pg_database_size(current_database())")),
                      decisions_sha256=hashlib.sha256(json.dumps([list(r) for r in rows]).encode()).hexdigest(),
                      replay=replay, checkpoints=checkpoints, first=first, second=second)
        result["synthetic"] = synthetic
        save("drain.json", result)
        return result


if __name__ == "__main__":
    run()
