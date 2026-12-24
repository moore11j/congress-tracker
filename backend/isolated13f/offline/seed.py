"""Rebuild disposable source and reference state from pinned, offline inputs."""
import base64
from datetime import date
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import itertools
import shutil
import time

from sqlalchemy import text, insert
from sqlalchemy.orm import Session
from app.db import Base
from app.models import InstitutionalPosition, InstitutionalFiling
from app.services import direct_13f_queue as queue, direct_13f_preparation as prep
from app.services.direct_13f_change_guard import provision
from app.services.direct_feed_store import DirectFeedDocument as Doc, DirectFeedRevision as Revision
from app.services.feed_source_control import select_feed_source
from common import local, save, require, digest, BOUNDARY

SOURCES = {
    "/originals.gz": "6db1fef8849db933d0bdcac65c87a96b03f5dfb98e4a95cb8e7c46f42134ee7c",
    "/order.json": "76063888b778c8f1385713b1ab8481d5291cd96a7c95c35416e0fd04fb0c82db",
    "/union.db": "a4fb148980b21b0be90569805a928eca050349e04d9806eed1e8227d9fd1f4d7",
}


def references(engine, *, destination=False):
    src = sqlite3.connect("file:/tmp/union.db?immutable=1&mode=ro", uri=True)
    with engine.begin() as db:
        for model, table, expected in [(InstitutionalFiling,"filings",1686),
                                       (InstitutionalPosition,"positions",1010031)]:
            target = model.__tablename__
            cols = list(model.__table__.columns.keys())
            with db.connection.driver_connection.cursor() as cur:
                records = src.execute("select record from records where table_name=?", (table,))
                while batch := list(itertools.islice(records, 20000)):
                    with cur.copy(f"COPY {target} ({','.join(cols)}) FROM STDIN") as sink:
                        for (payload,) in batch:
                            row = json.loads(payload)
                            sink.write_row(tuple(row[k] for k in cols))
            count, last = db.execute(text(f"select count(*),max(id) from {target}")).one()
            require(count == expected, "Reference rows missing")
            db.execute(text(f"select setval(pg_get_serial_sequence('{target}','id'),:last)"), dict(last=last))
            if not destination or table=="positions":
                db.execute(text(f"create index lab_{table}_quarter on {target}(ltrim(cik,'0'),report_year,report_quarter)"))
            print("Seeded", table, count, last)
        db.execute(text("create index lab_cusip on institutional_positions(cusip, filing_date) "
                        "include (normalized_symbol,filing_id) where normalized_symbol is not null"))
        if not destination:
            db.execute(text("""create index lab_derived on institutional_filings(id)
                               where raw_metadata_json like '%"reference_evidence"%'"""))
    src.close()


def originals(db):
    inventory, docs, revisions, size = {}, [], [], 0
    def flush():
        if docs:
            db.execute(insert(Doc), docs)
            db.execute(insert(Revision), revisions)
            db.commit()
            docs.clear()
            revisions.clear()
    with gzip.open("/tmp/originals.gz") as stream:
        for line in stream:
            x = json.loads(line)["row"]
            if x["status"] != "parsed":
                continue
            i, m = x["id"], x["metadata"]
            raw = base64.b64decode(x["raw_base64"], validate=True)
            sha = hashlib.sha256(raw).hexdigest()
            require(i not in inventory and sha == x["content_hash"], "Invalid archived original")
            inventory[i] = [len(raw), m["filing_date"]]
            docs.append(dict(id=i, feed="sec_13f", source_key=m["key"], source_url=m["url"],
                             metadata_json=json.dumps(m), content_hash=sha, status="parsed"))
            revisions.append(dict(id=i, document_id=i, content_hash=sha, source_text="", source_bytes=raw,
                                  parsed_json="{}"))
            size += len(raw)
            if len(docs) >= 25 or size >= 8000000:
                flush()
                size = 0
            if len(inventory) % 2000 == 0:
                print("Loaded", len(inventory))
    flush()
    require(len(inventory) == 16675, "Incomplete archived peer population")
    order = json.loads(Path("/tmp/order.json").read_bytes())["order"]
    ids, skipped = [], []
    for i, n, day in order:
        if inventory.get(i) == [n,day] and day < BOUNDARY:
            ids.append(i)
        else:
            skipped.append(i)
        if len(ids) == 5000:
            break
    require(len(ids) == len(set(ids)) == 5000, "Insufficient matching originals")
    return ids, skipped


def main():
    start = time.monotonic()
    engine = local()
    for name, sha in SOURCES.items():
        dest = Path("/tmp" + name)
        with open(name,"rb") as src, dest.open("xb") as writer:
            shutil.copyfileobj(src, writer, length=4*1024*1024)
        require(digest(dest) == sha, "Snapshot drift " + name)
        print("Verified", name)
    print("Inputs verified")
    Base.metadata.create_all(engine)
    prep.ensure_prepared_13f_schema(engine)
    queue.queue_metadata.create_all(engine)
    references(engine)
    with Session(engine) as db:
        select_feed_source(db, feed="sec_13f", provider="sec_edgar", publish_since=date.fromisoformat(BOUNDARY),
                           expected_generation=0, reason="Disconnected 13F rehearsal")
        db.commit()
        ids, skipped = originals(db)
    with engine.begin() as c:
        provision(c)
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.exec_driver_sql("VACUUM ANALYZE")
    print("Warmup starting", time.monotonic()-start)
    with Session(engine) as db:
        total = 0
        while True:
            result = prep.advance_preparation(db)
            db.commit()
            require(result["status"] != "busy", "Unexpected competing worker")
            total += result["processed"]
            if total % 500 < result["processed"]:
                print("Prepared", total, round(time.monotonic()-start, 2))
            if result["status"] == "sweep_complete":
                break
        require(total == 16675, "Partial preparation")
        plan = queue.enqueue(db, ids=ids, identifier_documents=[], use_staged_references=False,
                             check=lambda phase: True)
        save("plan.json", dict(plan=plan, ids=ids, skipped=skipped, sources=SOURCES, peers=total,
                               parser=prep.parser_version()))
        print("Queued", plan, len(ids), len(skipped))


if __name__ == "__main__":
    main()
