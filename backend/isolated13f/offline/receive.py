"""Disconnected second PG17 instance. No production schema, credentials or promotion path."""
import gzip
import json
import sys
from collections import Counter
from sqlalchemy import text
from common import local, require, OUT, save, encode, digest
from packet import PAGE_ROWS, PAGE_BYTES, sha, validate, page_name


def decoded(raw, expected, ids, offset):
    require(0 < len(raw) == expected["bytes"] <= PAGE_BYTES and sha(raw) == expected["sha256"],
            "Page digest mismatch")
    rows = [json.loads(line) for line in raw.splitlines()]
    require(0 < len(rows) == expected["rows"] <= PAGE_ROWS, "Page count drift")
    for i, row in enumerate(rows, offset):
        require(row["ordinal"] == i and row["doc"] == ids[i], "Order drift")
        validate(row)
    return rows


def provision(db):
    db.exec_driver_sql("CREATE TABLE checkpoints (page int PRIMARY KEY, root text NOT NULL, hash text NOT NULL)")
    db.exec_driver_sql("""CREATE TABLE filings (doc bigint PRIMARY KEY, accession text NOT NULL UNIQUE,
        page int NOT NULL REFERENCES checkpoints, header text NOT NULL, digest text NOT NULL)""")
    db.exec_driver_sql("""CREATE TABLE positions (doc bigint REFERENCES filings, ordinal int, payload text NOT NULL,
        PRIMARY KEY(doc,ordinal))""")


def transfer(engine, root, page, fingerprint, rows, fail=False):
    ready = [r for r in rows if r["status"] == "published" and r["created"]]
    with engine.begin() as db:
        previous = db.execute(text("SELECT root, hash FROM checkpoints WHERE page=:n"), dict(n=page)).first()
        if previous:
            require(tuple(previous) == (root, fingerprint), "Conflicting replay")
            return 0
        require(db.scalar(text("SELECT count(*) FROM checkpoints")) == page, "Incomplete predecessor")
        db.execute(text("INSERT INTO checkpoints VALUES (:p,:r,:h)"),dict(p=page,r=root,h=fingerprint))
        with db.connection.driver_connection.cursor() as cur:
            with cur.copy("COPY filings FROM STDIN") as target:
                for row in ready:
                    header = {k:v for k,v in row.items() if k != "positions"}
                    target.write_row((row["doc"],row["accession"],page,encode(header).decode(),sha(encode(row))))
            with cur.copy("COPY positions FROM STDIN") as target:
                for row in ready:
                    for j, pos in enumerate(row["positions"]):
                        target.write_row((row["doc"],j,encode(pos).decode()))
        if fail:
            raise InterruptedError("Rollback after COPY")
    return len(ready)


def reconcile(engine, expected):
    count = positions = 0
    with engine.connect() as db:
        query = text("SELECT doc,accession,header,digest FROM filings ORDER BY doc")
        for doc, accession, header, fingerprint in db.execute(query.execution_options(yield_per=25)):
            row = json.loads(header)
            require(row["status"] == "published" and row["created"] and doc == row["doc"] and accession == row["accession"],
                    "Forbidden staging row")
            row["positions"] = []
            for ordinal, payload in db.execute(text("SELECT ordinal,payload FROM positions WHERE doc=:d "
                                                    "ORDER BY ordinal"), dict(d=doc)):
                require(ordinal == len(row["positions"]), "Position gap")
                row["positions"].append(json.loads(payload))
            require(sha(encode(row)) == fingerprint == expected[doc], "Shadow round trip drift")
            positions += len(row["positions"])
            count += 1
    require(count == len(expected), "Missing ready filing")
    return count, positions


def rejected(fn, message):
    try:
        fn()
    except ValueError as error:
        if str(error) == message:
            return
        raise
    raise RuntimeError("Accepted invalid input")


def run(root):
    engine = local(shadow=True)
    raw_manifest = (OUT/"manifest.json").read_bytes()
    require(sha(raw_manifest) == root, "Unexpected transfer root")
    manifest = json.loads(raw_manifest)
    plan_bytes = (OUT/"plan.json").read_bytes()
    require(sha(plan_bytes) == manifest["input_sha256"], "Input drift")
    plan = json.loads(plan_bytes)
    ids = plan["ids"]
    require(len(set(ids)) == len(ids) == 5000 and manifest["plan"] == plan["plan"] and manifest["version"] == 1,
            "Unexpected scope")
    with engine.begin() as db:
        provision(db)
    offset = replay = writes = 0
    statuses, positions = Counter(), Counter()
    ready = {}
    expected_positions = 0
    rollback = False
    for page, spec in enumerate(manifest["pages"]):
        with gzip.open(OUT/page_name(page)) as stream:
            raw = stream.read(PAGE_BYTES + 1)
        rows = decoded(raw, spec, ids, offset)
        if page == 0:
            rejected(lambda: decoded(raw[:-1]+b"!",spec,ids,offset), "Page digest mismatch")
            rejected(lambda: decoded(raw,spec,ids[::-1],offset), "Order drift")
        for r in rows:
            statuses[r["status"]] += 1
            positions[r["status"]] += len(r["positions"])
            if r["status"] == "published" and r["created"]:
                expected_positions += len(r["positions"])
                ready[r["doc"]] = sha(encode(r))
        args = (engine,root,page,spec["sha256"],rows)
        if not rollback and ready:
            try:
                transfer(*args,fail=True)
            except InterruptedError:
                with engine.connect() as db:
                    require(db.scalar(text("select count(*) from checkpoints")) == page and
                            not db.scalar(text("select count(*) from filings")) and
                            not db.scalar(text("select count(*) from positions")), "Non-atomic copy")
                rollback = True
        writes += transfer(*args)
        replay += transfer(*args)
        if page == 0:
            rejected(lambda: transfer(engine,root,page,"wrong",rows), "Conflicting replay")
        offset += len(rows)
    require(rollback and statuses == manifest["counts"] and positions == manifest["positions"]
            and offset == len(ids) and replay == 0 and writes == len(ready), "Incomplete transfer")
    count, n = reconcile(engine, ready)
    require(n == expected_positions, "Published position drift")
    result = dict(root=root, pages=len(manifest["pages"]), validated=offset, staged=count, positions=n,
                  rollback=rollback, corrupt_rejected=True, order_rejected=True, conflict_rejected=True,
                  replay_inserts=replay, skipped=offset-count, production_writes=0)
    save("shadow.json", result)
    print(result)


if __name__ == "__main__":
    run(sys.argv[1])
