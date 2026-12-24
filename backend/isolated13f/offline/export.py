"""Emit verified, bounded local pages. Only publishable rows are eligible for shadow COPY."""
from collections import Counter
import gzip
import json
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.models import InstitutionalFiling as Filing, InstitutionalPosition as Position
from app.services import direct_13f_queue as queue
from app.services.direct_feed_store import dumps
from app.services.direct_13f_worker import _state_hash
from common import local, require, OUT, save, encode, digest
from packet import validate, sha, page_name, PAGE_ROWS, PAGE_BYTES


def plain(record):
    return json.loads(dumps({c.name: getattr(record, c.name) for c in record.__table__.columns
                            if c.name not in ("id","filing_id","created_at","updated_at","processed_at")}))


def packets(db, data, identifiers=()):
    pending, done = queue._resume(db, data["plan"], identifiers, False, lambda stage: True)
    require(not pending and done == len(data["ids"]), "Unfinished queue")
    slots, Doc, Receipt = queue.slots, queue.Doc, queue.Receipt
    query = (select(slots.c.ordinal, slots.c.proof, Doc, Receipt)
             .join_from(slots, Doc, Doc.id == slots.c.document_id)
             .join_from(slots, Receipt, Receipt.id == slots.c.receipt_id)
             .where(slots.c.plan == data["plan"]).order_by(slots.c.ordinal))
    for ordinal, proof, doc, receipt in db.execute(query.execution_options(yield_per=16)):
        require(data["ids"][ordinal] == doc.id, "Identity drift")
        meta = json.loads(doc.metadata_json)
        report = json.loads(receipt.report_json)
        result = dict(ordinal=ordinal, doc=doc.id, accession=meta["key"], date=meta["filing_date"],
                      source=doc.content_hash, proof=proof, metadata=receipt.metadata_hash,
                      status=receipt.status, created=bool(report["inserted_filings"]), reason=report.get("reason"), state=report.get("canonical_sha256"),
                      report_sha256=sha(receipt.report_json.encode()), filing=None, positions=[])
        if receipt.status == "existing":
            filing = db.scalars(select(Filing).where(Filing.accession_number == doc.source_key)).one()
            require(_state_hash(db, filing) == result["state"] and not report["inserted_positions"],
                    "Pre-existing canonical drift")
        elif receipt.status != "held":
            filing = db.scalars(select(Filing).where(Filing.accession_number == doc.source_key)).one()
            require(report["inserted_filings"] in (0,1), "Invalid filing count")
            result["filing"] = plain(filing)
            result["positions"] = [plain(p) for p in db.scalars(
                select(Position).where(Position.filing_id == filing.id).order_by(Position.id))]
        require(report["inserted_positions"] == len(result["positions"]), "Position count drift")
        validate(result)
        yield result


def main():
    data = json.loads((OUT/"plan.json").read_bytes())
    totals = json.loads((OUT/"drain.json").read_bytes())
    pages, buffer = [], bytearray()
    waiting = []
    buffered = 0
    counts, reasons, positions = Counter(), Counter(), Counter()
    def flush():
        nonlocal buffered
        if not buffer:
            return
        number = len(pages)
        dest = OUT/page_name(number)
        with gzip.open(dest, "xb", compresslevel=1) as stream:
            stream.write(buffer)
        pages.append(dict(sha256=sha(buffer), bytes=len(buffer), rows=buffered,
                          compressed=dest.stat().st_size))
        buffer.clear()
        buffered = 0
    with Session(local()) as db:
        db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        for row in packets(db, data):
            line = encode(row) + b"\n"
            require(len(line) <= PAGE_BYTES, "Oversize filing")
            if len(buffer)+len(line) > PAGE_BYTES or buffered >= PAGE_ROWS:
                flush()
            buffer.extend(line)
            buffered += 1
            counts[row["status"]] += 1
            positions[row["status"]] += len(row["positions"])
            if row["status"] == "waiting":
                period = row["filing"]["report_period_end"]
                missing = [p["cusip"] for p in row["positions"]
                           if p["normalized_symbol"] is None and not p["put_call"]]
                waiting.append(dict(doc=row["doc"], period=period, missing=missing))
            if row["reason"]:
                reasons[row["reason"]] += 1
            if counts.total() % 500 == 0:
                print("Validated", counts.total(), positions.total())
        flush()
    require(counts == totals["counts"] and positions.total() == totals["positions"]
            and counts.total() == 5000, "Export totals drift")
    save("dependencies.json", waiting)
    save("manifest.json", dict(dependencies_sha256=digest(OUT/"dependencies.json"), version=1, plan=data["plan"], input_sha256=digest(OUT/"plan.json"),
                              pages=pages, counts=counts, positions=positions, reasons=reasons))
    root = digest(OUT/"manifest.json")
    (OUT/"manifest.sha256").write_text(root)
    print("Local export", root, counts, positions)


if __name__ == "__main__":
    main()
