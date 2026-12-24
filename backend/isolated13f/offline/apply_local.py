"""Local-only destination adapter. Each first visit and queue proof commit together."""
from collections import defaultdict
from datetime import date, datetime, timezone
import json
from types import SimpleNamespace

from sqlalchemy import func, select, text
from app.models import (Event, InstitutionalFiling as Filing, InstitutionalPosition as Position,
                        InstitutionalActivityEvent, InstitutionalPositionChange)
from app.services.direct_feed_store import DirectFeedRevision as Revision, dumps
from app.services import direct_13f_queue as queue, institutional_activity as activity
from app.services.direct_13f_revision_guard import capture, verify
from app.services.direct_13f_publication import _legacy_identity_query
from app.services.direct_13f_worker import _state_hash, _publication_transaction
from app.services.direct_13f_copy import copy_positions
from app.services.institutional_reference import resolve_reference_candidate
from app.services.institutional_sec_snapshot import mapped_symbol
from app.services.direct_feed_worker import _source_url
from common import require, encode, BOUNDARY
from packet import sha
from export import plain


def verify_snapshot(db, expected, count=16675):
    # Hash every original in bounded read-only chunks before arming the change guard.
    token = capture(db)
    found = []
    Doc = queue.Doc
    query = (select(Doc.id,Doc.content_hash,Doc.metadata_json,Doc.source_key,Doc.source_url,
                    func.encode(func.sha256(Revision.source_bytes),"hex"))
             .join(Revision,(Revision.document_id==Doc.id)&(Revision.content_hash==Doc.content_hash))
             .where(Doc.feed=="sec_13f",Doc.status=="parsed").order_by(Doc.id))
    for i,h,m,key,url,actual in db.execute(query.execution_options(yield_per=100)):
        meta = json.loads(m)
        _source_url(meta)
        require(key==meta["key"] and url==meta["url"] and h==actual, "Source revision mismatch")
        found.append([i,h,queue._hash(meta)])
    require(len(found)==token["documents"]==count and sha(encode(found))==expected,"Peer inventory mismatch")
    verify(db,token)
    db.rollback()
    return token


def reject_overlap(db, f):
    key = f["cik"].lstrip("0")
    for model in (Filing,Position,InstitutionalPositionChange,InstitutionalActivityEvent):
        q = select(model.id).where(func.ltrim(model.cik,"0")==key,
            model.report_year==f["report_year"],model.report_quarter==f["report_quarter"])
        require(db.scalar(q.limit(1)) is None, "Holder quarter already exists")
    require(db.scalar(select(Filing.id).where(Filing.accession_number==f["accession_number"])) is None,
            "Accession already exists")
    for raw in db.scalars(select(Event.payload_json).where(Event.source_provider==activity.INSTITUTIONAL_EVENT_SOURCE,
                          func.ltrim(Event.member_bioguide_id,"0")==key)):
        payload = json.loads(raw or "{}")
        require(any(str(payload.get(k))!=str(f[k]) for k in ("report_year","report_quarter")),
                "Related feed event exists")


def confirm_symbols(db,row,meta):
    filing = row["filing"]
    identities = {r["cusip"]:r for r in meta["_walnut_direct_13f"].get("reference_evidence",[])}
    symbols = defaultdict(set)
    wanted = {p["cusip"] for p in row["positions"]}
    for c,s in db.execute(_legacy_identity_query(wanted,date.fromisoformat(row["date"]))):
        symbols[c].add(s)
    for p in row["positions"]:
        c = p["cusip"]
        current = mapped_symbol(c,symbols[c],filing["report_year"],filing["report_quarter"])
        if current is None and c in identities:
            current = resolve_reference_candidate(identities[c], symbols[c])
        require(current==p["normalized_symbol"]==p["symbol"],"Destination identity conflict")


def verify_record(db, row, filing):
    require(plain(filing)==row["filing"] and _state_hash(db,filing)==row["state"],"Filing state drift")
    stored = [plain(p) for p in db.scalars(select(Position).where(Position.filing_id==filing.id).order_by(Position.id))]
    require(stored==row["positions"],"Position payload drift")


def write(db, item, guard, row, compact=False):
    require((row["doc"],row["source"],row["metadata"])==item.target and row["created"]
            and row["status"]=="published" and row["date"]<BOUNDARY,"Target mismatch")
    f = row["filing"]
    meta = json.loads(f["raw_metadata_json"])
    raw_receipt = dumps(row["report"])
    require(sha(raw_receipt.encode())==row["report_sha256"], "Receipt drift")
    if compact:
        from compact import reduce_report, link
        raw_receipt = reduce_report(row)
    with _publication_transaction(db,guard,queue_item=item) as control:
        require(db.scalar(text("SELECT current_database()"))=="shadow13f" and control.generation==1
                and control.publish_since.isoformat()==BOUNDARY,"Destination mismatch")
        db.execute(text("SET LOCAL statement_timeout='2s'"))
        db.execute(text("SET LOCAL lock_timeout='100ms'"))
        doc = db.scalar(select(queue.Doc).where(queue.Doc.id==item.document_id).with_for_update(nowait=True))
        require(doc.feed=="sec_13f" and doc.status=="parsed" and doc.content_hash==row["source"]
                and doc.source_key==row["accession"] and doc.source_url==f["filing_url"]
                and queue._hash(json.loads(doc.metadata_json))==row["metadata"],"Source identity drift")
        require(db.scalar(select(queue.slots.c.plan).where(
            queue.slots.c.document_id==item.document_id,queue.slots.c.plan!=item.plan).limit(1)) is None,
            "Another plan owns this filing")
        reject_overlap(db,f)
        confirm_symbols(db,row,meta)
        candidate = activity.InstitutionalFilingCandidate(cik=f["cik"],holder_name=meta.get("name"),
            accession_number=f["accession_number"],filing_date=date.fromisoformat(f["filing_date"]),
            report_year=f["report_year"],report_quarter=f["report_quarter"],
            report_period_end=date.fromisoformat(f["report_period_end"]),filing_url=f["filing_url"],
            form_type="13F-HR",is_amendment=False,raw=meta)
        with db.begin_nested():
            activity.upsert_institutional_holder(db,candidate)
            filing,created = activity.upsert_institutional_filing(db,candidate)
            require(created,"Unexpected adoption")
            filing.raw_metadata_json = f["raw_metadata_json"]
            db.flush()
            copy_positions(db,filing,[SimpleNamespace(**p) for p in row["positions"]],item.check)
            verify_record(db,row,filing)
        # The worker requires receipts in the outer transaction. The writer
        # commits the filing, receipt, optional link and checkpoint together.
        db.add(queue.Receipt(document_id=item.document_id,source_hash=row["source"],
                             metadata_hash=row["metadata"],source_generation=control.generation,
                             publish_since=BOUNDARY,status="published",report_json=raw_receipt,
                             updated_at=datetime.now(timezone.utc)))
        db.flush()
        if compact:
            link(db,row)
