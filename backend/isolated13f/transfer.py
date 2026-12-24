"""One pinned transfer under the existing isolated worker, never a scheduler."""
from pathlib import Path
import os
from app.services.direct_13f_change_guard import PageGuard
from app.services.feed_source_control import writer_transaction
from app.services.institutional_reference import reference_identity
import transfer_wire as wire
from packet import validate
from transfer_receipts import destination, save_group, reduce_report, link, logical_read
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

PACKET_SHA="370e4584b439c111f62833b7fc27a9bfd8a8bb96c17e173312a7f304d633ac96"
ROOT="b421aa538587b731657ac79d3318c29f45452c242ebbe4228df55b00e883d0df"
PACKET=Path("/tmp/walnut-transfer.json")


def plain(record):
    return json.loads(dumps({c.name:getattr(record,c.name) for c in record.__table__.columns
                             if c.name not in ("id","filing_id","created_at","updated_at","processed_at")}))


def payload(manifest):
    digest = manifest.get("transfer_sha256")
    large = digest == wire.WIRE
    require((large and "-continuation-" in manifest["run"] or
             digest == PACKET_SHA and "-trial-" in manifest["run"])
            and not manifest["pending"] and not manifest["prepared"] and len(manifest["groups"])==1
            and 0<manifest["end"]-manifest["start"]<=600,"Outside reviewed transfer")
    if large:
        with PACKET.with_suffix(".xz").open("rb") as stream:
            data = wire.unpack(stream.read(wire.MAX_WIRE + 1))
    else:
        with PACKET.open("rb") as stream:
            raw=stream.read(1_000_001)
        require(len(raw)<=1_000_000 and sha(raw)==PACKET_SHA,"Transfer packet digest changed")
        data=json.loads(raw)
        require(data["version"]==1 and len(data["rows"])==5
                and sum(len(r["positions"]) for r in data["rows"])==216,"Unexpected packet scope")
    require(data["root"]==ROOT and manifest["groups"]==[data["targets"]],"Unexpected packet scope")
    if not large:
        validate_reports(data)
    return data


def validate_reports(data):
    rows=data["rows"]
    for n,(r,(i,size,day)) in enumerate(zip(rows,data["targets"],strict=True)):
        validate(r)
        require((r["ordinal"],r["doc"],r["date"],r["status"],r["created"])==
                (n,i,day,"published",True) and day<BOUNDARY,"Invalid transfer target")
        report=r["report"]
        evidence=data["groups"][r["cohort"]]
        require(sha(encode(evidence))==r["cohort"] and r["source"] in evidence,"Invalid peer group")
        report["evidence"]["comparisons"]=evidence
        require(sha(dumps(report).encode())==r["report_sha256"] and report["status"]=="published"
                and report["canonical_sha256"]==r["state"] and report["inserted_filings"]==1
                and report["inserted_positions"]==len(r["positions"])
                and report["derived_state"]=="historical_no_alerts" and not any(report.get(k) for k in
                ("feed_events","email_deliveries","holder_event_ids","event_ids","changes","activity_events")),
                "Unapproved receipt effects")
        md=json.loads(r["filing"]["raw_metadata_json"])["_walnut_direct_13f"]
        for ref in md.get("reference_evidence",[]):
            c,p=ref["cusip"],ref["report_period"]
            candidate=data["references"][c+":"+p]
            require(p==r["filing"]["report_period_end"] and
                    reference_identity(candidate,cusip=c,report_period=p,observed_by="2026-12-23T23:59:59+00:00")==ref,
                    "Reference identity mismatch")
    return data


def ownership(db,data):
    count = 110 if data["version"] == 2 else 105
    slots=db.execute(select(queue.slots).order_by(queue.slots.c.plan,queue.slots.c.ordinal).limit(count+1)).all()
    require(len(slots)==count and sha(encode([list(r) for r in slots]))==data["queue"],"Queue ownership drift")


def source(db,r,size):
    doc,raw=db.execute(select(queue.Doc,Revision.source_bytes).join(Revision,
        (Revision.document_id==queue.Doc.id)&(Revision.content_hash==queue.Doc.content_hash))
        .where(queue.Doc.id==r["doc"])).one()
    m=json.loads(doc.metadata_json)
    _source_url(m)
    require(doc.feed=="sec_13f" and doc.status=="parsed" and doc.content_hash==sha(raw)==r["source"]
            and len(raw)==size and doc.source_key==m["key"]==r["accession"] and doc.source_url==m["url"]==
            r["filing"]["filing_url"] and m["filing_date"]==r["date"] and queue._hash(m)==r["metadata"],
            "Original changed")


def preflight(db,data,check):
    destination(db)
    db.execute(text("SET LOCAL statement_timeout='2s'"))
    db.execute(text("SET LOCAL lock_timeout='100ms'"))
    require(db.scalar(text("""SELECT to_regclass('public.direct_13f_peer_set') IS NOT NULL AND
                       to_regclass('public.direct_13f_peer_receipt') IS NOT NULL""")),"Missing receipt schema")
    ownership(db,data)
    if data["version"] == 2:
        require(check("peer_set") is True, "No current permit")
        stored = db.scalar(text("SELECT members FROM public.direct_13f_peer_set "
                                "WHERE digest=:d AND octet_length(members) <= 1000000"),
                           dict(d=wire.COHORT))
        require(stored and sha(stored.encode()) == wire.COHORT, "Missing or changed peer group")
        data["groups"] = {wire.COHORT: json.loads(stored)}
        validate_reports(data)
    token=capture(db)
    stream=db.execute(select(queue.Doc.id,queue.Doc.content_hash,queue.Doc.metadata_json)
        .where(queue.Doc.feed=="sec_13f",queue.Doc.status=="parsed")
        .order_by(queue.Doc.id).execution_options(yield_per=500))
    records=[]
    for i,h,m in stream:
        if len(records)%500==0:
            require(check("inventory") is True,"No current permit")
        records.append([i,h,queue._hash(json.loads(m))])
    require(len(records)==token["documents"]==16850 and sha(encode(records))==data["inventory"],"Peer inventory drift")
    for r,(_,size,_) in zip(data["rows"],data["targets"],strict=True):
        require(check("target") is True, "No current permit")
        source(db,r,size)
        reject_overlap(db,r["filing"])
        confirm_symbols(db,r,json.loads(r["filing"]["raw_metadata_json"]))
    verify(db,token)
    db.rollback()
    return token


def reserve(db,data,token,identifiers,check):
    ids=[r["doc"] for r in data["rows"]]
    slots=queue.slots
    with writer_transaction(db,"sec_13f","sec_edgar") as ctl:
        require(ctl.generation==1 and ctl.publish_since.isoformat()==BOUNDARY,"Source authority drift")
        db.execute(text("SET LOCAL lock_timeout='100ms'"))
        db.execute(text("SET LOCAL statement_timeout='2s'"))
        ownership(db,data)
        PageGuard(db,token)()
        targets=queue._targets(db,ids)
        require(targets==[(r["doc"],r["source"],r["metadata"]) for r in data["rows"]]
                and db.scalar(select(queue.Receipt.id).where(queue.Receipt.document_id.in_(ids)).limit(1)) is None
                and db.scalar(select(slots.c.plan).where(slots.c.document_id.in_(ids)).limit(1)) is None,
                "New claim or publication")
        plan=queue._plan(ctl,targets,identifiers,False)
        require(plan==data["plan"],"Parser or reviewed identifier corpus changed")
        require(check("queue_write") is True,"No permission to claim")
        db.execute(slots.insert(),[dict(plan=plan,ordinal=n,document_id=i,source=h,metadata_hash=m)
                                  for n,(i,h,m) in enumerate(targets)])
        require(check("queue_commit") is True,"Permission revoked")
    return plan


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


def _write(db, item, guard, row, size, *, existing_group=False):
    require((row["doc"],row["source"],row["metadata"])==item.target and row["created"]
            and row["status"]=="published" and row["date"]<BOUNDARY,"Target mismatch")
    f = row["filing"]
    meta = json.loads(f["raw_metadata_json"])
    raw_receipt = dumps(row["report"])
    require(sha(raw_receipt.encode())==row["report_sha256"], "Receipt drift")
    raw_receipt = reduce_report(row)
    with _publication_transaction(db,guard,queue_item=item) as control:
        destination(db)
        require(control.generation==1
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
        source(db,row,size)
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
        if existing_group:
            # Never recreate a lost prerequisite. The FK and logical read below
            # also check the group and full receipt in this transaction.
            require(db.scalar(text("SELECT digest FROM public.direct_13f_peer_set "
                                   "WHERE digest=:d FOR SHARE NOWAIT"),
                              dict(d=row["cohort"])) == wire.COHORT, "Peer group missing")
        else:
            save_group(db,row)
        link(db,row)
        logical_read(db,[row])


def publish(db,manifest,identifiers,limit,check):
    digest = manifest.get("transfer_sha256")
    require((digest == PACKET_SHA and limit == 5 or digest == wire.WIRE and limit == wire.COUNT)
            and os.getenv("WALNUT_13F_CHANGE_GUARD")=="1" and
            os.getenv("WALNUT_13F_TRANSFER_SHA")==digest,"No supervised transfer authorization")
    data=payload(manifest)
    require(all(r["report"]["evidence"]["identifiers"]==[d["content_hash"] for d in identifiers]
                for r in data["rows"]),"Staged identifiers changed")
    token=preflight(db,data,check)
    plan=reserve(db,data,token,identifiers,check)
    pending,done=queue._resume(db,plan,identifiers,False,check)
    db.rollback()
    require(not done and len(pending)==limit,"Fresh trial required")
    guard=PageGuard(db,token)
    for item,row,(_,size,_) in zip(pending,data["rows"],data["targets"],strict=True):
        _write(db,item,guard,row,size,existing_group=data["version"] == 2)
    remaining,done=queue._resume(db,plan,identifiers,False,check)
    require(not remaining and done==limit and logical_read(db,data["rows"])["compact"]==limit,
            "Transfer reconciliation failed")
    db.rollback()
    return dict(status="ok",processed=done,feed_events=0,email_deliveries=0)
