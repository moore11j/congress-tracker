"""Local dual-format reader and bounded conversion to inline receipts.

This rehearsal accepts only the disconnected destination. Conversion requires
an independently pinned expectation per document. No live DDL or rollback CLI.
"""
import json
from sqlalchemy import select,text,update
from app.services import direct_13f_queue as queue
from app.services.feed_source_control import writer_transaction
from compact import expand
from common import require, BOUNDARY
from packet import sha


def decode(saved, link, groups, expected):
    evidence=json.loads(saved)["evidence"]
    if "comparisons" in evidence:
        require(link is None and "peer_set_version" not in evidence and "peer_set_sha256" not in evidence,
                "Ambiguous inline evidence")
        raw=saved
    else:
        require(link is not None and link[0] in groups and link[1]==expected and
                link[0]==evidence.get("peer_set_sha256") and evidence.get("peer_set_version")==1,
                "Missing or changed peer link")
        raw=expand(saved,groups[link[0]])
    require(sha(raw.encode())==expected,"Full receipt digest mismatch")
    return raw


def require_sandbox(db):
    require(db.scalar(text("select current_database()"))=="shadow13f" and
            db.get_bind().url.host=="127.0.0.1","Local rollback only")


def logical_read(db, rows, *, inline_only=False):
    require_sandbox(db)
    expected={r["doc"]:r["report_sha256"] for r in rows}
    require(len(expected)==len(rows)>0,"Empty or duplicate receipt scope")
    links={} if inline_only else {i:(g,h) for i,g,h in db.execute(text(
        "SELECT document_id,digest,original_hash FROM lab_peer_link WHERE document_id=ANY(:ids)"),
        dict(ids=list(expected)))}
    groups={} if not links else dict(db.execute(text(
        "SELECT digest,members FROM lab_peer_proof WHERE digest=ANY(:keys)"),
        dict(keys=sorted({g for g,h in links.values()}))).all())
    compact=len(links)
    ids=set()
    for i,saved in db.execute(select(queue.Receipt.document_id,queue.Receipt.report_json)
                               .where(queue.Receipt.document_id.in_(list(expected)))
                               .execution_options(yield_per=12)):
        require(i in expected and i not in ids,"Receipt outside frozen plan")
        decode(saved,links.pop(i,None),groups,expected[i])
        ids.add(i)
    require(ids==set(expected) and not links,"Receipt/link population changed")
    return dict(inline=len(ids)-compact,compact=compact,total=len(ids))


def rollback_batch(db, plan, expected, *, inject=False):
    require(not db.in_transaction(),"Rollback needs a fresh session")
    slots=queue.slots
    with writer_transaction(db,"sec_13f","sec_edgar") as ctl:
        require_sandbox(db)
        require(ctl.generation==1 and ctl.publish_since.isoformat()==BOUNDARY,"Source authority drift")
        db.execute(text("SET LOCAL lock_timeout='100ms'"))
        db.execute(text("SET LOCAL statement_timeout='2s'"))
        claims=db.execute(text("""SELECT l.document_id,l.digest,l.original_hash
            FROM lab_peer_link l JOIN direct_13f_queue q ON q.document_id=l.document_id
            WHERE q.plan=:plan ORDER BY q.ordinal LIMIT 8 FOR UPDATE OF l,q NOWAIT"""),dict(plan=plan)).all()
        groups=dict(db.execute(text("SELECT digest,members FROM lab_peer_proof FOR SHARE NOWAIT")).all())
        for i,group,original in claims:
            require(i in expected,"Unknown transfer target")
            row=expected[i]
            claim=db.execute(select(slots).where(slots.c.plan==plan,slots.c.document_id==i)).one()
            require(db.scalar(select(slots.c.plan).where(slots.c.document_id==i,slots.c.plan!=plan).limit(1))
                    is None,"Ambiguous queue owner")
            receipt=db.scalars(select(queue.Receipt).where(queue.Receipt.document_id==i)
                               .with_for_update(nowait=True)).one()
            key=(i,row["source"],row["metadata"])
            require((claim.document_id,claim.source,claim.metadata_hash)==key and receipt.id==claim.receipt_id and
                    queue._proof(receipt,key,ctl.generation,BOUNDARY)==claim.proof,"Queue proof drift")
            receipt.report_json=decode(receipt.report_json,(group,original),groups,row["report_sha256"])
            db.flush()
            new_proof=queue._proof(receipt,key,ctl.generation,BOUNDARY)
            changed=db.execute(update(slots).where(slots.c.plan==plan,slots.c.document_id==i,
                               slots.c.proof==claim.proof).values(proof=new_proof))
            require(changed.rowcount==1,"Lost queue ownership")
            deleted=db.execute(text("delete from lab_peer_link where document_id=:i and digest=:g"),
                               dict(i=i,g=group))
            require(deleted.rowcount==1,"Lost peer link")
            if inject:
                raise InterruptedError("conversion fault")
    return len(claims)


def retire(db):
    """Optional lab cleanup only. Never make restored readers wait for DDL."""
    from sqlalchemy.exc import OperationalError
    require(not db.in_transaction(),"Fresh retirement transaction required")
    try:
        with writer_transaction(db,"sec_13f","sec_edgar"):
            require_sandbox(db)
            db.execute(text("SET LOCAL lock_timeout='100ms'"))
            # Removing a foreign key also locks the referenced table. Take
            # every required lock without queuing. Defer cleanup if busy.
            db.execute(text("LOCK TABLE lab_peer_link, lab_peer_proof, direct_feed_publications "
                            "IN ACCESS EXCLUSIVE MODE NOWAIT"))
            require(db.scalar(text("SELECT count(*) FROM lab_peer_link"))==0,"Rollback not finished")
            db.execute(text("DROP TABLE lab_peer_link"))
            db.execute(text("DROP TABLE lab_peer_proof"))
    except OperationalError as exc:
        if getattr(exc.orig,"sqlstate",None)=="55P03":
            return False
        raise
    return True


def repeat_fixture(engine,plan,rows):
    """Reconstruct the mixed fixture in a rolled-back sandbox without changing filings."""
    from compact import reduce_report,link
    from sqlalchemy.orm import Session
    with Session(engine) as db:
        require(logical_read(db,rows)==dict(inline=len(rows),compact=0,total=len(rows)),"Expected recovered queue")
        db.rollback()
        for start in range(100,len(rows),8):
            with writer_transaction(db,"sec_13f","sec_edgar") as ctl:
                require_sandbox(db)
                require(ctl.generation==1 and ctl.publish_since.isoformat()==BOUNDARY,"Authority drift")
                for row in rows[start:start+8]:
                    i=row["doc"]
                    claim=db.execute(select(queue.slots).where(queue.slots.c.document_id==i)
                                     .with_for_update(nowait=True)).one()
                    r=db.scalars(select(queue.Receipt).where(queue.Receipt.document_id==i)
                                 .with_for_update(nowait=True)).one()
                    key=(i,row["source"],row["metadata"])
                    require(claim.plan==plan and r.id==claim.receipt_id and
                            queue._proof(r,key,1,BOUNDARY)==claim.proof,"Changed queue fixture")
                    decode(r.report_json,None,{},row["report_sha256"])
                    r.report_json=reduce_report(row)
                    db.flush()
                    link(db,row)
                    changed=db.execute(update(queue.slots).where(queue.slots.c.plan==plan,
                           queue.slots.c.document_id==i,queue.slots.c.proof==claim.proof)
                           .values(proof=queue._proof(r,key,1,BOUNDARY)))
                    require(changed.rowcount==1,"Fixture update lost")
