"""Shared 13F receipt storage for the supervised pilot. Never auto-migrate."""
import json
from sqlalchemy import select, text, update
from app.services import direct_13f_queue as queue
from app.services.feed_source_control import writer_transaction
from app.services.direct_feed_store import dumps
from common import require, BOUNDARY, encode
from packet import sha

DESTINATION = "congress_tracker_prod_20260506"


def destination(db):
    require(db.get_bind().dialect.name=="postgresql" and tuple(db.execute(text(
        "SELECT current_database(), current_schema(), pg_is_in_recovery(), "
        "current_setting('server_version_num')::int / 10000")).one())==(DESTINATION,"public",False,17),
        "Wrong transfer destination")


def provision(db):
    """Explicit approved migration only. Caller owns one transaction and rollback."""
    destination(db)
    db.execute(text("SET LOCAL lock_timeout='100ms'"))
    db.execute(text("SET LOCAL statement_timeout='2s'"))
    db.execute(text("""CREATE TABLE public.direct_13f_peer_set(
        digest text PRIMARY KEY, members text NOT NULL,
        CHECK (digest=encode(sha256(convert_to(members,'UTF8')),'hex')))"""))
    db.execute(text("""CREATE TABLE public.direct_13f_peer_receipt(
        document_id integer PRIMARY KEY REFERENCES public.direct_feed_publications(document_id),
        digest text NOT NULL REFERENCES public.direct_13f_peer_set(digest),
        original_hash text NOT NULL CHECK (original_hash ~ '^[0-9a-f]{64}$'))"""))


def save_group(db,row):
    digest=row["cohort"]
    members=encode(row["report"]["evidence"]["comparisons"]).decode()
    require(sha(members.encode())==digest,"Unverified peer list")
    db.execute(text("""INSERT INTO public.direct_13f_peer_set(digest,members)
                    VALUES (:d,:m) ON CONFLICT(digest) DO NOTHING"""),dict(d=digest,m=members))
    require(db.scalar(text("""SELECT digest=encode(sha256(convert_to(members,'UTF8')),'hex')
                      FROM public.direct_13f_peer_set WHERE digest=:d FOR SHARE NOWAIT"""),
                      dict(d=digest)) is True,"Missing or changed cohort")


def reduce_report(row):
    report = row["report"]
    evidence = dict(report["evidence"])
    evidence.pop("comparisons")
    evidence["peer_set_sha256"] = row["cohort"]
    evidence["peer_set_version"] = 1
    return dumps(dict(report,evidence=evidence))


def link(db,row):
    db.execute(text("INSERT INTO public.direct_13f_peer_receipt VALUES (:i,:d,:h)"),
               dict(i=row["doc"],d=row["cohort"],h=row["report_sha256"]))


def expand(saved,members):
    report = json.loads(saved)
    e = report["evidence"]
    require(e.pop("peer_set_version")==1 and e.pop("peer_set_sha256")==sha(members.encode()),
            "Invalid comparison proof")
    e["comparisons"] = json.loads(members)
    return dumps(report)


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


def logical_read(db, rows, *, inline_only=False):
    destination(db)
    expected={r["doc"]:r["report_sha256"] for r in rows}
    require(len(expected)==len(rows)>0,"Empty or duplicate receipt scope")
    links={} if inline_only else {i:(g,h) for i,g,h in db.execute(text(
        "SELECT document_id,digest,original_hash FROM public.direct_13f_peer_receipt WHERE document_id=ANY(:ids)"),
        dict(ids=list(expected)))}
    groups={} if not links else dict(db.execute(text(
        "SELECT digest,members FROM public.direct_13f_peer_set WHERE digest=ANY(:keys)"),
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


def restore_inline(db, plan, expected, check):
    """Restore up to five authorized receipts under a fresh maintenance permit.
    Leave the tables intact. No publication, filing or position is ever removed.
    """
    require(0<len(expected)<=5 and check("before_restore") is True,"Unapproved restoration")
    require(not db.in_transaction(),"Rollback needs a fresh session")
    slots=queue.slots
    with writer_transaction(db,"sec_13f","sec_edgar") as ctl:
        destination(db)
        require(ctl.generation==1 and ctl.publish_since.isoformat()==BOUNDARY,"Source authority drift")
        db.execute(text("SET LOCAL lock_timeout='100ms'"))
        db.execute(text("SET LOCAL statement_timeout='2s'"))
        claims=db.execute(text("""SELECT l.document_id,l.digest,l.original_hash
            FROM public.direct_13f_peer_receipt l JOIN public.direct_13f_queue q ON q.document_id=l.document_id
            WHERE q.plan=:plan ORDER BY q.ordinal LIMIT 5 FOR UPDATE OF l,q NOWAIT"""),dict(plan=plan)).all()
        groups=dict(db.execute(text("SELECT digest,members FROM public.direct_13f_peer_set WHERE digest=ANY(:digests) FOR SHARE NOWAIT"),dict(digests=list({g for _,g,_ in claims}))).all()) if claims else {}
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
            deleted=db.execute(text("delete from public.direct_13f_peer_receipt where document_id=:i and digest=:g"),
                               dict(i=i,g=group))
            require(deleted.rowcount==1,"Lost peer link")
            require(check("restore_receipt") is True,"Restoration interrupted")
        require(check("before_commit") is True,"Restoration revoked")
    return len(claims)
