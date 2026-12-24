"""Experimental shadow-only storage. Never alter the production receipt reader."""
import json
from sqlalchemy import text,select
from app.services.direct_feed_store import dumps
from app.services.direct_13f_queue import Receipt
from common import require, encode
from packet import sha


def install(engine,rows):
    groups = {}
    for row in rows:
        groups.setdefault(row["cohort"],row["report"]["evidence"]["comparisons"])
    with engine.begin() as db:
        require(db.scalar(text("SELECT current_database()"))=="shadow13f","Wrong sandbox")
        db.exec_driver_sql("""CREATE TABLE lab_peer_proof(
            digest text PRIMARY KEY, members text NOT NULL,
            CHECK (digest=encode(sha256(convert_to(members,'UTF8')),'hex')))""")
        db.exec_driver_sql("""CREATE TABLE lab_peer_link(
            document_id bigint PRIMARY KEY REFERENCES direct_feed_publications(document_id),
            digest text NOT NULL REFERENCES lab_peer_proof(digest), original_hash text NOT NULL)""")
        for digest,members in groups.items():
            db.execute(text("INSERT INTO lab_peer_proof VALUES (:d,:m)"),
                       dict(d=digest,m=encode(members).decode()))
    return len(groups)


def reduce_report(row):
    report = row["report"]
    evidence = dict(report["evidence"])
    evidence.pop("comparisons")
    evidence["peer_set_sha256"] = row["cohort"]
    evidence["peer_set_version"] = 1
    return dumps(dict(report,evidence=evidence))


def link(db,row):
    db.execute(text("INSERT INTO lab_peer_link VALUES (:i,:d,:h)"),
               dict(i=row["doc"],d=row["cohort"],h=row["report_sha256"]))


def expand(saved,members):
    report = json.loads(saved)
    e = report["evidence"]
    require(e.pop("peer_set_version")==1 and e.pop("peer_set_sha256")==sha(members.encode()),
            "Invalid comparison proof")
    e["comparisons"] = json.loads(members)
    return dumps(report)


def audit(db,rows):
    expected = {r["doc"]:r["report_sha256"] for r in rows}
    members = dict(db.execute(text("SELECT digest,members FROM lab_peer_proof")).all())
    n = original = compact = 0
    for i,d,h,s in db.execute(text("""SELECT p.document_id,l.digest,l.original_hash,p.report_json
        FROM direct_feed_publications p JOIN lab_peer_link l ON l.document_id=p.document_id""")):
        if n==0:
            try:
                expand(s,members[d]+" ")
            except ValueError:
                pass
            else:
                raise RuntimeError("Proof corruption accepted")
        raw = expand(s,members[d]).encode()
        require(sha(raw)==h==expected.pop(i), "Receipt expansion drift")
        n+=1
        original+=len(raw)
        compact+=len(s.encode())
    require(not expected, "Orphan receipt")
    return dict(recovered=n,groups=len(members),original_bytes=original,compact_bytes=compact,
                shared_bytes=sum(len(s.encode()) for s in members.values()),tamper_rejected=True)
