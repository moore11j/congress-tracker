"""Repeat the approved offline projection with explicit saved identity evidence."""
from collections import Counter
from datetime import date
import gzip
import json
import time

from sqlalchemy import select, func
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from app.models import Event, EmailDelivery
from app.services import direct_13f_queue as queue
from app.services.direct_13f_change_guard import PageGuard
from app.services.direct_13f_publication import _legacy_identity_query
from app.services.institutional_reference import resolve_reference_candidate, reference_identity
from app.services.direct_feed_store import dumps
from common import local, save, require, OUT, encode, digest, BOUNDARY
from packet import sha, validate
from qualified_inputs import population, selected_rows, unchanged_economics, AS_OF, ROOT, PIN
from indexed import Snapshot
from export import packets


def prior_candidates(db, rows, selected, lookup):
    checks = []
    for row in rows.values():
        i = row["doc"]
        if i not in selected:
            continue
        keys = set(selected[i])
        symbols = {k.split(":")[0]:set() for k in keys}
        for c,s in db.execute(_legacy_identity_query(list(symbols), date.fromisoformat(row["date"]))):
            symbols[c].add(s)
        for k in sorted(keys):
            c,period = k.split(":")
            ident = reference_identity(lookup[k],cusip=c,report_period=period,observed_by=AS_OF)
            checks.append(dict(doc=i,key=k, legacy=sorted(symbols[c]), proposed=ident["symbol"],
                               observation=ident["observed_at"], filed=row["date"],
                               resolved=resolve_reference_candidate(ident,symbols[c])))
    save("keys.json", checks)
    print("Checked legacy conflicts", len(checks), sum(not c["resolved"] for c in checks))
    return checks


def publish(engine, rows, selected, lookup, *, peers=16675, extra=(), on_snapshot=None):
    ids = list(rows)
    with Session(engine) as db:
        plan = queue.enqueue(db, ids=ids, identifier_documents=[], use_staged_references=False,
                             check=lambda phase: True)
    save("review.json",dict(ids=ids,plan=plan))
    with Session(engine) as db:
        snapshot = Snapshot(db,ids+list(extra),peers)
        if on_snapshot:
            on_snapshot(db,snapshot)
    with Session(engine) as db:
        checks = prior_candidates(db, rows, selected, lookup)
    for attempt in range(11):
        try:
            with Session(engine) as db:
                pending, done = queue._resume(db, plan, [], False, lambda stage: True)
                db.rollback()
                guard = PageGuard(db,snapshot.token)
                for item in pending:
                    i = item.document_id
                    p = snapshot.periods[item.target[1]]
                    require(item.target[1:] == (rows[i]["source"],rows[i]["metadata"]), "Source drift")
                    refs = [lookup[k] for k in sorted(set(selected.get(i,[])))]
                    queue.publish_13f_document(db,i,identifier_documents=[],comparison_documents=snapshot.groups[p],
                        prepared_evidence=snapshot.evidence[p],reference_documents=refs,
                        verify_prepared=guard,queue_item=item)
                    done += 1
                    if done % 200 == 0:
                        print("Reprojected",done)
                break
        except OperationalError as exc:
            if getattr(exc.orig,"sqlstate",None)!="55P03" or attempt==10:
                raise
            time.sleep(1)
    return dict(ids=ids,plan=plan), checks


def deliver(db, review, rows, selected, checks, *, initial_events=0):
    counts = Counter()
    audited = []
    pages = []
    cohorts = {}
    payload = bytearray()
    entries = 0
    def flush():
        nonlocal entries
        if entries:
            name = f"qualified-{len(pages):04d}.gz"
            with gzip.open(OUT/name,"wb",compresslevel=1) as f:
                f.write(payload)
            pages.append(dict(hash=sha(payload),rows=entries,size=len(payload)))
            entries = 0
            payload.clear()
    accepted = []
    resolutions = {(c["doc"], c["key"]):c["resolved"] for c in checks}
    for row in packets(db,review):
        i = row["doc"]
        original = rows[i]
        candidate = i in selected
        same = unchanged_economics(original,row)
        ready = row["status"]=="published" and same
        if candidate:
            proof = json.loads(row["filing"]["raw_metadata_json"])["_walnut_direct_13f"] if row["filing"] else {}
            references = {r["cusip"]+":"+r["report_period"]:r for r in proof.get("reference_evidence",[])}
            bound = all(key in references and resolutions[i,key] == references[key]["symbol"]
                        for key in selected[i])
            ready = ready and bound
            audited.append(dict(doc=i, status=row["status"], keys=selected[i], exact_economics=same,
                                bound=bound, created=row["created"], qualified=ready))
        else:
            ready = ready and row["state"]==original["state"]
        label = "candidate" if candidate else "prior"
        counts[label+"_"+row["status"]] += 1
        if not ready:
            counts[label+"_excluded"] += 1
            continue
        if not row["created"]:
            counts[label+"_existing_update"] += 1
            continue
        accepted.append(i)
        counts[label+"_new"] += 1
        counts["positions"] += len(row["positions"])
        report = json.loads(db.scalar(select(queue.Receipt.report_json).where(queue.Receipt.document_id==i)))
        comparisons = report["evidence"].pop("comparisons")
        group = sha(encode(comparisons))
        cohorts.setdefault(group, comparisons)
        row.update(report=report, cohort=group)
        line = encode(row)+b"\n"
        require(len(line)<=4_000_000,"Oversized filing")
        if entries==25 or len(payload)+len(line)>4_000_000:
            flush()
        payload.extend(line)
        entries+=1
    flush()
    for model,expected in ((Event,initial_events), (EmailDelivery,0)):
        require(db.scalar(select(func.count()).select_from(model))==expected,"Customer side effects")
    require(len(audited)==len(selected),"Incomplete identity checks")
    save("candidates.json",audited)
    save("cohorts.json",cohorts)
    inventory = db.execute(select(queue.Doc.id, queue.Doc.content_hash, queue.Doc.metadata_json)
                           .where(queue.Doc.feed=="sec_13f",queue.Doc.status=="parsed").order_by(queue.Doc.id))
    root = sha(encode([[i,h,queue._hash(json.loads(m))] for i,h,m in inventory]))
    result = dict(counts=counts,source=ROOT, refs=PIN,generation=1,boundary=BOUNDARY,
                  inventory=root,review=review["plan"], pages=pages,
                  files={k:digest(OUT/(k+".json")) for k in ("keys","candidates","cohorts","review")})
    if initial_events:
        result["accepted"] = accepted
    save("qualified.json",result)
    print("Qualified",counts,digest(OUT/"qualified.json"))


def main():
    engine = local()
    receipt, plan, selected, lookup = population()
    require(json.loads((OUT/"plan.json").read_bytes())["plan"]==plan["plan"], "Original queue drift")
    rows = {r["doc"]:r for r in selected_rows(receipt,plan,selected)}
    if not (OUT/"review.json").exists():
        review, checks = publish(engine,rows,selected,lookup)
    else:
        review = json.loads((OUT/"review.json").read_bytes())
        checks = json.loads((OUT/"keys.json").read_bytes())
    with Session(engine) as db:
        deliver(db,review,rows,selected,checks)


if __name__=="__main__":
    main()
