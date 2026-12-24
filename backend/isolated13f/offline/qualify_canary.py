"""Reproject five targets against the worker's reviewed identifier corpus, offline."""
import json
from pathlib import Path
from sqlalchemy import select,insert
from sqlalchemy.orm import Session
from app.services.direct_13f_identifiers import reviewed_entries,load_staged_identifiers
from app.services.direct_13f_evidence import Prepared13FEvidence
from app.services.direct_13f_change_guard import PageGuard
from app.services import direct_13f_queue as queue
from app.services.direct_feed_store import DirectFeedRevision as Revision
from common import local,require,save,encode
from packet import sha
from indexed import Snapshot
from export import packets
from qualified_inputs import unchanged_economics


def stage(engine):
    with Session(engine) as db:
        path="/app/config/sec_13f_identifiers.json"
        for n,m in enumerate(reviewed_entries(path)):
            i=9000000+n
            raw=(Path("/packet/identifiers")/m["source_file"]).read_bytes()
            require(sha(raw)==m["content_hash"],"Identifier bytes changed")
            if db.get(queue.Doc,i):
                continue
            db.execute(insert(queue.Doc),[dict(id=i,feed="sec_nport",status="parsed",
                source_key=m["source_file"].split(".")[0],source_url=m["url"],metadata_json="{}",
                content_hash=m["content_hash"])])
            db.execute(insert(Revision),[dict(id=i,document_id=i,content_hash=m["content_hash"],
                                          source_text="",source_bytes=raw,parsed_json="{}")])
        db.commit()
        return load_staged_identifiers(db,path)


def qualify(engine, *, scale=False):
    raw=Path("/scope/selected.json" if scale else "/packet/transfer.json").read_bytes()
    require(sha(raw)==("ac355d7b1958c8fb83bb536669ca8233bd5673cb767d04dc5f8c733cc3569bba" if scale else
                       "0387825a8411911a58f5a5fae99eb4fb3b55da4f9253ebb090ca2985ff6433a3"),"Input changed")
    data=json.loads(raw)
    ids=[r["doc"] for r in data["rows"]]
    identifiers=stage(engine)
    with Session(engine) as db:
        snap=Snapshot(db,ids,16850)
    group=snap.groups["2026-06-30"]
    evidence=Prepared13FEvidence.build_for_cohort(identifiers,group)
    with engine.connect() as conn:
        tx=conn.begin()
        with Session(bind=conn,join_transaction_mode="create_savepoint") as db:
            plan=queue.enqueue(db,ids=ids,identifier_documents=identifiers,use_staged_references=False,check=lambda _:True)
            work,done=queue._resume(db,plan,identifiers,False,lambda _:True)
            db.rollback()
            guard=PageGuard(db,snap.token)
            for item,old in zip(work,data["rows"],strict=True):
                refs=json.loads(old["filing"]["raw_metadata_json"])["_walnut_direct_13f"].get("reference_evidence",[])
                resp=queue.publish_13f_document(db,item.document_id,identifier_documents=identifiers,
                    reference_documents=[data["references"][r["cusip"]+":"+r["report_period"]] for r in refs],
                    comparison_documents=group,prepared_evidence=evidence,verify_prepared=guard,queue_item=item)
                require(resp["status"]=="published","Identifier replay held")
            fresh=list(packets(db,dict(plan=plan,ids=ids),identifiers))
            for before,after in zip(data["rows"],fresh,strict=True):
                require(before["positions"]==after["positions"] and before["source"]==after["source"]
                        and before["metadata"]==after["metadata"],"Position or source change")
                f,g=dict(before["filing"]),dict(after["filing"])
                a,b=[json.loads(v.pop("raw_metadata_json")) for v in (f,g)]
                changed=b["_walnut_direct_13f"].get("identifier_evidence",[])
                if not scale:
                    print("Staged evidence",after["doc"],len(changed))
                for meta in (a,b):
                    meta["_walnut_direct_13f"].pop("identifier_evidence",None)
                require(f==g and a==b,"Unexpected filing difference")
                report=json.loads(db.scalar(select(queue.Receipt.report_json).where(queue.Receipt.document_id==after["doc"])))
                require(report["evidence"].pop("comparisons")==data["groups"][before["cohort"]],"Peer drift")
                after.update(cohort=before["cohort"],report=report)
        tx.rollback()
    data["rows"]=fresh
    data["plan"]=plan
    save("scale_full.json" if scale else "production_input.json",data)
    print("Requalified",len(identifiers),plan,sha(encode(data)))


if __name__=="__main__":
    qualify(local(shadow=True))
