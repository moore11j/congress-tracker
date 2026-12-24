"""Reconstruct one verified source snapshot in disposable PostgreSQL only."""
import base64
import gzip
import json
from pathlib import Path
import sys
from collections import Counter
from sqlalchemy import insert, select, text
from sqlalchemy.orm import Session
from app.services import direct_13f_queue as queue, direct_13f_preparation as prep
from app.services.direct_feed_store import DirectFeedRevision as Revision
from app.services.direct_13f_evidence import verified_peer_records
from common import require, save, local, encode
from qualified_inputs import pinned
from packet import sha

INVENTORY="24dc95cb90846cd0dfba9f727fa611222c94394f5b0dc34c31e7aa5f00c27f3e"
DELTA="c6d3e626a894b5cc40493fb8d7a0933be9b898ec63900f1a6c7b0a57421e0f25"


def snapshot():
    inv=pinned(Path("/inventory.json"),INVENTORY)
    require(inv["readonly"] and inv["source"]==["sec_edgar","2026-10-07",1] and
            len(inv["peers"])==16850 and len(inv["queue"])==105,"Wrong census")
    return inv


def claims(inv):
    targets={i:(h,m,r) for i,h,m,r,s in inv["peers"]}
    plans={}
    owners={}
    for plan,n,i,h,m,receipt,proof in inv["queue"]:
        require(i not in owners and targets[i]==(h,m,receipt) and bool(receipt)==bool(proof),"Invalid claim")
        prefix=plans.setdefault(plan,[])
        require(n==len(prefix) and (not receipt or not prefix or prefix[-1] is not None),"Broken prefix")
        prefix.append(receipt)
        owners[i]=(plan,n,receipt)
    require(sum(not owner[2] for owner in owners.values())==40,"New claim scope")
    return owners


def seed(db,inv):
    targets={i:(h,m) for i,h,m,_,_ in inv["peers"]}
    rows=pinned(Path("/delta.json"),DELTA)["rows"]
    present={i:(h,queue._hash(json.loads(m))) for i,h,m in db.execute(select(
        queue.Doc.id,queue.Doc.content_hash,queue.Doc.metadata_json).where(queue.Doc.feed=="sec_13f"))}
    require(len(present)==16675 and all(targets.get(i)==v for i,v in present.items()),"Archived identity drift")
    require(set(targets)-set(present)=={r[0] for r in rows} and len(rows)==175,"Unexpected delta")
    counts=Counter()
    for i,md,h,packed in rows:
        raw=gzip.decompress(base64.b64decode(packed,validate=True))
        require(sha(raw)==h and targets[i]==(h,queue._hash(md)),"Revision drift")
        rec=next(verified_peer_records([dict(feed="sec_13f",content_hash=h,metadata=md,raw=raw)]))
        period=json.loads(rec.compact[0])["report_period"] if rec.compact else "unparsed"
        counts[period]+=1
        db.execute(insert(queue.Doc),[dict(id=i,feed="sec_13f",source_key=md["key"],source_url=md["url"],
                    metadata_json=json.dumps(md),content_hash=h,status="parsed")])
        db.execute(insert(Revision),[dict(id=i,document_id=i,content_hash=h,source_text="",source_bytes=raw,
                                          parsed_json="{}")])
    owners=claims(inv)
    cols=("plan","ordinal","document_id","source","metadata_hash","receipt_id","proof")
    db.execute(queue.slots.insert(),[dict(zip(cols,row,strict=True)) for row in inv["queue"]])
    db.commit()
    return dict(common=len(present),added=len(rows),removed=0,changed=0,periods=counts,owners=len(owners),
                inventory=sha(encode([[i,h,m] for i,h,m,_,_ in inv["peers"]])),snapshot=INVENTORY)


def main(mode):
    inv=snapshot()
    engine=local(shadow=True)
    with Session(engine) as db:
        result=seed(db,inv)
        save("peers.json",result)
        print("Verified inventory",result)
        if mode in ("refresh","restore"):
            count=0
            while True:
                step=prep.advance_preparation(db)
                require(step["status"]!="busy","Unexpected peer writer")
                db.commit()
                count+=step["processed"]
                if count%2000<step["processed"]:
                    print("Reparsed",count)
                if step["status"]=="sweep_complete":
                    break
            require(count==len(inv["peers"]),"Partial preparation")
            print("Complete",count)


if __name__=="__main__":
    main(sys.argv[1])
