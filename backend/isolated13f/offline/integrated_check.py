"""Only run in the no-network PostgreSQL lab on the existing worker image."""
from pathlib import Path
from datetime import datetime,timezone
import json
import hashlib
import os
import time
import resource
import sys
sys.path.insert(0,'/candidate')
import threading
from sqlalchemy import text,select
from sqlalchemy.orm import Session
from common import local,require,save,OUT

require(set(os.listdir("/sys/class/net"))=={"lo"},"Needs a disconnected worker")
os.environ["DATABASE_URL"]="postgresql+psycopg://postgres:"+os.environ["POSTGRES_PASSWORD"]+"@127.0.0.1:5432/shadow13f"
os.environ.update(FLY_MACHINE_ID="disconnected-test",WALNUT_NIGHT_BATCH="1",WALNUT_13F_CHANGE_GUARD="1",
                  DB_POOL_SIZE="1", DB_MAX_OVERFLOW="0",DB_POOL_TIMEOUT="3",
                  BACKGROUND_DB_PRESSURE_GUARD_ENABLED="true",BACKGROUND_DB_PRESSURE_GUARD_FAIL_CLOSED="true")
engine=local(shadow=True)
from qualify_canary import qualify,stage
import transfer_receipts as receipts
import transfer
from traffic import Traffic,counters,difference
from rehearse import totals
from app.services import direct_13f_queue as queue
from app.services.direct_13f_worker import _state_hash
from app.models import InstitutionalFiling
from app.services.feed_source_control import lock_feed,FeedWriterBusy


def rejects(fn,kind=ValueError):
    try:
        fn()
    except kind:
        return
    raise ValueError("Expected refusal")


def main():
    source=OUT/"production_input.json"
    if not source.exists():
        qualify(engine)
    identifiers=stage(engine)
    with Session(engine) as db:
        rejects(lambda:receipts.destination(db))
    receipts.DESTINATION="shadow13f"  # test process only, production module has no environment override
    raw=source.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==transfer.PACKET_SHA,"Unreviewed production packet")
    now=time.time()
    m=dict(start=now-1,end=now+560,run="w1-four-20-trial-0123456789abcdef",pending=[],prepared=[],
           groups=[json.loads(raw)["targets"]],transfer_sha256=transfer.PACKET_SHA)
    path=Path("/tmp/walnut-queue.json")
    path.write_text(json.dumps(m))
    os.environ.update(WALNUT_MANIFEST_SHA=hashlib.sha256(path.read_bytes()).hexdigest(),
        WALNUT_NIGHT_END=datetime.fromtimestamp(m["end"],timezone.utc).isoformat(),
        WALNUT_13F_TRANSFER_SHA=transfer.PACKET_SHA)
    transfer.PACKET.write_bytes(raw+b" ")
    rejects(lambda:transfer.payload(m))
    transfer.PACKET.write_bytes(raw)
    for bad in (dict(m,transfer_sha256="0"*64),dict(m,end=now+601),dict(m,groups=[m["groups"][0][1:]]),
                dict(m,pending=[[1]]),dict(m,run="w1-four-20-continuation-0123456789abcdef")):
        rejects(lambda:transfer.payload(bad))
    data=transfer.payload(m)
    plan=data["plan"]
    rows=data["rows"]
    import worker
    require(Path(worker.__file__).resolve().parent==Path("/candidate"),"Unexpected worker path")
    lease=Path("/tmp/w1-permit.json")
    def renew(n):
        t=time.time()
        tmp=lease.with_suffix(".part")
        tmp.write_text(json.dumps(dict(run=m["run"],machine="disconnected-test",at=t,until=t+16,seq=n,mode="open")))
        tmp.replace(lease)
    stop=threading.Event()
    def supervise():
        n=2
        while not stop.wait(3):
            renew(n)
            n+=1
    renew(1)
    thread=threading.Thread(target=supervise,daemon=True)
    thread.start()
    with Session(engine) as db:
        existing=db.scalar(text("select to_regclass('public.direct_13f_peer_set')"))
        db.rollback()
        if not existing:
            receipts.provision(db)
            db.rollback()
            require(not db.scalar(text("select to_regclass('public.direct_13f_peer_set') is not null or "
                                       "to_regclass('public.direct_13f_peer_receipt') is not null")),"DDL not atomic")
            db.rollback()
            receipts.provision(db)
            db.commit()
        # A conflicting queue must never be adopted.
        rejects(lambda:transfer.ownership(db,dict(data,queue="0"*64)))
        db.rollback()
        done=db.scalar(text("select count(*) from direct_feed_publications"))
    if not done:
        before=totals(engine)
        save("initial.json",before)
        begin=counters(engine)
        t=time.monotonic()
        prep=worker.prepare_once()
        require(prep["status"]=="ok" and prep["processed"]==0,"Unexpected preparation")
        with Traffic(engine) as traffic:
            result=worker.publish_once(5)
        usage=difference(begin,counters(engine))
        require(result["processed"]==5 and result["status"]=="ok" and
                len(result["commit_gaps"])==4 and min(result["commit_gaps"])>=1,"Pacing failed")
        save("writer-check.json",dict(result=result,usage=usage,reads=traffic.result(),blocked=traffic.blocked,
            elapsed=time.monotonic()-t,peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
        print("Worker trial",result,usage)
    before=json.loads((OUT/"initial.json").read_bytes())
    rejects(lambda:worker.publish_once(5))
    stop.set()
    thread.join(5)
    expected={r["doc"]:r for r in rows}
    with Session(engine) as db:
        def replay():
            missing,n=queue._resume(db,plan,identifiers,False,lambda _:True)
            require(n==5 and not missing,"Checkpoint drift")
            for row in rows:
                f=db.scalars(select(InstitutionalFiling).where(
                    InstitutionalFiling.accession_number==row["accession"])).one()
                transfer.verify_record(db,row,f)
            db.rollback()
        replay()
        mixed=receipts.logical_read(db,rows)
        db.rollback()
        if mixed["compact"]:
            require(mixed["compact"]==5,"Incomplete transfer")
            with Session(engine) as second:
                lock_feed(second,"sec_13f")
                rejects(lambda:receipts.restore_inline(db,plan,expected,lambda _:True),FeedWriterBusy)
            rejects(lambda:receipts.restore_inline(db,plan,expected,lambda phase:phase!="before_commit"))
            require(receipts.logical_read(db,rows)==mixed,"Partial rollback")
            db.rollback()
            replay()
            start=counters(engine)
            with Traffic(engine) as background:
                require(receipts.restore_inline(db,plan,expected,lambda _:True)==5,"Conversion missing")
            save("reversed.json",dict(usage=difference(start,counters(engine)),reads=background.result(),
                                     blocked=background.blocked))
        require(receipts.restore_inline(db,plan,expected,lambda _:True)==0,"Repeated rollback changed state")
        replay()
        require(receipts.logical_read(db,rows,inline_only=True)["inline"]==5,"Incomplete legacy read")
        db.rollback()
        q=[list(r) for r in db.execute(select(queue.slots).where(queue.slots.c.plan!=plan)
                                       .order_by(queue.slots.c.plan,queue.slots.c.ordinal))]
        require(q==json.loads(Path("/inventory.json").read_bytes())["queue"],"Prior owners changed")
    final=totals(engine)
    delta={k:v-before[k] for k,v in final.items()}
    require(delta["institutional_filings"]==delta["direct_feed_publications"]==5 and
            delta["institutional_positions"]==216 and all(v==0 for k,v in delta.items() if k not in
            ("institutional_filings","direct_feed_publications","institutional_positions","institutional_holders")),
            "Unexpected effects")
    save("complete.json",dict(delta=delta,queue=plan,packet=transfer.PACKET_SHA,prior_claims=len(q),
                identifiers=len(identifiers),replay_writes=0,corrupt_packet_rejected=True,migration_transaction=True,
                competing_writer_rejected=True,interrupted_restore_atomic=True,inline=5))
    print("Complete",delta)


if __name__=="__main__":
    main()
