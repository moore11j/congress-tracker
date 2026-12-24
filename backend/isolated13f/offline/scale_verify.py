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
from qualify_canary import stage
import transfer_receipts as receipts
import transfer
from traffic import Traffic,counters,difference
from rehearse import totals
from app.services import direct_13f_queue as queue
from app.models import InstitutionalFiling
from app.services.feed_source_control import lock_feed,FeedWriterBusy


def rejects(fn,kind=ValueError):
    try:
        fn()
    except kind:
        return
    raise ValueError("Expected refusal")


def main():
    import transfer_wire as wire
    source=OUT/"scale.xz"
    identifiers=stage(engine)
    with Session(engine) as db:
        rejects(lambda:receipts.destination(db))
        require(db.scalar(text("select current_database()"))=="shadow13f","Offline only")
    receipts.DESTINATION="shadow13f"
    raw=source.read_bytes()
    data=wire.unpack(raw)
    now=time.time()
    m=dict(start=now-1,end=now+560,run="w1-four-20-continuation-0123456789abcdef",pending=[],prepared=[],
           groups=[data["targets"]],transfer_sha256=wire.WIRE)
    path=Path("/tmp/walnut-queue.json")
    path.write_text(json.dumps(m))
    os.environ.update(WALNUT_MANIFEST_SHA=hashlib.sha256(path.read_bytes()).hexdigest(),
        WALNUT_NIGHT_END=datetime.fromtimestamp(m["end"],timezone.utc).isoformat(),
        WALNUT_13F_TRANSFER_SHA=wire.WIRE)
    target=transfer.PACKET.with_suffix(".xz")
    for bad in (raw+b" ", raw[:-1], raw+raw, bytes(wire.MAX_WIRE+1)):
        target.write_bytes(bad)
        rejects(lambda:transfer.payload(m))
    target.write_bytes(raw)
    for bad in (dict(m,transfer_sha256="0"*64),dict(m,end=now+601),dict(m,groups=[m["groups"][0][1:]]),
                dict(m,pending=[[1]]),dict(m,run="w1-four-20-trial-0123456789abcdef")):
        rejects(lambda:transfer.payload(bad))
    data=transfer.payload(m)
    plan=data["plan"]
    rows=data["rows"]
    prior=json.loads(Path("/scope/previous.json").read_bytes())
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
        require(receipts.logical_read(db,prior["rows"])["compact"]==5,"Canary drift")
        rejects(lambda:transfer.ownership(db,dict(data,queue="0"*64)))
        db.rollback()
        done=db.scalar(text("select count(*) from direct_feed_publications"))
        require(done in (5,105),"Unexpected intermediate population")
        if done==5:
            db.rollback()
            db.execute(text("delete from direct_13f_peer_receipt"))
            db.execute(text("delete from direct_13f_peer_set"))
            rejects(lambda:transfer.preflight(db, data, lambda _:True))
            db.rollback()
            rejects(lambda:transfer.preflight(db, data, lambda _:False))
            db.rollback()
            require(receipts.logical_read(db,prior["rows"])["compact"]==5,"Negative test affected prior claims")
    if done==5:
        before=totals(engine)
        save("initial.json",before)
        begin=counters(engine)
        t=time.monotonic()
        prep=worker.prepare_once()
        require(prep["status"]=="ok" and prep["processed"]==0,"Unexpected preparation")
        with Traffic(engine) as traffic:
            result=worker.publish_once(100)
        usage=difference(begin,counters(engine))
        require(result["processed"]==100 and result["status"]=="ok" and
                len(result["commit_gaps"])==99 and min(result["commit_gaps"])>=1,"Pacing failed")
        save("writer-check.json",dict(result=result,usage=usage,reads=traffic.result(),blocked=traffic.blocked,
            elapsed=time.monotonic()-t,peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
        print("Worker trial",result,usage)
    before=json.loads((OUT/"initial.json").read_bytes())
    rejects(lambda:worker.publish_once(100))
    stop.set()
    thread.join(5)
    expected={r["doc"]:r for r in rows}
    with Session(engine) as db:
        def replay():
            missing,n=queue._resume(db,plan,identifiers,False,lambda _:True)
            require(n==100 and not missing,"Checkpoint drift")
            for row in rows:
                f=db.scalars(select(InstitutionalFiling).where(
                    InstitutionalFiling.accession_number==row["accession"])).one()
                transfer.verify_record(db,row,f)
            db.rollback()
        replay()
        mixed=receipts.logical_read(db,rows)
        db.rollback()
        initial_count=mixed["compact"]
        if initial_count:
            require(initial_count==100, "Unexpected compact population")
            pages=[{r["doc"]:r for r in rows[start:start+5]} for start in range(0,100,5)]
            first=pages[0]
            with Session(engine) as second:
                lock_feed(second,"sec_13f")
                rejects(lambda:receipts.restore_inline(db,plan,first,lambda _:True),FeedWriterBusy)
            rejects(lambda:receipts.restore_inline(db,plan,first,lambda phase:phase!="before_commit"))
            require(receipts.logical_read(db,rows)==mixed,"Partial rollback")
            db.rollback()
            replay()
            start=counters(engine)
            with Traffic(engine) as background:
                for page in pages:
                    require(receipts.restore_inline(db,plan,page,background.check)==5,"Conversion missing")
                require(receipts.logical_read(db,prior["rows"])["compact"]==5,"Original receipt damage")
                db.rollback()
            save("reversed.json",dict(usage=difference(start,counters(engine)),reads=background.result(),
                                     blocked=background.blocked))
        require(receipts.restore_inline(db,plan,dict(list(expected.items())[-5:]),lambda _:True)==0,"Repeated rollback changed state")
        replay()
        require(receipts.logical_read(db,rows,inline_only=True)["inline"]==100,"Incomplete legacy read")
        db.rollback()
        q=[list(r) for r in db.execute(select(queue.slots).where(queue.slots.c.plan!=plan)
                                       .order_by(queue.slots.c.plan,queue.slots.c.ordinal))]
        require(q==json.loads(Path("/scope/claims.json").read_bytes()),"Prior owners changed")
    final=totals(engine)
    delta={k:v-before[k] for k,v in final.items()}
    require(delta["institutional_filings"]==delta["direct_feed_publications"]==100 and
            delta["institutional_positions"]==wire.POSITIONS and all(v==0 for k,v in delta.items() if k not in
            ("institutional_filings","direct_feed_publications","institutional_positions","institutional_holders")),
            "Unexpected effects")
    save("complete.json",dict(delta=delta,queue=plan,packet=wire.WIRE,prior_claims=len(q),
                identifiers=len(identifiers),replay_writes=0,corrupt_packet_rejected=True,previous_canary=True,
                competing_writer_rejected=True,interrupted_restore_atomic=True,inline=100))
    print("Complete",delta)


if __name__=="__main__":
    main()
