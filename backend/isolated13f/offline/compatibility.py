"""Test only. Exercise mixed receipts and an in-place return to the inline format."""
import importlib.util
import json
from pathlib import Path
import sys
import time
from sqlalchemy import select,text
from sqlalchemy.orm import Session
from app.services import direct_13f_worker as worker
from app.services.direct_13f_change_guard import PageGuard
from app.services.direct_13f_revision_guard import verify
from app.services.feed_source_control import FeedWriterBusy,lock_feed
from common import save,local,require,OUT
from peers import snapshot,claims
from refresh import retained
from qualified_inputs import pinned
from bundle import load
from indexed import Snapshot
from rehearse import resume,totals,trials
from apply_local import queue,verify_snapshot,verify_record,write,Filing
from traffic import Traffic,summary,counters,difference
from receipt_bridge import logical_read,rollback_batch,retire,decode
import compact


def api_module(name):
    spec=importlib.util.spec_from_file_location("archived_"+name,Path("/old_api")/(name+".py"))
    module=importlib.util.module_from_spec(spec)
    sys.modules[spec.name]=module
    spec.loader.exec_module(module)
    return module


def legacy_replays(engine,rows,snap):
    pub=api_module("direct_13f_publication")
    pub.activity=api_module("institutional_activity")
    api=api_module("direct_13f_worker")
    api._project_new_13f=pub._project_new_13f
    for name in ("_receipt","_positions_digest","_filing_digest"):
        setattr(api,name,getattr(pub,name))
    samples={0,99,100,101,len(rows)-1}
    for field in ("cohort","reference"):
        for left,right in ((0,100),(100,len(rows))):
            seen=set()
            for j in range(left,right):
                r=rows[j]
                key=r["cohort"] if field=="cohort" else "reference_evidence" in r["filing"]["raw_metadata_json"]
                if key not in seen:
                    samples.add(j)
                    seen.add(key)
    for index in sorted(samples):
        row=rows[index]
        p=snap.periods[row["source"]]
        with Session(engine) as db:
            for reader in (api,worker):
                result=reader.publish_13f_document(db,row["doc"],identifier_documents=[],
                    comparison_documents=snap.groups[p],prepared_evidence=snap.evidence[p],
                    verify_prepared=lambda:verify(db,snap.token))
                require(result["status"]=="existing" and not result.get("inserted_positions")
                        and not result.get("feed_events"),"Replay changed publication")
    return dict(per_version=len(samples),api="339ec304",worker="c789f37e")


def prepared():
    inv=snapshot()
    owners=claims(inv)
    old_root=Path("/lab/qualified.sha256").read_text().strip()
    _,old,_=load(old_root)
    expected=[r["doc"] for r in old if r["doc"] not in owners]
    require(len(expected)==2140,"Wrong queue partition")
    canonical=pinned(Path("/canonical.json"),"557626c05b90dfae545d24f36afb1b9710a25fa38a0628b2172737ac6e18e108")
    require(canonical["active"]==[r[:5] for r in inv["queue"] if not r[5]],"Ownership changed")
    keys={(c.lstrip("0"),y,q) for c,y,q,a in canonical["filings"]}
    accessions={a for c,y,q,a in canonical["filings"]}
    root=Path("/lab/refreshed.sha256").read_text().strip()
    proof,rows,_=load(root,base=Path("/refresh"),targets=expected)
    prior={r["doc"]:r["state"] for r in old}
    for row in rows:
        f=row["filing"]
        require(row["doc"] not in owners and prior[row["doc"]]==row["state"],"Source drift or overlap")
        require(row["accession"] not in accessions and
                (f["cik"].lstrip("0"),f["report_year"],f["report_quarter"]) not in keys,"Prior canonical record")
    return inv,proof,rows,root


def overlap_test(engine,plan,rows,token):
    with Session(engine) as db:
        pending,done=resume(db,plan)
        require(not done,"Overlap trial needs an empty plan")
        item=pending[0]
        i,h,m=item.target
        conflict="f"*64
        with engine.begin() as conn:
            conn.execute(queue.slots.insert().values(plan=conflict,ordinal=0,document_id=i,source=h,metadata_hash=m))
        try:
            write(db,item,PageGuard(db,token),rows[0])
        except ValueError as exc:
            require(str(exc)=="Another plan owns this filing","Wrong conflict rejection")
        else:
            raise ValueError("Concurrent ownership accepted")
        with engine.begin() as conn:
            removed=conn.execute(queue.slots.delete().where(queue.slots.c.plan==conflict,
                                 queue.slots.c.document_id==i,queue.slots.c.receipt_id.is_(None)))
            require(removed.rowcount==1,"Lost conflict fixture")
        require(resume(db,plan)[1]==0,"Overlap trial changed receipts")
        save("ownership.json",dict(conflict_rejected=True,unchanged=True))


def transfer(engine,rows,plan,token):
    from hook_check import listener
    times=[]
    clock=[]
    yields=[]
    actual=[]
    # The hook's permit clock and sleep are test doubles. Time the transfer under
    # the existing local ten-per-second cap and verify all requested yields.
    with Traffic(engine) as quiet:
        time.sleep(12)
    before=counters(engine)
    with Traffic(engine) as traffic:
        for begin,end in ((0,100),(100,len(rows))):
            with Session(engine) as db:
                pending,done=resume(db,plan,traffic.check)
                require(done==begin,"Unexpected checkpoint")
                guard=PageGuard(db,token)
                requested=[r["doc"] for r in rows[begin:end]]
                committed=listener(requested,lambda:clock.append(1))(db,queue.Receipt,sleep=yields.append)
                for n in range(begin,end):
                    start=time.perf_counter()
                    write(db,pending[n-begin],guard,rows[n],compact=n>=100)
                    elapsed=time.perf_counter()-start
                    times.append(elapsed*1000)
                    if (n+1)%250==0:
                        print("Mixed commits",n+1)
                    time.sleep(max(0,.1-elapsed))
                require(committed==requested,"Wrong first-visit commit order")
                actual.extend(committed)
    require(len(actual)==len(rows) and yields==[1]*(len(rows)-2) and len(clock)>=len(rows),
            "Guard count drift")
    save("writer.json",dict(listener_commits=len(actual),requested_yields=len(yields),clock_calls=len(clock),
                             baseline=quiet.result(),usage=difference(before,counters(engine)),traffic=traffic.result(),
                             blocked=traffic.blocked,transactions=summary(times)))
    print("Completed local writes",len(times))


def tamper(db,rows):
    row=rows[-1]
    saved=db.scalar(select(queue.Receipt.report_json).where(queue.Receipt.document_id==row["doc"]))
    groups=dict(db.execute(text("select digest,members from lab_peer_proof")).all())
    link=(row["cohort"],row["report_sha256"])
    for invalid,pool in ((None,groups),(("unknown",link[1]),groups),(link,{}),
                         (link,{link[0]:groups[link[0]]+" "})):
        try:
            decode(saved,invalid,pool,row["report_sha256"])
        except ValueError:
            continue
        raise ValueError("Modified receipt accepted")
    db.rollback()


def restore(engine,plan,rows):
    expected={r["doc"]:r for r in rows}
    start=counters(engine)
    with Session(engine) as db:
        tamper(db,rows)
        with Session(engine) as other:
            lock_feed(other,"sec_13f")
            try:
                rollback_batch(db,plan,expected)
            except FeedWriterBusy:
                pass
            else:
                raise ValueError("Second writer accepted")
        try:
            rollback_batch(db,plan,expected,inject=True)
        except InterruptedError:
            pass
        else:
            raise ValueError("Conversion should have rolled back")
        require(not resume(db,plan)[0],"Rollback affected queue")
        require(logical_read(db,[rows[0],rows[-1]])==dict(inline=1,compact=1,total=2),
                "Reader crossed the requested scope")
        current=logical_read(db,rows)
        prefix=current["inline"]-100
        require(0<=prefix<len(rows)-100 and prefix%8==0,"Partial batch escaped")
        links=set(db.scalars(text("select document_id from lab_peer_link")))
        require(links=={r["doc"] for r in rows[current["inline"]:]},"Noncontiguous conversion")
        mixed=dict(inline=100,compact=len(rows)-100,total=len(rows))
        if prefix:
            print("Verified previously restored prefix",prefix,"remaining",len(links))
        save("checkpoint.json",dict(prefix=prefix,remaining=len(links),verified=current))
        db.rollback()
        # Simulate losing the acknowledgement for an already committed batch.
        committed=rollback_batch(db,plan,expected)
        require(committed==8,"Missing first conversion")
        committed+=prefix
    print("Interrupted batch atomic, reopened after committed batch")
    with Traffic(engine) as traffic, Session(engine) as db:
        require(not resume(db,plan)[0],"Receipt checkpoint unreadable")
        while True:
            traffic.check("convert")
            time.sleep(.075)
            n=rollback_batch(db,plan,expected)
            if n==0:
                break
            committed+=n
            if committed%400==0:
                print("Restored",committed)
        require(committed==len(rows)-100 and not rollback_batch(db,plan,expected),"Rollback replay wrote data")
        converted_usage=difference(start,counters(engine))
        save("conversion.json",dict(usage=converted_usage,prior=prefix,converted=committed))
        require(not resume(db,plan)[0],"Converted queue failed")
        final=logical_read(db,rows,inline_only=True)
        db.rollback()
        require(logical_read(db,rows)==final,"Legacy reader requires a schema change")
        db.rollback()
    # Cleanup is a separate maintenance step. An open reader must defer it.
    with Session(engine) as db:
        with Session(engine) as reader:
            reader.execute(text("select 1 from direct_feed_publications limit 1"))
            require(not retire(db),"Removed tables with an active reader")
            require(reader.scalar(text("select count(*) from lab_peer_link"))==0,"Lost peer schema")
        removed=retire(db)
        if removed:
            require(not db.scalar(text("select to_regclass('lab_peer_link') is not null or to_regclass('lab_peer_proof') is not null")),
                "Temporary schema remains")
        db.rollback()
        require(not resume(db,plan)[0],"Legacy replay after removal failed")
        require(logical_read(db,rows,inline_only=True)==final,"Reader changed after maintenance")
    return dict(mixed=mixed,final=final,converted=committed,interrupted_atomic=True,reopened_at=prefix+8,
                resumed_conversions=prefix,measured_conversions=committed-prefix,
                competing_writer_rejected=True,invalid_links_rejected=4,second_conversion=0,
                scoped_read_verified=True,cleanup_deferred_for_reader=True,schema_removed=removed,traffic=traffic.result(),blocked=traffic.blocked,
                conversion=converted_usage,usage=difference(start,counters(engine)))


def main():
    inv,proof,rows,root=prepared()
    engine=local(shadow=True)
    ids=[r["doc"] for r in rows]
    print("Validated refreshed packet",len(rows),root)
    with Session(engine) as db:
        retained(db,inv)
        token=verify_snapshot(db,proof["inventory"],len(inv["peers"]))
        existing=db.scalars(select(queue.slots.c.plan).distinct()).all()
        db.rollback()
        other=set(existing)-{r[0] for r in inv["queue"]}
        require(len(other)<=1,"Unexpected plans")
        plan=next(iter(other)) if other else queue.enqueue(db,ids=ids,identifier_documents=[],
                 use_staged_references=False,check=lambda phase:True)
        snap=Snapshot(db,ids,len(inv["peers"]))
    for row in rows:
        period=snap.periods[row["source"]]
        require(row["report"]["evidence"]["comparisons"]==[d["content_hash"] for d in snap.groups[period]],
                "Peer membership or order changed")
    replay=OUT/"writer.json"
    if not replay.exists():
        initial=trials(engine,plan,rows,token)
        overlap_test(engine,plan,rows,token)
        compact.install(engine,rows)
        transfer(engine,rows,plan,token)
    else:
        initial=json.loads((OUT/"faults.json").read_bytes())["initial"]
        with Session(engine) as recovered:
            links=recovered.scalar(text("SELECT count(*) FROM lab_peer_link"))
            require(not resume(recovered,plan)[0],"Lost restored queue")
        if links==0:
            from receipt_bridge import repeat_fixture
            print("Verifying restored receipts before repeating the mixed fixture")
            repeat_fixture(engine,plan,rows)
            save("recovery.json",dict(verified_inline=len(rows),restaged_links=len(rows)-100))
    with Session(engine) as db:
        retained(db,inv)
        require(not resume(db,plan)[0],"Mixed queue incomplete")
    dual=legacy_replays(engine,rows,snap)
    print("Both deployed readers replayed",dual)
    rollback=restore(engine,plan,rows)
    save("rollback.json",rollback)
    inline=legacy_replays(engine,rows,snap)
    with Session(engine) as db:
        retained(db,inv)
        require(not resume(db,plan)[0],"Unexpected work after replay")
        for i,row in enumerate(rows):
            f=db.scalars(select(Filing).where(Filing.accession_number==row["accession"])).one()
            verify_record(db,row,f)
            if i%100==0:
                db.rollback()
    final=totals(engine)
    changes={k:v-initial[k] for k,v in final.items()}
    require(changes["institutional_filings"]==changes["direct_feed_publications"]==len(rows)
            and changes["institutional_positions"]==proof["counts"]["positions"]
            and all(changes[k]==0 for k in ("events","monitoring_alerts","email_deliveries",
                    "institutional_activity_events","institutional_position_changes")),"Unexpected effects")
    save("complete.json",dict(root=root,plan=plan,delta=changes,mixed_replay=dual,inline_replay=inline,
                              retained_queue=len(inv["queue"]),pending=0,production_changes=0))
    print("Verified rollback and all positions",changes)


if __name__=="__main__":
    main()
