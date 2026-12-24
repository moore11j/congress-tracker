"""Test only. No connection address, external secrets, production flags or live job tools."""
from dataclasses import replace
from datetime import date
import json
from pathlib import Path
import time
import sys
import compact

COMPACT = sys.argv[1:] == ["compact"]

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session
from app.models import (InstitutionalHolder as Holder, EmailDelivery, MonitoringAlert, Event,
                        InstitutionalActivityEvent, InstitutionalPositionChange)
from app.services.direct_13f_change_guard import PageGuard
from app.services.feed_source_control import lock_feed, FeedWriterBusy
from apply_local import verify_snapshot, verify_record, write, Filing, Position, queue
from bundle import load
from traffic import Traffic, summary, counters, difference
from common import require, local, save, OUT


def totals(engine):
    with Session(engine) as db:
        return {m.__tablename__:db.scalar(select(func.count()).select_from(m))
                for m in (Filing, Position, Holder, queue.Receipt, Event, EmailDelivery, MonitoringAlert,
                          InstitutionalPositionChange, InstitutionalActivityEvent)}


def resume(db,plan,traffic=lambda stage: True):
    pending,done = queue._resume(db,plan,[],False,traffic)
    db.rollback()
    return pending,done


def trials(engine,plan,rows,token):
    initial = totals(engine)
    with Session(engine) as db:
        pending, done = resume(db,plan)
        require(not done and len(pending)==len(rows),"Unexpected existing destination")
        item = pending[0]
        first = rows[0]
        guard = PageGuard(db,token)
        for step in ("after_copy","before_commit"):
            try:
                write(db,replace(item,permit=lambda phase: phase!=step),guard,first,COMPACT)
            except RuntimeError as exc:
                require("permit" in str(exc), "Unexpected fault")
            else:
                raise ValueError("Missed rollback point")
            require(totals(engine)==initial, "Partial commit after "+step)
        with Session(engine) as competitor:
            lock_feed(competitor,"sec_13f")
            try:
                write(db,item,guard,first,COMPACT)
            except FeedWriterBusy:
                pass
            else:
                raise ValueError("Concurrent writer admitted")
        try:
            write(db,item,guard,dict(first,source="0"*64))
        except ValueError as exc:
            require(str(exc)=="Target mismatch","Wrong refusal")
        else:
            raise ValueError("Changed source admitted")
        # A different row version must invalidate this snapshot even when bytes are identical.
        db.execute(text("UPDATE direct_feed_documents SET status=status WHERE id=:i"),dict(i=item.document_id))
        try:
            guard()
        except ValueError as exc:
            require("preparation changed" in str(exc),"Unexpected change token failure")
        else:
            raise ValueError("Source change was not detected")
        finally:
            db.rollback()
        # Inject a conflicting holder-quarter in the caller's uncommitted transaction.
        f = first["filing"]
        db.execute(text("""INSERT INTO institutional_filings(cik, filing_date,report_year,report_quarter)
                           VALUES (:cik,:filing_date,:report_year,:report_quarter)"""), f)
        try:
            write(db,item,guard,first,COMPACT)
        except ValueError as exc:
            require(str(exc)=="Holder quarter already exists","Unexpected overlap result")
        else:
            raise ValueError("Duplicate holder quarter admitted")
    require(initial==totals(engine), "Fault injection changed destination")
    save("faults.json",dict(after_copy=True,before_commit=True,source_identity=True,peer_version=True,
                            competing_writer=True,holder_quarter=True,initial=initial))
    print("Fault tests passed",initial)
    return initial


def stats(engine):
    with engine.connect() as conn:
        return {r.relname:dict(r._mapping) for r in conn.execute(text("""
            SELECT relname,seq_scan,seq_tup_read,idx_scan,n_tup_ins,n_tup_upd,n_tup_del,
                   pg_total_relation_size(relid) AS relation_bytes
            FROM pg_stat_user_tables WHERE relname IN
              ('events','institutional_activity_events','institutional_position_changes','institutional_positions',
               'direct_feed_publications','institutional_filings','institutional_holders','monitoring_alerts',
               'email_deliveries')"""))}


def run(engine,plan,rows,token):
    durations = []
    with Traffic(engine) as quiet:
        start = counters(engine)
        time.sleep(12)
        idle = difference(start,counters(engine))
    baseline = quiet.result()
    print("Local read baseline",baseline)
    save("idle.json",dict(traffic=baseline,metrics=idle))
    before = stats(engine)
    with Traffic(engine) as active:
        start = counters(engine)
        for lower,upper in ((0,100),(100,len(rows))):
            with Session(engine) as db:
                pending,done = resume(db,plan,active.check)
                require(done==lower,"Unexpected resume point")
                guard = PageGuard(db,token)
                for item,row in zip(pending[:upper-lower],rows[lower:upper],strict=True):
                    then = time.perf_counter()
                    write(db,item,guard,row,COMPACT)
                    elapsed = time.perf_counter()-then
                    durations.append(elapsed*1000)
                    if len(durations)%100==0 or len(durations)==len(rows):
                        print("Local canonical commits",len(durations),round(time.perf_counter()-start["wall"],2))
                    time.sleep(max(0,.1-elapsed))
        live = difference(start,counters(engine))
    save("workload.json",dict(commits=len(durations),transactions=summary(durations),background=baseline,
        baseline=idle,loaded=active.result(),writer=live,blocked=active.blocked,rate_cap_per_second=10))
    time.sleep(1.2)
    after = stats(engine)
    save("tables.json",dict(before=before,after=after))
    for table in ("events","institutional_position_changes","institutional_activity_events",
                  "monitoring_alerts","email_deliveries"):
        require(all(before[table][k]==after[table][k] for k in ("n_tup_ins","n_tup_upd","n_tup_del")),
                "Unexpected customer-side writes")
    print("Local writer complete",live)


def main():
    pin = Path("/lab/qualified.sha256")
    if not pin.exists():
        raise ValueError("Independent packet approval digest required for the lab")
    root = pin.read_text().strip()
    proof,rows,lookup = load(root)
    engine = local(shadow=True)
    print("Verified bundle",root,len(rows))
    with Session(engine) as db:
        token = verify_snapshot(db, proof["inventory"])
        plans = db.scalars(select(queue.slots.c.plan).distinct()).all()
        db.rollback()
        if plans:
            require(len(plans)==1,"Multiple destination plans")
            plan = plans[0]
        else:
            plan = queue.enqueue(db,ids=[r["doc"] for r in rows],identifier_documents=[],
                                 use_staged_references=False,check=lambda stage: True)
    if COMPACT:
        compact.install(engine,rows)
    initial = trials(engine,plan,rows,token)
    run(engine,plan,rows,token)
    with Session(engine) as db:
        pending,done = resume(db,plan)
        require(not pending and done==len(rows),"Replay mismatch")
        if COMPACT:
            save("compact.json",compact.audit(db,rows))
        for i,row in enumerate(rows):
            filing = db.scalars(select(Filing).where(Filing.accession_number==row["accession"])).one()
            verify_record(db,row,filing)
            if i%100==0:
                db.rollback()
    final = totals(engine)
    delta = {k:v-initial[k] for k,v in final.items()}
    require(delta[Filing.__tablename__]==delta[queue.Receipt.__tablename__]==len(rows)
            and delta[Position.__tablename__]==proof["counts"]["positions"]
            and all(delta[m.__tablename__]==0 for m in (EmailDelivery, MonitoringAlert, Event,
                    InstitutionalActivityEvent,InstitutionalPositionChange)), "Unexpected side effects")
    save("reconciled.json",dict(root=root,plan=plan,delta=delta,first_checkpoint=100,verified=done,replay=0))
    print("Local transfer reconciled",delta)


if __name__=="__main__":
    main()
