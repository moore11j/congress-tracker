"""Regression check using the installed first-visit listener and a simulated clock."""
import ast
from dataclasses import replace
from datetime import date
import json
from pathlib import Path
import time

from sqlalchemy import insert,select,text
from sqlalchemy.orm import Session
from app.db import Base
from app.models import InstitutionalPosition
from app.services import direct_13f_queue as queue, direct_13f_preparation as prep
from app.services.direct_13f_change_guard import PageGuard,provision
from app.services.direct_feed_store import DirectFeedRevision
from app.services.feed_source_control import select_feed_source
from common import BOUNDARY,local,save,require,encode
from export import packets
from indexed import Snapshot
from parity import original
from apply_local import write
from compact import install,audit
from receipt_bridge import logical_read,rollback_batch,retire
from rehearse import resume,totals
from packet import sha


def listener(ids,clock):
    # Load only the pinned event installer. Never execute the production CLI.
    tree=ast.parse(Path("/guard.py").read_bytes())
    fn,=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="install_pacing"]
    scope=dict(time=time,json=json,EXPECTED_DOCS=ids,CURRENT=set(),_times=[],
               check_write_time=clock,YIELD_SECONDS=1)
    exec(compile(ast.Module(body=[fn],type_ignores=[]),"/guard.py","exec"),scope)
    return scope["install_pacing"]


def setup(engine,ids):
    Base.metadata.create_all(engine)
    prep.ensure_prepared_13f_schema(engine)
    queue.queue_metadata.create_all(engine)
    with engine.begin() as db:
        provision(db)
    with Session(engine) as db:
        select_feed_source(db,feed="sec_13f",provider="sec_edgar",publish_since=date.fromisoformat(BOUNDARY),
                           expected_generation=0,reason="Offline first-visit listener test")
        for i,(cusip,symbol) in enumerate([("000361105","AAA"),("000361106","BBB")]):
            db.add(InstitutionalPosition(filing_id=990001+i,cik="0000000999",cusip=cusip,
                normalized_symbol=symbol,symbol=symbol,shares=1,value_usd=10,report_year=2022,
                report_quarter=4,filing_date=date(2023,2,1)))
        docs,revs=zip(*(original(i,5000) for i in ids))
        db.execute(insert(queue.Doc),list(docs))
        db.execute(insert(DirectFeedRevision),list(revs))
        db.commit()
        while True:
            step=prep.advance_preparation(db)
            db.commit()
            if step["status"]=="sweep_complete":
                break
        plan=queue.enqueue(db,ids=ids,identifier_documents=[],use_staged_references=False,check=lambda s:True)
        snap=Snapshot(db,ids,len(ids))
    # Project the reference in a disposable transaction, then restore the empty destination.
    with engine.connect() as conn:
        tx=conn.begin()
        with Session(bind=conn,join_transaction_mode="create_savepoint") as db:
            snap.drain(db,plan,len(ids),lambda *_:None)
            rows=list(packets(db,dict(plan=plan,ids=ids)))
            for row in rows:
                receipt=db.scalar(select(queue.Receipt).where(queue.Receipt.document_id==row["doc"]))
                row["report"]=json.loads(receipt.report_json)
                row["cohort"]=sha(encode(row["report"]["evidence"]["comparisons"]))
                require(row["status"]=="published","Expected a publishable control")
        tx.rollback()
    install(engine,rows)
    return plan,snap,rows


def main():
    engine=local(shadow=True)
    ids=[i for i in range(2,300) if i%7 and i%10 and i%100!=1][:100]
    plan,snap,rows=setup(engine,ids)
    initial=totals(engine)
    require(initial["direct_feed_publications"]==0,"Unclean fixture")
    sleeps=[]
    with Session(engine) as db:
        work,done=resume(db,plan)
        require(not done,"Prior receipt")
        guard=PageGuard(db,snap.token)
        clock=[]
        committed=listener(ids,lambda:clock.append(1))(db,queue.Receipt,sleep=sleeps.append)
        for phase in ("after_copy","before_commit"):
            try:
                write(db,replace(work[0],permit=lambda step:step!=phase),guard,rows[0],compact=True)
            except RuntimeError as exc:
                require("permit" in str(exc),"Wrong failure")
            else:
                raise ValueError("Missing fault")
            require(not committed and totals(engine)==initial and not resume(db,plan)[1],"Partial transfer")
            require(db.scalar(text("select count(*) from lab_peer_link"))==0,"Partial compact link")
            db.rollback()
        for i,(item,row) in enumerate(zip(work,rows,strict=True)):
            write(db,item,guard,row,compact=i>=10)
        require(committed==ids and sleeps==[1]*99 and clock and not resume(db,plan)[0],"Listener did not reconcile")
        require(logical_read(db,[rows[1],rows[10]])==dict(inline=1,compact=1,total=2),
                "Mixed scope leak")
        require(logical_read(db,rows[:2])==dict(inline=2,compact=0,total=2),"Inline scope leak")
        result=audit(db,rows[10:])
        require(result["recovered"]==90,"Missing compact receipts")
    with Session(engine) as db:
        expected={row["doc"]:row for row in rows}
        batches=[]
        while count:=rollback_batch(db,plan,expected):
            batches.append(count)
        require(batches==[8]*11+[2] and not resume(db,plan)[0],"Lost short final batch")
        require(logical_read(db,rows,inline_only=True)["inline"]==100,"Synthetic restoration failed")
        db.rollback()
        require(retire(db),"Expected quiet sandbox")
        require(not resume(db,plan)[0] and logical_read(db,rows,inline_only=True)["inline"]==100,
                "Legacy recovery depended on compact tables")
        save("hook.json",dict(retired=True,restored=sum(batches),committed=len(committed),requested_yields=len(sleeps),inline=10,compact=90,
                              rollback_points=2,scoped_reads=2,compact_proof=result,clock_calls=len(clock)))
        print("Verified listener",len(committed),len(sleeps),result)


if __name__=="__main__":
    main()
