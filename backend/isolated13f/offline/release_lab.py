"""Disconnected peer refresh and rollback rehearsal. No live transport."""
from pathlib import Path
import argparse
import subprocess
from lab import Offline


def run(base,out,mode):
    out.mkdir(exist_ok=False)
    if mode=="guard":
        guard=out/"worker.py"
        guard.write_bytes(subprocess.check_output(["git","show","c789f37ed93b40e4f9ecdf03d7f7d79310ac8e48:backend/isolated13f/worker.py"]))
        with Offline(out,None) as pg:
            pg.stage("hook_check",inputs=[(guard,"guard.py")])
        return
    inputs=[(base/"institutional-streaming-snapshot-nov23/verified-originals/originals.jsonl.gz","originals.gz"),
            (base/"w1-weekend-metadata-1798070295.json","order.json"),
            (base/"institutional-frozen-union-nov23/canonical-union.sqlite3","union.db")]
    review=[(base/"w1-prodqual-175.json","delta.json"),(base/"w1-prodqual-live1.json","inventory.json")]
    transfer=review+[(base/"w1-split23-run02","prior"),(base/"combined-reference-2953-sources-nov29","refs"),
                     (base/"w1-qualified-source23","bundle")]
    with Offline(out,None) as pg:
        pg.stage("baseline","indexed",inputs=inputs)
        pg.stage("peers",mode,inputs=review)
        if mode=="refresh":
            pg.stage("refresh",inputs=transfer)
        else:
            # Extract the three differing publisher modules from the pinned, local API revision.
            api=out/"api"
            api.mkdir(exist_ok=True)
            worktree=Path.cwd()
            rev="339ec3046de2f8e7fae2056d12432dc98a27fd49"
            for mod in ("direct_13f_worker","direct_13f_publication","institutional_activity"):
                body=subprocess.check_output(["git","-C",str(worktree),"show",rev+":backend/app/services/"+mod+".py"])
                (api/(mod+".py")).write_bytes(body)
            guard=out/"worker.py"
            guard.write_bytes(subprocess.check_output(["git","show","c789f37ed93b40e4f9ecdf03d7f7d79310ac8e48:backend/isolated13f/worker.py"]))
            pg.stage("compatibility",inputs=transfer+[(guard,"guard.py"),(base/"w1-prodqual-refresh","refresh"),
                     (base/"w1-prodqual-canonical.json","canonical.json"),(api,"old_api")])


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("mode",choices=("refresh","restore","guard"))
    cli.add_argument("base",type=Path)
    cli.add_argument("out",type=Path)
    args=cli.parse_args()
    run(args.base,args.out,args.mode)
