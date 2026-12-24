"""Reproduce the worker pilot on disconnected local PostgreSQL. No Fly client."""
from pathlib import Path
import argparse
from lab import Offline


def run(base,out):
    out.mkdir(exist_ok=False)
    inputs=[(base/"institutional-streaming-snapshot-nov23/verified-originals/originals.jsonl.gz","originals.gz"),
            (base/"w1-weekend-metadata-1798070295.json","order.json"),
            (base/"institutional-frozen-union-nov23/canonical-union.sqlite3","union.db")]
    review=[(base/"w1-prodqual-175.json","delta.json"),(base/"w1-prodqual-live1.json","inventory.json")]
    with Offline(out,None) as pg:
        pg.stage("baseline","indexed",inputs=inputs)
        pg.stage("peers","restore",inputs=review)
        pg.stage("integrated_check",inputs=review+[(base/"w1-canary23-input","packet"),
                                                  (Path(__file__).resolve().parents[1],"candidate")])


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("base",type=Path)
    cli.add_argument("out",type=Path)
    args=cli.parse_args()
    run(args.base,args.out)
