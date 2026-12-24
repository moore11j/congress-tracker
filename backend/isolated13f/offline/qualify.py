"""Only disconnected Docker. No live endpoint, secret, or remote deployment option."""
from pathlib import Path
import argparse
from lab import Offline


def run(base, out, mode):
    out.mkdir(exist_ok=False)
    archive = (base/"institutional-streaming-snapshot-nov23/verified-originals/originals.jsonl.gz",
               base/"w1-weekend-metadata-1798070295.json",
               base/"institutional-frozen-union-nov23/canonical-union.sqlite3")
    evidence = [(base/"w1-split23-run02","prior"), (base/"combined-reference-2953-sources-nov29","refs")]
    if mode == "checks":
        with Offline(out, None) as pg:
            pg.stage("qualification_checks", inputs=evidence)
    elif mode == "source":
        with Offline(out, archive) as pg:
            pg.stage("seed")
            pg.stage("project", inputs=evidence)
    else:
        with Offline(out, None) as pg:
            pg.stage("baseline", mode, inputs=tuple(zip(archive, ("originals.gz","order.json","union.db"))))
            pg.stage("rehearse", mode, inputs=evidence+[(base/"w1-qualified-source23","bundle")])


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=("source","destination","indexed","checks"))
    p.add_argument("base", type=Path)
    p.add_argument("out", type=Path)
    a = p.parse_args()
    run(a.base, a.out, a.mode)
