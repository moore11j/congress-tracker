"""Differential checks against the unmodified c789f37e peer comparison."""
from collections import defaultdict
from dataclasses import replace
from decimal import Decimal
import json
import random

from app.services import direct_13f_evidence as ev
from app.services import direct_13f_queue as queue
from app.services.direct_13f_preparation import prepared_records
from app.services.direct_13f_priors import _saved_source
from app.services.direct_13f_revision_guard import verify
from indexed import cohort
from common import require
from app.clients.direct_sources import DirectSourceError


def issues(parsed, group):
    return ev.value_consistency_issues(parsed, group, prepared=ev.Prepared13FEvidence.build_for_cohort([], group))


def compare_real(db, ids, snapshot):
    samples = []
    wanted = defaultdict(set)
    for i in (0, 1, 53, 291, 700, 971, 1240, 1998, 2499, 2500, 3211, 3809, 4000, 4700, 4999):
        try:
            _, _, parsed, _ = _saved_source(db, db.get(queue.Doc, ids[i]))
        except DirectSourceError:
            continue
        period = parsed["metadata"]["report_period"]
        wanted[period].update(row["cusip"] for row in parsed["positions"])
        samples.append(parsed)
    raw = defaultdict(list)
    for rec in prepared_records(db):
        if rec.compact is None:
            for period in wanted:
                raw[period].append(rec)
            continue
        header, reasons, totals = rec.compact
        period = json.loads(header)["report_period"]
        if period in wanted:
            filtered = tuple(v for v in totals if v[0] in wanted[period])
            raw[period].append(replace(rec, compact=(header, reasons, filtered)))
    verify(db, snapshot.token)
    for period, rows in raw.items():
        require([r.content_hash for r in rows] == [r["content_hash"] for r in snapshot.groups[period]],
                "Peer membership mismatch")
    for parsed in samples:
        period = parsed["metadata"]["report_period"]
        baseline = ev.VerifiedPeerCohort(tuple(raw[period]), period, frozenset(wanted[period]), 0)
        require(issues(parsed, baseline) == issues(parsed, snapshot.groups[period]), "Real peer decision drift")
    require(len(samples) >= 10, "Too few eligible controls")
    return len(samples)


def randomized():
    gen = random.Random(231223)
    for n in range(1000):
        reference, index = [], defaultdict(list)
        for i in range(gen.randrange(2,35)):
            meta = dict(cik=str(gen.randrange(12)), key=str(i), report_period="Q", filing_date=gen.choice(["1","2","3"]))
            value = Decimal(gen.choice(["0.01","1","1.0001","10","99","100","101","10000"]))
            reasons = ["invalid"] if gen.random() < .1 else []
            if not reasons:
                index["CUSIP"].append((meta, value))
            compact = json.dumps(meta), json.dumps(reasons), (("CUSIP", Decimal(1), value),)
            reference.append(ev.VerifiedPeerRecord(str(i),"{}",str(i),1,compact))
        parsed = dict(metadata=dict(cik=str(gen.randrange(12)),report_period="Q",filing_date="2"),
                      positions=[dict(cusip="CUSIP", shareType="SH",shares=1,valueUsd=gen.choice([1,10,100,10000]))])
        require(issues(parsed,ev.VerifiedPeerCohort(tuple(reference),"Q",None,0)) ==
                issues(parsed,cohort("Q",reference,index)), "Differential check failed")
    print("Passed 1000 peer comparisons")


if __name__ == "__main__":
    randomized()
