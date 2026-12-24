"""Reconcile both isolated replicas and the 389 archived mapping decisions."""
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys


def check(ok,message):
    if not ok:
        raise ValueError(message)


def read(folder,name,expected=None):
    raw = (folder/(name+".json")).read_bytes()
    if expected:
        check(hashlib.sha256(raw).hexdigest()==expected,"Evidence drift: "+name)
    return json.loads(raw)


def destination(folder,root,expected):
    closed = read(folder,"reconciled")
    workload = read(folder,"workload")
    faults = read(folder,"faults")
    check(all(faults[k] is True for k in ("after_copy","before_commit","source_identity",
                                           "peer_version","competing_writer","holder_quarter")),"Untested fault")
    check(closed["root"]==root and closed["verified"]==workload["commits"]==expected and
          closed["replay"]==workload["blocked"]==0 and closed["first_checkpoint"]==100,"Incomplete run")
    for k in ("events","email_deliveries","monitoring_alerts","institutional_activity_events",
              "institutional_position_changes"):
        check(closed["delta"][k]==0,"Customer side effect")
    return dict(reconciliation=closed,measurements=workload,faults=faults)


def saved_queue_comparison(base,seen,ids):
    # Local historical artifacts only. Never execute a saved job or export its configuration.
    def snapshot(name,pin):
        raw = (base/name).read_bytes()
        check(hashlib.sha256(raw).hexdigest()==pin,"Unexpected historical input")
        return json.loads(raw)
    reference = snapshot("w1-weekend-metadata-1798070295.json",
        "76063888b778c8f1385713b1ab8481d5291cd96a7c95c35416e0fd04fb0c82db")
    prior = snapshot("w1-isolated23-reconciled-28611.json",
        "23f0c4028f10de6e2ad3ad8417adb0d7f694059c82a7464ff2718b1e3770668f")
    trial = snapshot("w1-guard23-trial-28729.json",
        "f0087a8024b8531a9516486e5f29b14490e79ca0eee87d4c5f7670b4e779d11c")
    group = snapshot("w1-isolated22-run-1798013055543584400.ticket",
        "a0bf0684f225d61e67a4487189d6a28fe4ca649d167cc6ececcbd54b0922634b")["t"]["groups"][0]
    remaining = prior["pending"]-trial["trial"]
    check(reference["last"]==trial["last"]==28729 and remaining==40 and
          group[-remaining:]==reference["order"][:remaining] and
          reference["source"]==["sec_edgar","2026-10-07",1],"Inconsistent queue history")
    historical_ids = {i for i,n,d in reference["order"]}
    check(seen<=historical_ids,"Transfer candidate outside archived queue")
    overlap = {i for i,n,d in group[-remaining:]} & seen
    return dict(as_of_receipt=reference["last"],historical_backlog=len(historical_ids),
                historical_peers=reference["peer_count"],archive_peers=16675,
                net_peer_count_difference=reference["peer_count"]-16675,previously_pending=remaining,
                overlapping_candidates=len(overlap),overlapping_mapped=len(overlap&ids),
                historical_overlap_ids=sorted(overlap),admitted_for_production=0,
                reasons=["Snapshot mismatch","Outstanding queue claims","No live checks or approval"])


def summarize(base):
    folder = base/"w1-qualified-source23"
    root = Path(__file__).with_name("qualified.sha256").read_text().strip()
    manifest = read(folder,"qualified",root)
    files = {k:read(folder,k,h) for k,h in manifest["files"].items()}
    candidates = files["candidates"]
    keys = files["keys"]
    check(len({a["doc"] for a in candidates})==len(candidates)==389 and
          all(a["qualified"] and a["bound"] and a["exact_economics"] for a in candidates),"Unverified mapping")
    check(all(a["resolved"]==a["proposed"] for a in keys) and
          Counter((a["doc"],k) for a in candidates for k in a["keys"])==
          Counter((r["doc"],r["key"]) for r in keys),"Candidate key mismatch")
    ids = {r["doc"] for r in candidates if r["created"]}
    seen = set()
    counts = Counter()
    for n, spec in enumerate(manifest["pages"]):
        with gzip.open(folder/f"qualified-{n:04d}.gz") as f:
            raw = f.read(4000001)
        check(len(raw)==spec["size"]<=4000000 and hashlib.sha256(raw).hexdigest()==spec["hash"],"Page drift")
        for line in raw.splitlines():
            row=json.loads(line)
            i=row["doc"]
            check(i not in seen and row["created"] and row["status"]=="published","Duplicate or update")
            seen.add(i)
            counts["mapped" if i in ids else "prior"]+=len(row["positions"])
    check(ids<=seen and len(seen)==2152 and counts.total()==manifest["counts"]["positions"],"Unexpected totals")
    trial = destination(base/"w1-qualified-dest23",root,len(seen))
    indexed = destination(base/"w1-qualified-indexed23",root,len(seen))
    check(trial["reconciliation"]==indexed["reconciliation"] and
          indexed["reconciliation"]["delta"]["institutional_positions"]==counts.total(),"Replica disagreement")
    tables = read(base/"w1-qualified-indexed23","tables")
    stats = {}
    for k,v in tables["after"].items():
        stats[k] = {j:v[j]-tables["before"][k][j] for j in ("seq_scan","seq_tup_read","idx_scan","n_tup_ins",
                    "n_tup_upd","n_tup_del","relation_bytes")}
    compact_dir = base / "w1-qualified-compact23"
    compact = destination(compact_dir,root,len(seen))
    check(compact["reconciliation"]==indexed["reconciliation"],"Compact result drift")
    recovered = read(compact_dir,"compact")
    check(recovered["recovered"]==len(seen) and recovered["tamper_rejected"],"Proof reconstruction failed")
    orig = indexed["measurements"]["writer"]
    alt = compact["measurements"]["writer"]
    reduction = {k:round(100*(1-alt[k]/orig[k]),2) for k in ("wal","db_bytes","pg_cpu")}
    return dict(scope="offline archived inputs only",root=root,
                historical_comparison=saved_queue_comparison(base,seen,ids),
                references=dict(filings=len(candidates),positions=len(keys),unique=len({a["key"] for a in keys}),
                                all_observed_after_filing=all(a["observation"][:10]>a["filed"] for a in keys),
                                first_observed=min(a["observation"] for a in keys),
                                last_observed=max(a["observation"] for a in keys),
                                excluded_existing=[a["doc"] for a in candidates if not a["created"]]),
                projected=manifest["counts"],new_positions=counts,control=trial,indexed=indexed,
                indexed_counters=stats,compact=compact,recovered=recovered,writer_reduction_pct=reduction,production_writes=0,additional_spend_usd=0)


if __name__=="__main__":
    print(json.dumps(summarize(Path(sys.argv[1])),indent=2))
