"""A read-only, independently pinned packet required for local destination tests."""
from datetime import date
import gzip
import json
from pathlib import Path

from app.services.direct_feed_store import dumps
from common import require, encode, BOUNDARY
from packet import sha, validate
from app.services.institutional_reference import reference_identity
from qualified_inputs import AS_OF, ROOT, PIN, pinned, population, selected_rows, unchanged_economics

BASE = Path("/bundle")


def load(root, *, base=BASE, targets=None):
    proof = pinned(base/"qualified.json",root)
    require((proof["source"], proof["refs"], proof["generation"], proof["boundary"]) ==
            (ROOT,PIN,1,BOUNDARY), "Wrong source authority")
    files = {k:pinned(base/(k+".json"),proof["files"][k]) for k in ("keys","candidates","cohorts","review")}
    original,plan,selected,lookup = population()
    prior = {r["doc"]:r for r in selected_rows(original,plan,selected)}
    if targets is not None:
        requested = set(targets)
        require(len(requested)==len(targets) and list(targets)==[i for i in prior if i in requested],
                "Unexpected filtered population")
        prior = {i:prior[i] for i in targets}
        selected = {i:v for i,v in selected.items() if i in prior}
    require(files["review"] == dict(ids=list(prior),plan=proof["review"]), "Wrong review population")
    decisions = {a["doc"]:a for a in files["candidates"]}
    require(set(decisions)==set(selected), "Unexpected candidate set")
    allowed = [i for i in prior if prior[i]["created"] and (i not in selected or decisions[i]["qualified"])]
    if targets is not None:
        require(proof["accepted"]==allowed,"Unresolved projection outcome")
    rows = []
    reports = {}
    for n,page in enumerate(proof["pages"]):
        with gzip.open(base/f"qualified-{n:04d}.gz") as f:
            raw = f.read(4_000_001)
        require(len(raw)==page["size"]<=4_000_000 and sha(raw)==page["hash"] and
                0<raw.count(b"\n")==page["rows"]<=25,"Invalid sealed page")
        for line in raw.splitlines():
            row = json.loads(line)
            i = row["doc"]
            validate(row)
            require(row["created"] and row["status"]=="published" and i==allowed[len(rows)]
                    and unchanged_economics(prior[i],row), "Unauthorized projection")
            if i not in selected:
                require(row["state"]==prior[i]["state"], "Previously accepted state changed")
            else:
                refs = json.loads(row["filing"]["raw_metadata_json"])["_walnut_direct_13f"]["reference_evidence"]
                require({r["cusip"]+":"+r["report_period"] for r in refs}==set(selected[i]),
                        "Unexpected mapping scope")
                for r in refs:
                    key = r["cusip"]+":"+r["report_period"]
                    require(r == reference_identity(lookup[key],cusip=r["cusip"],report_period=r["report_period"],
                                                    observed_by=AS_OF), "Reference history changed")
            report = row["report"]
            require(report["status"]=="published" and report["inserted_filings"]==1 and
                    report["inserted_positions"]==len(row["positions"]) and report["canonical_sha256"]==row["state"]
                    and report["derived_state"]=="historical_no_alerts" and not any(report.get(k) for k in
                        ("feed_events","email_deliveries","event_ids","holder_event_ids","changes","activity_events")),
                    "Unexpected receipt effect")
            group = row["cohort"]
            cohort = files["cohorts"][group]
            if group not in reports:
                require(sha(encode(cohort))==group,"Peer membership changed")
                reports[group]=set(cohort)
            require(row["source"] in reports[group],"Source absent from peer group")
            report["evidence"]["comparisons"] = cohort
            require(sha(dumps(report).encode())==row["report_sha256"],"Publication receipt drift")
            rows.append(row)
    require(len(rows)==len(allowed) and len(set(allowed))==len(rows) and
            sum(len(r["positions"]) for r in rows)==proof["counts"]["positions"],"Incomplete qualified transfer")
    return proof,rows,lookup
