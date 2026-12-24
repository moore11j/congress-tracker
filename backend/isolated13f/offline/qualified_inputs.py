"""Read only pinned 13F and reference evidence. Never call a data provider."""
from collections import Counter
from datetime import date, datetime, timezone
import gzip
import json
from pathlib import Path

from app.services.institutional_reference import reference_identity
from common import require, encode
from packet import page_name, sha, PAGE_BYTES, validate
from coverage import PIN

PRIOR = Path("/prior")
REFS = Path("/refs")
ROOT = "93162c38acd598b25ac0f16685f9b8e2eb550c82cefaf5d44a1b20280bccece3"
AS_OF = "2026-12-23T23:59:59+00:00"


def pinned(path, expected):
    content = path.read_bytes()
    require(sha(content) == expected, "Snapshot digest mismatch " + path.name)
    return json.loads(content)


def check_reference(key, entry, raw, cutoff=AS_OF):
    cusip, period = key.split(":")
    require(entry["key"] == key and entry["path"] == f"{cusip}_{period}.json.gz", "Wrong reference key")
    require(sha(raw) == entry["compressed_sha256"], "Reference file changed")
    body = gzip.decompress(raw)
    require(sha(body) == entry["content_hash"], "Reference content changed")
    source = json.loads(body)
    identity = reference_identity(source, cusip=cusip, report_period=period, observed_by=cutoff)
    require(identity == entry["identity"] and identity["status"] == "verified", "Reference identity drift")
    return source


def population():
    receipt = pinned(PRIOR/"manifest.json", ROOT)
    plan = pinned(PRIOR/"plan.json", receipt["input_sha256"])
    gaps = pinned(PRIOR/"dependencies.json", receipt["dependencies_sha256"])
    refs = pinned(REFS/"manifest.json", PIN)["records"]
    selected = {}
    for d in gaps:
        keys = [c+":"+d["period"] for c in d["missing"]]
        if keys and all(refs.get(k,{}).get("identity",{}).get("status")=="verified" for k in keys):
            selected[d["doc"]] = keys
    require(len(selected) == 389 and sum(map(len,selected.values())) == 672, "Wrong gap scope")
    lookup = {}
    for key in sorted({k for values in selected.values() for k in values}):
        raw = (REFS/(key.replace(":","_")+".json.gz")).read_bytes()
        lookup[key] = check_reference(key, refs[key], raw)
    require(len(lookup) == 468, "Reference population drift")
    print("Revalidated saved responses", len(lookup), "for",len(selected),"filings")
    return receipt, plan, selected, lookup


def selected_rows(receipt, plan, selected):
    offset = 0
    seen = set()
    for number, spec in enumerate(receipt["pages"]):
        with gzip.open(PRIOR/page_name(number)) as f:
            raw = f.read(PAGE_BYTES+1)
        require(len(raw) == spec["bytes"] <= PAGE_BYTES and sha(raw) == spec["sha256"], "Prior page drift")
        for line in raw.splitlines():
            row = json.loads(line)
            i = row["doc"]
            require(i == plan["ids"][offset] and row["ordinal"]==offset, "Order drift")
            offset += 1
            if i in selected:
                missing = [p["cusip"]+":"+row["filing"]["report_period_end"] for p in row["positions"]
                           if p["normalized_symbol"] is None and not p["put_call"]]
                require(row["status"]=="waiting" and missing==selected[i], "Candidate identity drift")
            elif not (row["status"]=="published" and row["created"]):
                continue
            validate(row)
            require(i not in seen, "Duplicate input")
            seen.add(i)
            yield row
    require(len(seen)==2154 and set(selected)<=seen and offset==5000, "Incomplete source population")


def unchanged_economics(before, after):
    # Only a missing symbol and the corresponding reference proof may change.
    if before["created"] != after["created"] or before["source"] != after["source"] or before["metadata"] != after["metadata"]:
        return False
    if not after["filing"] or len(before["positions"]) != len(after["positions"]):
        return False
    def header(row):
        filing = dict(row["filing"])
        meta = json.loads(filing.pop("raw_metadata_json"))
        proof = meta["_walnut_direct_13f"]
        for k in ("positions_sha256","reference_evidence"):
            proof.pop(k,None)
        return filing, meta
    if header(before) != header(after):
        return False
    for a,b in zip(before["positions"], after["positions"]):
        if a == b:
            continue
        if a["normalized_symbol"] or a["symbol"] or not b["symbol"] or b["normalized_symbol"] != b["symbol"]:
            return False
        if dict(a,symbol=b["symbol"],normalized_symbol=b["normalized_symbol"]) != b:
            return False
    return True


if __name__ == "__main__":
    receipt, plan, selected, lookup = population()
    print("Validated inputs",sum(1 for r in selected_rows(receipt,plan,selected)))
