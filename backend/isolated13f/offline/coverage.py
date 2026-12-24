"""Optional read-only key coverage. Never approve identities or alter projected receipts."""
import hashlib
from collections import Counter
import json
from pathlib import Path
import sys

PIN = "72258c091066e6ad99f075d4e8bf6133a2675d7a855ac8166731a6d8295b8930"


def coverage(out, archived):
    raw = archived.read_bytes()
    if hashlib.sha256(raw).hexdigest() != PIN:
        raise ValueError("Unrecognized local reference manifest")
    references = json.loads(raw)["records"]
    candidates = {k for k,v in references.items() if v["identity"]["status"] == "verified"
                  and k == v["identity"]["cusip"] + ":" + v["identity"]["report_period"]}
    manifest = (out/"manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != (out/"manifest.sha256").read_text().strip():
        raise ValueError("Transfer root changed")
    dependencies = (out/"dependencies.json").read_bytes()
    if hashlib.sha256(dependencies).hexdigest() != json.loads(manifest)["dependencies_sha256"]:
        raise ValueError("Waiting population changed")
    gaps = json.loads(dependencies)
    if len(gaps) != json.loads(manifest)["counts"]["waiting"]:
        raise ValueError("Waiting count mismatch")
    frequency, uncovered = Counter(), Counter()
    complete = partial = 0
    for row in gaps:
        keys = [c + ":" + row["period"] for c in row["missing"]]
        if not keys:
            raise ValueError("Expected missing equity identity")
        frequency.update(keys)
        left = set(keys) - candidates
        uncovered.update(left)
        if not left:
            complete += 1
        elif len(left) < len(set(keys)):
            partial += 1
    return dict(waiting=len(gaps), missing_positions=frequency.total(), distinct_keys=len(frequency),
                fully_covered_keys_only=complete, partial_coverage=partial,
                no_coverage=len(gaps)-complete-partial, distinct_uncovered=len(uncovered),
                matching_positions=sum(n for k,n in frequency.items() if k in candidates),
                most_frequent_uncovered=uncovered.most_common(20), reference_pin=PIN,
                projection_changes=0, provider_requests=0)


if __name__ == "__main__":
    print(json.dumps(coverage(Path(sys.argv[1]), Path(sys.argv[2])), indent=2))
