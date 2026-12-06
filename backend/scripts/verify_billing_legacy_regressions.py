"""Qualify existing account tests without hiding failures already present on main."""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


def outcomes(root, target):
    result = subprocess.run([sys.executable, "-m", "pytest", "tests/test_accounts_admin_stripe.py",
        "-q", "--tb=no", "--junitxml="+str(target)], cwd=root/"backend", capture_output=True, timeout=180)
    if result.returncode not in (0, 1) or not target.exists():
        raise RuntimeError("Account regression run did not complete")
    rows = {}
    for case in ET.parse(target).iter("testcase"):
        key = case.attrib["classname"] + "::" + case.attrib["name"]
        state = "passed"
        for tag in ("failure", "error", "skipped"):
            if case.find(tag) is not None:
                state = tag
        if key in rows:
            raise RuntimeError("Duplicate test identity")
        rows[key] = state
    if len(rows) < 100:
        raise RuntimeError("Unexpected account regression selection")
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", required=True)
    args = parser.parse_args()
    candidate = Path(__file__).resolve().parents[2]
    baseline = Path(args.baseline).resolve()
    assert baseline != candidate
    # Test definitions and all old dependencies are identical except the two reviewed entry points.
    assert (candidate/"backend/tests/test_accounts_admin_stripe.py").read_bytes() == (baseline/"backend/tests/test_accounts_admin_stripe.py").read_bytes()
    with tempfile.TemporaryDirectory(prefix="credit-legacy-parity-") as folder:
        before = outcomes(baseline, Path(folder)/"base.xml")
        after = outcomes(candidate, Path(folder)/"candidate.xml")
    failures = sorted(k for k,v in before.items() if v in {"failure","error"})
    print(json.dumps({"base_counts":dict(Counter(before.values())),"candidate_counts":dict(Counter(after.values())),
        "unchanged_preexisting_failures":failures,"identical_outcomes":before==after}, sort_keys=True))
    if before != after:
        raise SystemExit("Existing account regression outcomes changed")


if __name__ == "__main__":
    main()
