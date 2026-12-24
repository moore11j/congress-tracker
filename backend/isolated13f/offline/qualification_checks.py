"""Adversarial checks on the pinned identity and transfer evidence. No database needed."""
from datetime import datetime, timedelta, timezone
import copy
import json
from app.services.institutional_reference import reference_identity, resolve_reference_candidate
from common import require
from qualified_inputs import REFS, PIN, PRIOR, ROOT, AS_OF, pinned, check_reference


def reject(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("Unexpected acceptance")


def main():
    manifest = pinned(REFS/"manifest.json",PIN)
    prior = pinned(PRIOR/"manifest.json",ROOT)
    gaps = pinned(PRIOR/"dependencies.json",prior["dependencies_sha256"])
    refs = manifest["records"]
    candidates = []
    for gap in gaps:
        keys = {c+":"+gap["period"] for c in gap["missing"]}
        if all(refs.get(k,{}).get("identity",{}).get("status")=="verified" for k in keys):
            candidates.extend(keys)
    require(len(set(candidates))==468,"Unexpected identity scope")
    for key in sorted(set(candidates)):
        entry = refs[key]
        raw = (REFS/entry["path"]).read_bytes()
        source = check_reference(key,entry,raw)
        c,period = key.split(":")
        observed = datetime.fromisoformat(source["observed_at"])
        earlier = (observed-timedelta(microseconds=1)).isoformat()
        require(reference_identity(source,cusip=c,report_period=period,observed_by=earlier)["status"]!="verified",
                "Look-ahead")
        require(resolve_reference_candidate(entry["identity"],{"ZZZBAD"}) is None,"Legacy conflict accepted")
        reject(lambda: check_reference(key,entry,raw[:-1]+bytes([raw[-1]^1])))
        wrong = copy.deepcopy(source)
        wrong["response"]["results"][0]["ticker"] = "WRONG"
        reject(lambda: reference_identity(wrong,cusip=c,report_period=period,observed_by=AS_OF))
        reject(lambda: reference_identity(source,cusip=c,report_period="2025-12-31",observed_by=AS_OF))
    print("Passed early observation, conflicting symbol, changed file, changed response and wrong period for 468 keys")


if __name__=="__main__":
    main()
