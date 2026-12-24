"""Read-only reconciliation of completed runs. No database or Docker access."""
from pathlib import Path
import hashlib
import json
import sys
from coverage import coverage


def read(directory, name):
    return json.loads((directory / (name + ".json")).read_bytes())


def summarize(directory):
    plan, result, manifest, shadow = [read(directory, name) for name in ("plan","drain","manifest","shadow")]
    actual = hashlib.sha256((directory/"manifest.json").read_bytes()).hexdigest()
    if actual != shadow["root"] or (directory/"manifest.sha256").read_text().strip() != actual:
        raise ValueError("Manifest drift")
    if (plan["plan"] != manifest["plan"] or len(plan["ids"]) != len(set(plan["ids"])) or
            len(plan["ids"]) != 5000 or sum(result["counts"].values()) != 5000 or
            result["counts"] != manifest["counts"] or sum(manifest["positions"].values()) != result["positions"] or
            result["events"] or result["emails"] or result["second"]["remaining"] or
            result["second"]["previous"] != 2500 or result["replay"]["processed"] or
            shadow["validated"] != 5000 or shadow["production_writes"] or shadow["replay_inserts"] or
            shadow["staged"] > result["counts"]["published"] or shadow["staged"] + shadow["skipped"] != 5000 or
            not all(shadow[k] for k in ("conflict_rejected","corrupt_rejected","order_rejected","rollback"))):
        raise ValueError("Reconciliation failed")
    metrics = [json.loads(line) for line in (directory/"metrics.jsonl").read_text().splitlines()]
    return dict(plan=plan["plan"], peers=plan["peers"], skipped_inputs=len(plan.get("skipped",[])),
                metrics=metrics, worker={k:v for k,v in result.items() if k!="checkpoints"},
                held_reasons=manifest["reasons"], positions_by_status=manifest["positions"],
                shadow=shadow, compressed_bytes=sum(p["compressed"] for p in manifest["pages"]))


if __name__ == "__main__":
    real, synthetic, saved = map(Path, sys.argv[1:])
    main = summarize(real)
    baseline = summarize(synthetic)
    if (main["worker"]["synthetic"] or not baseline["worker"]["synthetic"]
            or baseline["worker"]["decisions_sha256"] !=
            "dc89ceb85b13d22a9e114d73f0251e07e19276eb91fb324f40f626cd6601b0bf"):
        raise ValueError("Benchmark identity drift")
    print(json.dumps(dict(archive=main, parity=baseline, dependencies=coverage(real,saved),
                          production_writes=0, incremental_purchases_usd=0), indent=2))
