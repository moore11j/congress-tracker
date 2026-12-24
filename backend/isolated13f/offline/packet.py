"""Portable natural keys and independently reproducible publisher proofs."""
import hashlib
import json

from common import require, BOUNDARY, encode

FIELDS = ("cik", "accession_number", "filing_date", "report_year", "report_quarter",
          "report_period_end", "form_type", "is_amendment", "superseded_by", "filing_url")
VALUES = ("cik", "report_year", "report_quarter", "filing_date", "cusip", "normalized_symbol",
          "shares", "value_usd", "put_call", "portfolio_weight")
PAGE_ROWS = 50
PAGE_BYTES = 32 * 1024**2


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return sha(json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode())


def validate(row):
    status = row["status"]
    require(status in ("published","waiting","held","existing") and row["date"] < BOUNDARY, "Out of scope")
    require(row["doc"] > 0 and len(row["source"]) == len(row["proof"]) == 64, "Missing provenance")
    if status == "existing":
        require(not row["positions"] and not row["filing"] and len(row["state"]) == 64
                and not row["created"], "Unexpected existing payload")
        return
    if status == "held":
        require(not row["positions"] and not row["filing"] and row["reason"], "Held payload")
        return
    filing, rows = row["filing"], row["positions"]
    require(filing["filing_date"] == row["date"] and filing["accession_number"] == row["accession"],
            "Filing does not match source")
    proof = json.loads(filing["raw_metadata_json"])["_walnut_direct_13f"]
    require(proof["complete"] and proof["source_sha256"] == row["source"]
            and proof["publish_since"] == BOUNDARY and proof["derived_state"] == "historical_no_alerts",
            "Historical receipt mismatch")
    require(all(all(r[k] == filing[k] for k in VALUES[:4]) for r in rows), "Position owner drift")
    missing = any(r["normalized_symbol"] is None and not r["put_call"] for r in rows)
    require((status == "waiting") == missing, "Eligibility drift")
    values = [{k:r[k] for k in VALUES} for r in rows]
    values.sort(key=lambda r: (r["cusip"] or "", r["put_call"] or "", r["normalized_symbol"] or ""))
    header = canonical({k:filing[k] for k in FIELDS})
    positions = canonical(values)
    require(header == proof["filing_sha256"] and positions == proof["positions_sha256"], "Projection drift")
    state = dict(filing=header, positions=positions, receipt=proof, institutional_position_changes=[],
                 institutional_activity_events=[], holder_events=[])
    require(canonical(state) == row["state"], "Canonical receipt mismatch")


def page_name(n):
    return f"page-{n:05d}.jsonl.gz"
