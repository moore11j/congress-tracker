"""Attach a separately pinned public SEC comparison to the verified quarterly page only."""
import hashlib
import json
from pathlib import Path

PANEL = Path(__file__).resolve().parents[1] / "data" / "fixed_13f_2026q3.json"
SHA = "45834dab4d568cf22c37b949388e039a2f7a930950620ef6040752b94ed0a63d"
SOURCE = "27b6938a885d5c0fae965a66b32b756a0a23b6f086caded1cc6c007eb7110a66"


def for_page(payload):
    sec = payload.get("sec_full_filings")
    if not sec or payload.get("locked") or (payload.get("report_year"), payload.get("report_quarter")) != (2026, 3):
        return payload
    # Keep the cached source report immutable. Do not fall back to changing-cohort charts.
    result = {**payload}
    result.pop("fixed_history", None)
    for key in ("institutional_activity_over_time", "position_changes", "largest_new_positions",
                "largest_exits", "sector_exposure", "most_widely_held", "summary"):
        result[key] = []
    result["recent_filings"] = [recent(row) for row in payload.get("recent_filings", [])]
    if hashlib.sha256(json.dumps(sec, sort_keys=True).encode()).hexdigest() != SOURCE:
        return result
    try:
        data = PANEL.read_bytes()
    except OSError:
        return result
    if hashlib.sha256(data).hexdigest() == SHA:
        result["fixed_history"] = json.loads(data)
    return result


def symbol_for(cusip, symbol, period_end):
    if cusip == "78464A854" and period_end >= "2025-10-31":
        return "SPYM"
    if cusip == "29476L107" and period_end >= "2026-08-18":
        return "VMRK"
    return symbol


def recent(row):
    # Older saved reports omit CUSIP. Use the exact verified filing and amount only.
    row = dict(row)
    if (row.get("cik"), row.get("filing_date"), row.get("symbol"), row.get("value")) == (
            "0001867057", "2026-12-15", "SPLG", 22470406):
        row.setdefault("cusip", "78464A854")
    row["symbol"] = symbol_for(row.get("cusip"), row.get("symbol"), "2026-09-30")
    if row["symbol"] in ("SPLG", "EQR"):
        row["symbol"] = None
    return row
