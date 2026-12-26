"""Attach a separately pinned public SEC comparison to the verified quarterly page only."""
import hashlib
import json
from pathlib import Path

PANEL = Path(__file__).resolve().parents[1] / "data" / "fixed_13f_2026q3.json"
SHA = "df369aef3f2526ee16a4d0d5a9b938c7dc0fb94ea039918a2525a9026beca225"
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


def qualify_expansion(payload):
    """Run in the read-only report builder before any receipt and again at export."""
    from app.services.institutional_snapshot import require
    page = for_page(payload)
    history = page.get("fixed_history") or {}
    require(history.get("version") == "sec-fixed-shares-v2" and history.get("managers") == 4800,
            "Missing reconciled eight-quarter panel")
    require(payload.get("latest_available_institution_count") == 8030
            and payload.get("matched_institutions") == 6040
            and payload.get("mapped_comparison_institutions") == 5967
            and payload["summary"][1]["value"] == 63_466_500_112_842,
            "Expanded dashboard totals changed")
    top = [(r["cik"], r["portfolio_value"]) for r in page["top_institutions"][:4]]
    require(top == [("0002012383", 6_791_591_104_981), ("0002100119", 4_762_563_346_699),
                    ("0000093751", 3_435_560_457_924), ("0002100121", 2_213_841_210_442)],
            "Priority institution mismatch")
    require(len(page["recent_filings"]) == 8, "Recent filing coverage")
    return {"managers": 8030, "fixed_managers": 4800, "history_sha256": SHA,
            "quarterly_changes": [r["change"] for r in history["quarters"]],
            "q2_unallocated_cents": history["quarters"][6]["unattributed"]}
