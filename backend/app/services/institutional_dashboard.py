"""Serve a pinned quarterly report. Never scan positions in an HTTP request."""
import hashlib
from functools import lru_cache
import json
import logging
import os
import threading
import time
from pathlib import Path

from sqlalchemy import select, text
from sqlalchemy.orm import load_only

from app.models import InstitutionalFiling
from app.services import institutional_snapshot as snapshot
from app.services.institutional_activity import _canonical_filing_sort_key

VERSION = "walnut-institutions-2026-q3-v2"
PIN = "WALNUT_13F_DASHBOARD_SHA256"
_lock = threading.Lock()
_verified = None


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str, allow_nan=False).encode()).hexdigest()


PRE_EXPANSION = "04cd667dbd5d225ba8b279effd53484a5e11a829739e669514b31c98258d9444"


def inventory(db, cat, *, before_expansion=False):
    active = cat.active(db)
    if before_expansion:
        active = [f for f in active if f.doc not in cat.expanded_docs]
    latest = db.execute(select(InstitutionalFiling.report_year, InstitutionalFiling.report_quarter)
                        .order_by(InstitutionalFiling.report_year.desc(),
                                  InstitutionalFiling.report_quarter.desc()).limit(1)).first()
    filings = db.scalars(select(InstitutionalFiling).options(load_only(
        InstitutionalFiling.id, InstitutionalFiling.report_year, InstitutionalFiling.cik, InstitutionalFiling.report_quarter,
        InstitutionalFiling.is_amendment, InstitutionalFiling.form_type, InstitutionalFiling.filing_date,
        InstitutionalFiling.accession_number, InstitutionalFiling.updated_at)).where(
        InstitutionalFiling.report_year.between(2024, 2026),
        (InstitutionalFiling.report_year * 4 + InstitutionalFiling.report_quarter).between(8099, 8107),
        InstitutionalFiling.superseded_by.is_(None),
    )).all()
    native = {}
    for f in filings:
        if (f.form_type or "").upper().startswith("13F-NT"):
            continue
        key = (f.cik.zfill(10), (f.report_year - 2026) * 4 + f.report_quarter)
        if key not in native or _canonical_filing_sort_key(f) > _canonical_filing_sort_key(native[key]):
            native[key] = f
    signature = digest([VERSION, tuple(latest or ()), sorted((f.doc, f.artifact, f.source, f.metadata) for f in active),
                        sorted((c, q, f.id, f.accession_number, f.filing_date, f.updated_at)
                               for (c, q), f in native.items())])
    return signature, active, native


def counters(db):
    # A cheap invalidation signal, never used to qualify a new package on its own.
    names = ["institutional_positions", "institutional_filings", "direct_feed_publications",
             "direct_feed_documents", "direct_13f_queue", "feed_source_controls"]
    rows = db.execute(text("""
        select s.relname, s.relid, s.n_tup_ins, s.n_tup_upd, s.n_tup_del,
               x.n_tup_ins, x.n_tup_upd, x.n_tup_del,
               (select stats_reset from pg_stat_database where datname=current_database())
        from pg_stat_user_tables s join pg_stat_xact_user_tables x using(relid)
        where s.relname=any(:names) and pg_table_is_visible(s.relid)
    """), {"names": names}).all()
    values = {row[0]: digest(tuple(row)) for row in rows}
    if set(values) != set(names):
        raise ValueError("Incomplete quarterly report guard")
    return values


def published(db, year, quarter, include_details):
    if not (include_details and year in (None, 2026) and quarter in (None, 3)):
        return None
    report = verified_report(db)
    from app.services.institutional_fixed import for_page
    return for_page(report["payload"]) if report else None


def verified_report(db):
    global _verified
    pin = os.getenv(PIN)
    if not pin:
        return None
    if len(pin) != 64 or any(c not in "0123456789abcdef" for c in pin):
        return None
    try:
        cat = snapshot.enabled()
        if not cat:
            return None
        path = Path(os.getenv("WALNUT_13F_DASHBOARD_DIR", "/opt/walnut/dashboard")) / (pin + ".json")
        if path.is_symlink() or path.stat().st_size > 8_000_000:
            return None
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != pin:
            return None
        report = _load_pinned(raw)
        if not report:
            return None
        state = counters(db)
        if report["positions_version"] != state["institutional_positions"]:
            return None
        key = (pin, cat.identity, digest(state))
        with _lock:
            if not _verified or _verified[0] != key or time.monotonic() >= _verified[1]:
                # Keep the exact prior report available through a staged import and
                # rollback. Changes to any earlier receipt or native filing still invalidate it.
                if pin == PRE_EXPANSION and getattr(cat, "expanded_docs", None):
                    signature = inventory(db, cat, before_expansion=True)[0]
                else:
                    signature = inventory(db, cat)[0]
                if signature != report["inventory"]:
                    _verified = None
                    return None
                _verified = (key, time.monotonic() + 300)
        return report
    except (ValueError, KeyError, OSError, TypeError):
        logging.getLogger(__name__).warning("Quarterly report unavailable, using baseline")
        return None


@lru_cache(maxsize=1)
def _load_pinned(raw):
    report = json.loads(raw)
    if report["schema"] != VERSION or report["payload"]["status"] != "ok":
        return None
    return report
