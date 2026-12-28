"""Bounded dated research for cache-only public renders between worker refreshes."""
import json
from dataclasses import dataclass
import re
from datetime import date, datetime, timedelta, timezone


MAX_AGE = timedelta(hours=24)
# SEC Form 4, instruction 8. These codes can corroborate issuer identity
# only. P/S remain on the market path and V/K alone are not a transaction.
_ISSUER_ONLY_CODES = frozenset("ADFIMCEHOXGLWZJU")


def prepared_snapshot(row, *, symbol: str, now: datetime) -> dict | None:
    if row is None or row.symbol != symbol or row.user_segment != "canonical":
        return None
    generated = row.generated_at
    if not isinstance(generated, datetime):
        return None
    if generated.tzinfo is None:
        generated = generated.replace(tzinfo=timezone.utc)
    if not timedelta(0) <= now - generated <= MAX_AGE:
        return None
    try:
        payload = json.loads(row.payload_json)
    except (ValueError, TypeError):
        return None
    if not isinstance(payload, dict) or payload.get("symbol") != symbol:
        return None
    # The caller still validates the current score contract and applies the
    # anonymous entitlement projection. Never refresh source or score dates.
    return payload


@dataclass
class PublicTickerLookup:
    """Evidence for one anonymous lookup. False by default on errors or invalid rows."""
    absent_bundle_key: str | None = None
    absent_disclosure: bool = False


class AmbiguousPublicInstrument(Exception):
    """The same historical disclosure is attributed to incompatible asset classes."""


def _conflicting_instruments(rows, symbol: str) -> bool:
    # Never infer an equity profile from a bond identifier. Only flag a
    # positively matched conflict, never an empty cache or incomplete proof.
    classes = {}
    for row in rows:
        try:
            item = json.loads(row.payload_json)
            url = item["document_url"]
            if (item["symbol"] != symbol or item["source"] != "senate_fmp"
                    or not re.fullmatch(r"https://efdsearch[.]senate[.]gov/search/view/ptr/"
                                        r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/", url)):
                continue
            filing_id, name = item["filing_id"], item["security_name"]
            if type(filing_id) is not int or filing_id <= 0 or not isinstance(name, str) or not name.strip():
                continue
            identity = (url, filing_id, date.fromisoformat(item["trade_date"]), name)
            classes.setdefault(identity, set()).add(item["asset_class"])
        except (KeyError, TypeError, ValueError):
            continue
    return any({"Corporate Bond", "equity"} <= group for group in classes.values())


def _issuer_archive_matches(p, proof, url, accession, cik, code):
    root = "https://www.sec.gov/Archives/edgar/data/"
    if code == "J" and url == f"{root}{int(cik)}/{accession}.txt":
        return True
    # EDGAR can index a Form 4 under the reporting owner instead of the
    # issuer. Require an exact filing path and the published row's own CIK.
    # Intraday issuer submissions use an additional compact accession
    # directory. Verify both copies of the accession and the issuer path.
    nested = f"{root}{int(cik)}/{accession.replace('-', '')}/{accession}.txt"
    owner = p.get("reporting_owner_cik")
    return (isinstance(code, str) and code in _ISSUER_ONLY_CODES and proof.get("feed") == "sec_form4"
            and isinstance(owner, str) and re.fullmatch(r"[0-9]{1,10}", owner) is not None
            and int(owner) > 0 and url in (
                f"{root}{int(owner)}/{accession}.txt", f"{root}{int(cik)}/{accession}.txt", nested))


def disclosed_issuer_page(db, symbol: str, now: datetime, *, lookup: PublicTickerLookup | None = None) -> dict | None:
    """Read bounded published evidence. Only verified SEC filings can supply a page."""

    from sqlalchemy import and_, or_, select

    from app.models import Event
    from app.services.event_activity_filters import insider_visibility_clause

    if not re.fullmatch(r"[A-Z0-9][A-Z0-9.-]{0,11}", symbol):
        return None
    # ix_events_symbol_ts. Bound the selection before applying visibility rules.
    window = (Event.symbol == symbol, Event.ts >= now - timedelta(days=365), Event.ts <= now)
    direct = and_(Event.event_type == "insider_trade", Event.source == "sec_edgar",
                  Event.parser_version == "direct_sec_publication_v1")
    recent = (
        select(Event.id)
        .where(*window)
        .order_by(Event.ts.desc())
        .limit(12)
        .subquery()
    )
    rows = db.execute(
        select(Event.ts, Event.source_filing_id, Event.source_document_url, Event.payload_json,
               insider_visibility_clause().label("visible"), Event.trade_type, Event.event_type, Event.transaction_type)
        .join(recent, recent.c.id == Event.id)
        .where(Event.symbol == symbol, or_(
            direct,
            and_(Event.event_type == "congress_trade", Event.source == "senate_fmp"),
        ))
        .order_by(Event.ts.desc(), Event.id.desc())
    ).all()
    disclosures = [row for row in rows if row.event_type == "insider_trade"]
    if not disclosures:
        # Newer unrelated events can hide a Form 4 beyond the 12-row
        # payload window. Confirm absence only across a complete year
        # window, reading 16 flags plus one overflow marker at most.
        if lookup is not None:
            flags = db.scalars(
                select(direct).where(*window).order_by(Event.ts.desc()).limit(17)
            ).all()
            if len(flags) == 17 or any(flags):
                return None
        if _conflicting_instruments(rows, symbol):
            raise AmbiguousPublicInstrument
        if lookup is not None:
            lookup.absent_disclosure = True
        return None
    rows = disclosures
    # Preserve the market disclosure path. With no visible trade, a verified
    # Form 4 can establish historical issuer identity only.
    visible = [row for row in rows if row.visible]
    issuer_only = not visible
    rows = visible or rows
    identities = set()
    for index, (stamp, source_id, url, raw, _, trade_type, _, transaction_type) in enumerate(rows):
        try:
            p = json.loads(raw)
            proof = p["sec_verification"]
            filed = date.fromisoformat(p["filing_date"])
            cik = p["issuer_cik"]
            name = p["issuer_name"].strip()
            accession = proof["accession"]
            if (not name or len(name) > 200 or not name.isprintable() or name.upper() == symbol
                    or not re.fullmatch(r"[0-9]{1,10}", cik) or not int(cik)
                    or p["symbol"] != symbol or p["ticker_normalized"] != symbol
                    or p["is_market_trade"] is not bool(visible) or p["normalized_hash"] != source_id
                    or not re.fullmatch(r"[a-f0-9]{64}", source_id)
                    or not re.fullmatch(r"[a-f0-9]{64}", proof["sha256"])
                    or not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", accession)
                    or not url.startswith("https://www.sec.gov/Archives/edgar/data/")
                    or proof["url"] != url or not ("/" + accession.replace("-", "") + "/" in url
                                                        or url.endswith("/" + accession + ".txt"))
                    or not now.date() - timedelta(days=365) <= filed <= stamp.date()):
                return None
            if issuer_only and (
                trade_type is not None
                or (transaction_type != p.get("transaction_code")
                    and not (transaction_type is None and p.get("transaction_code") in ("A", "J")))
                or not _issuer_archive_matches(p, proof, url, accession, cik, p.get("transaction_code"))
            ):
                return None
            identities.add((int(cik), name.casefold()))
            if len(identities) != 1:
                return None
            if index == 0:
                company, filing_day, filing_id = name, filed, accession
        except (AttributeError, KeyError, ValueError, TypeError):
            return None
    observed = rows[0][0]
    if observed.tzinfo is None:
        observed = observed.replace(tzinfo=timezone.utc)
    if issuer_only:
        heading = "Issuer identified in an SEC filing"
        body = (f"An SEC Form 4 filed on {filing_day} identified {company} under the symbol "
                f"{symbol}. SEC accession {filing_id}. This historical record does not confirm a current listing.")
    else:
        heading = "SEC Form 4 disclosure"
        body = f"An insider transaction involving {company} was disclosed on Form 4 filed {filing_day}. SEC accession {filing_id}."
    return {
        "entity_type": "ticker", "entity_key": symbol, "indexable": True,
        "canonical_path": f"/ticker/{symbol}", "data_as_of": observed.isoformat(),
        "title": f"{symbol} public filing | Walnut Markets",
        "meta_description": f"Published SEC Form 4 disclosure for {symbol}.",
        "payload": {"symbol": symbol, "company_name": company, "sections": [{
            "heading": heading, "body": body,
        }]},
    }
