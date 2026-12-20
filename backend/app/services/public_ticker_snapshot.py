"""Bounded dated research for cache-only public renders between worker refreshes."""
import json
from datetime import datetime, timedelta, timezone


MAX_AGE = timedelta(hours=24)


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


def disclosed_issuer_page(db, symbol: str, now: datetime) -> dict | None:
    """Read only a bounded set of already published, public SEC disclosures."""
    import re
    from datetime import date

    from sqlalchemy import select

    from app.models import Event
    from app.services.event_activity_filters import insider_visibility_clause

    if not re.fullmatch(r"[A-Z0-9][A-Z0-9.-]{0,11}", symbol):
        return None
    # ix_events_symbol_ts. Bound the selection before applying visibility rules.
    recent = (
        select(Event.id)
        .where(Event.symbol == symbol, Event.ts >= now - timedelta(days=365), Event.ts <= now)
        .order_by(Event.ts.desc())
        .limit(12)
        .subquery()
    )
    rows = db.execute(
        select(Event.ts, Event.source_filing_id, Event.source_document_url, Event.payload_json,
               insider_visibility_clause().label("visible"), Event.trade_type)
        .join(recent, recent.c.id == Event.id)
        .where(Event.symbol == symbol, Event.event_type == "insider_trade",
               Event.source == "sec_edgar", Event.parser_version == "direct_sec_publication_v1")
        .order_by(Event.ts.desc(), Event.id.desc())
    ).all()
    if not rows:
        return None
    # Preserve the market disclosure path. With no visible trade, a verified
    # Form 4 can establish historical issuer identity only.
    visible = [row for row in rows if row.visible]
    issuer_only = not visible
    rows = visible or rows
    identities = set()
    for index, (stamp, source_id, url, raw, _, trade_type) in enumerate(rows):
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
                trade_type is not None or p.get("transaction_code") != "J"
                or url != f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession}.txt"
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
