from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timezone
from itertools import product
from typing import Any, Literal

from sqlalchemy import desc, func, select, text
from sqlalchemy.orm import Session

from app.services.public_ticker_snapshot import PublicTickerLookup

from app.models import (
    Event,
    InsiderTransaction,
    InsiderTransactionNormalized,
    Member,
    PriceCache,
    SeoEntitySnapshot,
    TickerMeta,
    Transaction,
)

SeoEntityType = Literal["ticker", "member", "insider"]
SEO_SNAPSHOT_SCHEMA_VERSION = 1
SEO_BATCH_MAX_LIMIT = 250


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _json_dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def _content_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(_json_dumps(payload).encode("utf-8")).hexdigest()


def _clean_text(value: object | None) -> str | None:
    text = str(value or "").strip()
    return text or None


def _public_meta_description(value: object | None) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    replacements = (
        (re.compile(r"\busing\s+stored\s+market\s+data,\s*", re.IGNORECASE), "using "),
        (re.compile(r"\bstored\s+Form\s+4\s+insider\s+trading\s+activity\b", re.IGNORECASE), "Form 4 insider trading activity"),
        (re.compile(r"\bstored\s+congressional\s+disclosure\s+activity\b", re.IGNORECASE), "congressional disclosure activity"),
        (re.compile(r"\bstored\s+disclosure\s+activity\b", re.IGNORECASE), "disclosure activity"),
        (re.compile(r"\bstored\s+market\s+data\b", re.IGNORECASE), "market data"),
    )
    for pattern, replacement in replacements:
        text = pattern.sub(replacement, text)
    return text


def _iso(value: datetime | date | None) -> str | None:
    if value is None:
        return None
    return value.isoformat()


def _cap_data_as_of(value: datetime | None, generated_at: datetime) -> datetime | None:
    if value is None:
        return None
    comparable = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return min(comparable, generated_at)


def _normalize_symbol(symbol: str) -> str:
    return re.sub(r"[^A-Z0-9.\-]", "", (symbol or "").strip().upper())


def _normalize_cik(value: str) -> str:
    digits = re.sub(r"\D+", "", value or "")
    return digits.zfill(10) if digits else ""


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", (value or "").strip().lower()).strip("-")
    return slug or "unknown"


def _member_slugify(value: str) -> str:
    """Match the underscore-based canonical member URLs used by the frontend."""
    cleaned = re.sub(r"\s+", " ", (value or "").strip()).upper()
    cleaned = re.sub(r"[^A-Z0-9 ]", "", cleaned)
    return cleaned.replace(" ", "_") or "UNKNOWN"


def _member_name(member: Member) -> str:
    return " ".join(part for part in [member.first_name, member.last_name] if _clean_text(part)).strip() or member.bioguide_id


def _display_insider_name(value: str) -> str:
    """Match the human-readable identity used by the existing Insider page."""
    normalized = value.strip()
    if normalized.upper() == "COOK TIMOTHY D":
        return "Tim Cook"
    if normalized != normalized.upper():
        return normalized
    parts = normalized.title().split()
    if len(parts) == 3 and len(parts[2].replace(".", "")) == 1:
        return f"{parts[1]} {parts[2].replace('.', '')} {parts[0]}"
    if len(parts) == 2:
        return f"{parts[1]} {parts[0]}"
    return " ".join(parts)


def _clamped_batch_limit(limit: int) -> int:
    return max(1, min(int(limit or 1), SEO_BATCH_MAX_LIMIT))


def get_seo_snapshot(
    db: Session, entity_type: SeoEntityType, entity_key: str, *,
    allow_disclosure: bool = False, lookup: PublicTickerLookup | None = None,
) -> dict[str, Any] | None:
    normalized_key = normalize_snapshot_key(entity_type, entity_key)
    if not normalized_key:
        return None
    row = db.execute(
        select(SeoEntitySnapshot).where(
            SeoEntitySnapshot.entity_type == entity_type,
            SeoEntitySnapshot.entity_key == normalized_key,
        )
    ).scalar_one_or_none()
    if row is None:
        if allow_disclosure and entity_type == "ticker" and normalized_key == entity_key:
            from app.services.public_ticker_snapshot import disclosed_issuer_page
            return disclosed_issuer_page(db, normalized_key, _now(), lookup=lookup)
        return None
    return seo_snapshot_row_payload(row)


def list_indexable_seo_snapshots(db: Session, entity_type: SeoEntityType, *, limit: int = 50000) -> list[dict[str, Any]]:
    rows = db.execute(
        select(SeoEntitySnapshot)
        .where(
            SeoEntitySnapshot.entity_type == entity_type,
            SeoEntitySnapshot.indexable.is_(True),
        )
        .order_by(desc(SeoEntitySnapshot.updated_at), SeoEntitySnapshot.entity_key)
        .limit(max(1, min(limit, 50000)))
    ).scalars().all()
    return [seo_snapshot_row_payload(row) for row in rows]


def list_seo_snapshot_batch_candidates(
    db: Session,
    entity_type: SeoEntityType,
    *,
    limit: int,
    include_existing: bool = False,
) -> list[str]:
    capped_limit = _clamped_batch_limit(limit)
    if entity_type == "ticker":
        return _ticker_batch_candidates(db, capped_limit, include_existing=include_existing)
    if entity_type == "member":
        return _member_batch_candidates(db, capped_limit, include_existing=include_existing)
    if entity_type == "insider":
        return _insider_batch_candidates(db, capped_limit, include_existing=include_existing)
    raise ValueError(f"Unsupported entity type: {entity_type}")


def seo_snapshot_row_payload(row: SeoEntitySnapshot) -> dict[str, Any]:
    try:
        payload = json.loads(row.payload_json or "{}")
    except json.JSONDecodeError:
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    return {
        "entity_type": row.entity_type,
        "entity_key": row.entity_key,
        "canonical_path": row.canonical_path,
        "title": row.title,
        "meta_description": _public_meta_description(row.meta_description),
        "indexable": bool(row.indexable),
        "payload": payload,
        "content_hash": row.content_hash,
        "schema_version": row.schema_version,
        "data_as_of": _iso(row.data_as_of),
        "generated_at": _iso(row.generated_at),
        "updated_at": _iso(row.updated_at),
    }


def normalize_snapshot_key(entity_type: SeoEntityType, entity_key: str) -> str:
    if entity_type == "ticker":
        return _normalize_symbol(entity_key)
    if entity_type == "insider":
        return _normalize_cik(entity_key)
    return _member_slugify(entity_key.replace("_", " "))


def _existing_snapshot_keys(db: Session, entity_type: SeoEntityType) -> set[str]:
    rows = db.execute(
        select(SeoEntitySnapshot.entity_key).where(SeoEntitySnapshot.entity_type == entity_type)
    ).scalars().all()
    return {row for row in rows if row}


def _ticker_batch_candidates(db: Session, limit: int, *, include_existing: bool) -> list[str]:
    existing = set() if include_existing else _existing_snapshot_keys(db, "ticker")
    price_symbol = func.upper(PriceCache.symbol).label("symbol")
    event_symbol = func.upper(func.coalesce(Event.symbol, "")).label("symbol")
    latest_price = (
        select(
            price_symbol,
            func.max(PriceCache.updated_at).label("latest_price_at"),
        )
        .group_by(price_symbol)
        .subquery()
    )
    event_counts = (
        select(
            event_symbol,
            func.count(Event.id).label("event_count"),
            func.max(Event.ts).filter(
                Event.event_type.not_in(("congress_trade", "insider_trade"))
            ).label("latest_other"),
            func.max(Event.ts).filter(
                Event.event_type.in_(("congress_trade", "insider_trade"))
            ).label("latest_disclosure"),
        )
        .where(Event.symbol.is_not(None))
        .group_by(event_symbol)
        .subquery()
    )
    ticker_symbol = func.upper(TickerMeta.symbol)
    event_count = func.coalesce(event_counts.c.event_count, 0)
    # A disclosure-only page needs real content in the snapshot's latest
    # twelve events. Require a dated disclosure at the head of that list.
    eligible = latest_price.c.symbol.is_not(None)
    if not include_existing:
        eligible = eligible | (
            (event_counts.c.latest_disclosure <= _now())
            & (event_counts.c.latest_other.is_(None)
               | (event_counts.c.latest_disclosure > event_counts.c.latest_other))
        )
    rows = db.execute(
        select(TickerMeta.symbol)
        .outerjoin(latest_price, latest_price.c.symbol == ticker_symbol)
        .outerjoin(event_counts, event_counts.c.symbol == ticker_symbol)
        .where(eligible, TickerMeta.company_name.is_not(None))
        .where(func.trim(TickerMeta.company_name) != "")
        .where(ticker_symbol.not_in(existing) if existing else True)
        .order_by(desc(event_count), desc(latest_price.c.latest_price_at).nulls_last(), TickerMeta.symbol)
        .limit(limit * 4)
    ).all()
    candidates: list[str] = []
    for row in rows:
        key = _normalize_symbol(row.symbol)
        if not key or key in existing or key in candidates:
            continue
        candidates.append(key)
        if len(candidates) >= limit:
            break
    return candidates


def _member_batch_candidates(db: Session, limit: int, *, include_existing: bool) -> list[str]:
    existing = set() if include_existing else _existing_snapshot_keys(db, "member")
    existing_ids = set()
    if not include_existing:
        for raw in db.scalars(select(SeoEntitySnapshot.payload_json).where(SeoEntitySnapshot.entity_type == "member")):
            payload = _member_identity(raw)
            if payload:
                existing_ids.add(payload[0])
    rows = db.execute(
        select(
            Member,
            func.count(Transaction.id).label("trade_count"),
            func.max(Transaction.report_date).label("latest_report_date"),
        )
        .join(Transaction, Transaction.member_id == Member.id)
        .group_by(Member.id)
        .having(func.count(Transaction.id) > 0)
        .order_by(desc("latest_report_date"), desc("trade_count"), Member.last_name, Member.first_name)
        .limit(limit * 4)
    ).all()
    candidates: list[str] = []
    for member, _trade_count, _latest_report_date in rows:
        if member.bioguide_id in existing_ids:
            continue
        key = _member_slugify(_member_name(member))
        if not key or key in existing or key in candidates:
            continue
        candidates.append(key)
        if len(candidates) >= limit:
            break
    return candidates


def _insider_batch_candidates(db: Session, limit: int, *, include_existing: bool) -> list[str]:
    existing = set() if include_existing else _existing_snapshot_keys(db, "insider")
    rows = db.execute(
        select(
            InsiderTransactionNormalized.reporting_owner_cik,
            InsiderTransactionNormalized.reporting_owner_name,
            func.count(InsiderTransactionNormalized.id).label("filing_count"),
            func.max(InsiderTransactionNormalized.filing_date).label("latest_filing_date"),
        )
        .where(
            InsiderTransactionNormalized.reporting_owner_cik.is_not(None),
            InsiderTransactionNormalized.reporting_owner_name.is_not(None),
            InsiderTransactionNormalized.is_duplicate.is_(False),
        )
        .group_by(
            InsiderTransactionNormalized.reporting_owner_cik,
            InsiderTransactionNormalized.reporting_owner_name,
        )
        .having(func.count(InsiderTransactionNormalized.id) > 0)
        .order_by(desc("latest_filing_date"), desc("filing_count"), InsiderTransactionNormalized.reporting_owner_name)
        .limit(limit * 4)
    ).all()
    candidates: list[str] = []
    for reporting_cik, reporting_owner_name, _filing_count, _latest_filing_date in rows:
        key = _normalize_cik(reporting_cik or "")
        if not key or not _clean_text(reporting_owner_name) or key in existing or key in candidates:
            continue
        candidates.append(key)
        if len(candidates) >= limit:
            break
    return candidates


def _upsert_snapshot(
    db: Session,
    *,
    entity_type: SeoEntityType,
    entity_key: str,
    canonical_path: str,
    title: str,
    meta_description: str,
    indexable: bool,
    payload: dict[str, Any],
    data_as_of: datetime | None,
) -> dict[str, Any]:
    now = _now()
    normalized_key = normalize_snapshot_key(entity_type, entity_key)
    row = db.execute(
        select(SeoEntitySnapshot).where(
            SeoEntitySnapshot.entity_type == entity_type,
            SeoEntitySnapshot.entity_key == normalized_key,
        )
    ).scalar_one_or_none()
    if row is None:
        row = SeoEntitySnapshot(
            entity_type=entity_type,
            entity_key=normalized_key,
            canonical_path=canonical_path,
            title=title,
            meta_description=meta_description,
            indexable=indexable,
            payload_json="{}",
            generated_at=now,
        )
        db.add(row)
    return _write_snapshot(db, row, canonical_path=canonical_path, title=title, meta_description=meta_description,
                           indexable=indexable, payload=payload, data_as_of=data_as_of, now=now)


def _write_snapshot(db: Session, row: SeoEntitySnapshot, *, canonical_path: str, title: str,
                    meta_description: str, indexable: bool, payload: dict[str, Any],
                    data_as_of: datetime | None, now: datetime) -> dict[str, Any]:
    row.canonical_path = canonical_path
    row.title = title
    row.meta_description = meta_description
    row.indexable = indexable
    row.payload_json = _json_dumps(payload)
    row.content_hash = _content_hash(payload)
    row.schema_version = SEO_SNAPSHOT_SCHEMA_VERSION
    row.data_as_of = _cap_data_as_of(data_as_of, now)
    row.generated_at = now
    row.updated_at = now
    db.flush()
    return seo_snapshot_row_payload(row)


def _ticker_event_evidence(db: Session, symbol: str):
    """Read only the two fields used in ticker snapshots.

    The global timestamp index can walk the whole event history for sparse
    symbols. Use the existing (symbol, ts) index for each ASCII case spelling.
    The global top twelve must be in the union of the per-spelling top twelve.
    Bound spelling expansion for longer identifiers.
    """
    if db.get_bind().dialect.name != "postgresql":
        return db.execute(
            select(Event.event_type, Event.ts)
            .where(func.upper(Event.symbol) == symbol)
            .order_by(desc(Event.ts), desc(Event.id))
            .limit(12)
        ).all()
    if sum(ch.isalpha() for ch in symbol) > 6:
        return db.execute(text("""
            SELECT event_type, ts FROM (
                WITH matches AS MATERIALIZED (
                    SELECT event_type, ts, id FROM events WHERE upper(symbol) = :symbol
                )
                SELECT event_type, ts FROM matches ORDER BY ts DESC, id DESC LIMIT 12
            ) AS latest
        """), {"symbol": symbol}).all()
    forms = [(ch, ch.lower()) if ch.isalpha() else (ch,) for ch in symbol]
    spellings = ["".join(chars) for chars in product(*forms)]
    return db.execute(text("""
        SELECT e.event_type, e.ts
        FROM unnest(CAST(:spellings AS text[])) AS names(symbol)
        CROSS JOIN LATERAL (
            SELECT event_type, ts, id FROM events
            WHERE symbol = names.symbol
            ORDER BY ts DESC, id DESC LIMIT 12
        ) e
        ORDER BY e.ts DESC, e.id DESC LIMIT 12
    """), {"spellings": spellings}).all()


def refresh_ticker_seo_snapshot(db: Session, symbol: str) -> dict[str, Any]:
    normalized = _normalize_symbol(symbol)
    if not normalized:
        raise ValueError("symbol is required")

    meta = db.execute(select(TickerMeta).where(func.upper(TickerMeta.symbol) == normalized)).scalar_one_or_none()
    latest_price = db.execute(
        select(PriceCache)
        .where(func.upper(PriceCache.symbol) == normalized)
        .order_by(desc(PriceCache.date))
        .limit(1)
    ).scalar_one_or_none()
    recent_events = _ticker_event_evidence(db, normalized)

    congress_count = sum(1 for event in recent_events if event.event_type == "congress_trade")
    insider_count = sum(1 for event in recent_events if event.event_type == "insider_trade")
    company_name = _clean_text(getattr(meta, "company_name", None)) or normalized
    data_dates = [
        value
        for value in [
            latest_price.updated_at if latest_price else None,
            max((event.ts for event in recent_events if event.ts), default=None),
        ]
        if value is not None
    ]
    data_as_of = max(data_dates) if data_dates else None
    sections = [
        {
            "heading": "Research Read",
            "body": f"{normalized} brings together public market data, disclosure activity, and Walnut context for a cleaner first pass on the stock.",
        }
    ]
    if latest_price:
        sections.append(
            {
                "heading": "Price / Volume",
                "body": f"Latest available close is {latest_price.close:g} for {latest_price.date}. Use the terminal for the full price, volume, and trend workflow.",
            }
        )
    if congress_count or insider_count:
        sections.append(
            {
                "heading": "Disclosure Activity",
                "body": f"Recent public activity includes {congress_count} Congress item(s) and {insider_count} insider item(s) for this ticker.",
            }
        )
    payload = {
        "symbol": normalized,
        "company_name": company_name,
        "exchange": _clean_text(getattr(meta, "exchange", None)),
        "sector": _clean_text(getattr(meta, "sector", None)),
        "industry": _clean_text(getattr(meta, "industry", None)),
        "price": latest_price.close if latest_price else None,
        "price_date": latest_price.date if latest_price else None,
        "sections": sections,
        "links": [
            {"label": "Compare NVDA vs MU", "href": "/compare/NVDA/MU"} if normalized == "NVDA" else None,
        ],
    }
    payload["links"] = [item for item in payload["links"] if item]
    indexable = bool(_clean_text(getattr(meta, "company_name", None)) and (latest_price or recent_events))
    return _upsert_snapshot(
        db,
        entity_type="ticker",
        entity_key=normalized,
        canonical_path=f"/ticker/{normalized}",
        title=f"{normalized} Stock Analysis & Research | Walnut Markets",
        meta_description=f"Research {normalized} with fundamentals, technicals, Congress trades, insider activity, institutional filings and Walnut's Confirmation Score.",
        indexable=indexable,
        payload=payload,
        data_as_of=data_as_of,
    )


def refresh_member_seo_snapshot(db: Session, slug_or_bioguide: str) -> dict[str, Any]:
    key = (slug_or_bioguide or "").strip()
    member = db.execute(select(Member).where(func.lower(Member.bioguide_id) == key.lower())).scalar_one_or_none()
    if member is None:
        slug = normalize_snapshot_key("member", key)
        members = db.execute(select(Member)).scalars().all()
        member = next((row for row in members if _member_slugify(_member_name(row)) == slug), None)
    if member is None:
        raise ValueError("member not found")

    recent_trades = db.execute(
        select(Transaction)
        .where(Transaction.member_id == member.id)
        .order_by(desc(Transaction.report_date), desc(Transaction.trade_date), desc(Transaction.id))
        .limit(12)
    ).scalars().all()
    return _store_member(db, member, recent_trades)


def _member_identity(raw: str) -> tuple[str, str] | None:
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    values = data.get("bioguide_id"), data.get("member_name")
    return values if all(isinstance(v, str) and v.strip() for v in values) else None


def maintain_members(db: Session, limit: int, dry_run: bool) -> list[str]:
    """Match legacy rows by stable identity, never by a lossy URL conversion."""
    if limit < 1:
        raise ValueError("invalid member batch size")
    if db.get_bind().dialect.name == "postgresql":
        db.execute(text("SET LOCAL statement_timeout = '2s'"))
        db.execute(text("SET LOCAL lock_timeout = '150ms'"))
        db.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
    rows = db.scalars(select(SeoEntitySnapshot).where(
        SeoEntitySnapshot.entity_type == "member").limit(2001)).all()
    if len(rows) > 2000:
        raise ValueError("member snapshot inventory exceeds limit")
    by_id: dict[str, list[SeoEntitySnapshot]] = {}
    for row in rows:
        identity = _member_identity(row.payload_json)
        if identity:
            by_id.setdefault(identity[0], []).append(row)
    if not by_id:
        return []
    # No member_id index on the disclosure table. Group once and fetch the
    # selected members' latest trades in one more scan, never one per member.
    latest = select(Transaction.member_id, func.max(Transaction.report_date).label("reported")).group_by(
        Transaction.member_id).subquery()
    candidates = db.execute(select(Member, latest.c.reported).join(
        latest, Member.id == latest.c.member_id).where(
        Member.bioguide_id.in_(by_id.keys()), latest.c.reported <= _now().date()
    ).order_by(latest.c.reported.desc(), Member.id)).all()
    selected = {}
    for member, reported in candidates:
        matches = by_id[member.bioguide_id]
        if len(matches) != 1:
            continue
        row = matches[0]
        if not row.indexable or _member_identity(row.payload_json) != (member.bioguide_id, _member_name(member)):
            continue
        if row.data_as_of and row.data_as_of.date() >= reported:
            continue
        selected[member.id] = (member, row, reported)
        if len(selected) >= min(12, limit):
            break
    keys = [row.entity_key for _, row, _ in selected.values()]
    if dry_run or not keys:
        return keys
    ranked = select(Transaction.id, func.row_number().over(
        partition_by=Transaction.member_id, order_by=(
            Transaction.report_date.desc(), Transaction.trade_date.desc(), Transaction.id.desc()
        )).label("pos")).where(Transaction.member_id.in_(selected.keys()),
                               Transaction.report_date.is_not(None)).subquery()
    trades: dict[int, list[Transaction]] = {k: [] for k in selected}
    for trade in db.scalars(select(Transaction).join(ranked, ranked.c.id == Transaction.id).where(
            ranked.c.pos <= 12).order_by(ranked.c.pos)):
        trades[trade.member_id].append(trade)
    # Lock only at the write boundary. A changed or removed record aborts the
    # entire small batch rather than inserting a replacement or reviving it.
    prior = {r.id: (r.entity_key, r.updated_at, r.payload_json, r.indexable, r.canonical_path)
             for _, r, _ in selected.values()}
    current = db.scalars(select(SeoEntitySnapshot).where(
        SeoEntitySnapshot.entity_type == "member", SeoEntitySnapshot.id.in_(prior.keys())
    ).order_by(SeoEntitySnapshot.id).with_for_update().execution_options(populate_existing=True)).all()
    if prior != {r.id: (r.entity_key, r.updated_at, r.payload_json, r.indexable, r.canonical_path) for r in current}:
        raise ValueError("member snapshot changed")
    for member, row, reported in selected.values():
        recent = trades[member.id]
        if not recent or recent[0].report_date != reported:
            raise ValueError("member disclosure changed")
        _store_member(db, member, recent, existing=row)
    return keys


def _store_member(db: Session, member: Member, recent_trades, *, existing=None) -> dict[str, Any]:
    member_name = _member_name(member)
    slug = _member_slugify(member_name)
    data_as_of_date = max((trade.report_date for trade in recent_trades if trade.report_date), default=None)
    data_as_of = datetime.combine(data_as_of_date, datetime.min.time(), tzinfo=timezone.utc) if data_as_of_date else None
    payload = {
        "member_name": member_name,
        "bioguide_id": member.bioguide_id,
        "chamber": member.chamber,
        "party": member.party,
        "state": member.state,
        "sections": [
            {
                "heading": "Congress Trading Context",
                "body": f"{member_name} has {len(recent_trades)} recent public disclosure item(s) available for review in Walnut.",
            }
        ],
        "recent_activity": [
            {
                "transaction_type": trade.transaction_type,
                "description": trade.description,
                "trade_date": _iso(trade.trade_date),
                "report_date": _iso(trade.report_date),
            }
            for trade in recent_trades[:6]
        ],
        "links": [],
    }
    fields = dict(
        title=f"{member_name} Stock Trades | Walnut Markets",
        meta_description=f"Research {member_name}'s disclosed stock trades, recent activity, traded tickers and public congressional profile in Walnut Markets.",
        indexable=bool(member.bioguide_id and (recent_trades or member_name)),
        payload=payload,
        data_as_of=data_as_of,
    )
    if existing is not None:
        return _write_snapshot(db, existing, canonical_path=existing.canonical_path, now=_now(), **fields)
    return _upsert_snapshot(db, entity_type="member", entity_key=slug, canonical_path=f"/member/{slug}", **fields)


def refresh_insider_seo_snapshot(db: Session, reporting_cik: str) -> dict[str, Any]:
    normalized_cik = _normalize_cik(reporting_cik)
    if not normalized_cik:
        raise ValueError("reporting_cik is required")
    rows = db.execute(
        select(InsiderTransactionNormalized)
        .where(func.replace(InsiderTransactionNormalized.reporting_owner_cik, "-", "") == normalized_cik)
        .order_by(desc(InsiderTransactionNormalized.filing_date), desc(InsiderTransactionNormalized.transaction_date))
        .limit(12)
    ).scalars().all()
    legacy_rows = []
    if not rows:
        legacy_rows = db.execute(
            select(InsiderTransaction)
            .where(func.replace(InsiderTransaction.reporting_cik, "-", "") == normalized_cik)
            .order_by(desc(InsiderTransaction.filing_date), desc(InsiderTransaction.transaction_date))
            .limit(12)
        ).scalars().all()

    candidate_rows: list[Any] = list(rows) or list(legacy_rows)
    issuer_counts: dict[str, tuple[int, date]] = {}
    for row in candidate_rows:
        candidate_symbol = _clean_text(getattr(row, "ticker_normalized", None) or getattr(row, "symbol", None))
        if not candidate_symbol:
            continue
        count, latest = issuer_counts.get(candidate_symbol, (0, date.min))
        filing_date = getattr(row, "filing_date", None) or getattr(row, "transaction_date", None) or date.min
        issuer_counts[candidate_symbol] = (count + 1, max(latest, filing_date))
    dominant_symbol = max(issuer_counts, key=lambda key: issuer_counts[key]) if issuer_counts else None
    working_rows = [
        row for row in candidate_rows
        if dominant_symbol is None or _clean_text(getattr(row, "ticker_normalized", None) or getattr(row, "symbol", None)) == dominant_symbol
    ]
    insider_name = next(
        (
            _clean_text(getattr(row, "reporting_owner_name", None) or getattr(row, "insider_name", None))
            for row in working_rows
            if _clean_text(getattr(row, "reporting_owner_name", None) or getattr(row, "insider_name", None))
        ),
        None,
    ) or "Insider"
    display_insider_name = _display_insider_name(insider_name)
    symbol = next(
        (
            _clean_text(getattr(row, "ticker_normalized", None) or getattr(row, "symbol", None))
            for row in working_rows
            if _clean_text(getattr(row, "ticker_normalized", None) or getattr(row, "symbol", None))
        ),
        None,
    )
    role = next(
        (
            _clean_text(getattr(row, "officer_title", None) or getattr(row, "role", None) or getattr(row, "position", None))
            for row in working_rows
            if _clean_text(getattr(row, "officer_title", None) or getattr(row, "role", None) or getattr(row, "position", None))
        ),
        None,
    )
    latest_date = max((getattr(row, "filing_date", None) for row in working_rows if getattr(row, "filing_date", None)), default=None)
    data_as_of = datetime.combine(latest_date, datetime.min.time(), tzinfo=timezone.utc) if latest_date else None
    slug = f"{_slugify(display_insider_name)}-{normalized_cik}"
    payload = {
        "insider_name": display_insider_name,
        "reporting_cik": normalized_cik,
        "primary_symbol": symbol,
        "primary_role": role,
        "sections": [
            {
                "heading": "Form 4 Activity",
                "body": f"{display_insider_name} has {len(working_rows)} recent public Form 4 item(s) available for review in Walnut.",
            }
        ],
        "recent_activity": [
            {
                "symbol": _clean_text(getattr(row, "ticker_normalized", None) or getattr(row, "symbol", None)),
                "transaction_type": _clean_text(getattr(row, "transaction_type", None) or getattr(row, "transaction_code", None)),
                "transaction_date": _iso(getattr(row, "transaction_date", None)),
                "filing_date": _iso(getattr(row, "filing_date", None)),
            }
            for row in working_rows[:6]
        ],
        "links": [{"label": f"{symbol} stock research", "href": f"/ticker/{symbol}"}] if symbol else [],
    }
    return _upsert_snapshot(
        db,
        entity_type="insider",
        entity_key=normalized_cik,
        canonical_path=f"/insider/{slug}",
        title=f"{display_insider_name} Insider Trades & Form 4 Activity | Walnut Markets",
        meta_description=f"Track {display_insider_name}'s disclosed insider transactions, Form 4 filings, buy/sell activity, and trading history with Walnut Markets.",
        indexable=bool(working_rows and display_insider_name != "Insider"),
        payload=payload,
        data_as_of=data_as_of,
    )


def refresh_seo_snapshot(db: Session, entity_type: SeoEntityType, entity_key: str) -> dict[str, Any]:
    if entity_type == "ticker":
        return refresh_ticker_seo_snapshot(db, entity_key)
    if entity_type == "member":
        return refresh_member_seo_snapshot(db, entity_key)
    if entity_type == "insider":
        return refresh_insider_seo_snapshot(db, entity_key)
    raise ValueError(f"Unsupported entity type: {entity_type}")
