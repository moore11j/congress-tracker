"""Bounded PostgreSQL maintenance for already published ticker profiles."""
from datetime import datetime, timezone

from sqlalchemy import select, text

from app.models import SeoEntitySnapshot
from app.services.seo_snapshots import normalize_snapshot_key, refresh_ticker_seo_snapshot

# Rank recent activity, overdue profiles and a rotating sample BEFORE any
# price or disclosure lookup. At most 210 distinct published ticker keys.
CANDIDATES = """
WITH inventory AS MATERIALIZED (
    SELECT entity_key, generated_at FROM seo_entity_snapshots
    WHERE entity_type='ticker' AND indexable IS TRUE
), recent AS MATERIALIZED (
    SELECT symbol FROM events WHERE ts <= CURRENT_TIMESTAMP ORDER BY ts DESC LIMIT 500
), activity AS (
    SELECT upper(symbol) AS symbol, count(*) AS hits FROM recent
    WHERE symbol IS NOT NULL GROUP BY upper(symbol)
), pool AS MATERIALIZED (
    (SELECT i.entity_key FROM inventory i JOIN activity a ON a.symbol=i.entity_key
     ORDER BY a.hits DESC, i.entity_key LIMIT 60)
    UNION
    (SELECT entity_key FROM inventory ORDER BY generated_at, entity_key LIMIT 100)
    UNION
    (SELECT entity_key FROM inventory
     ORDER BY md5(entity_key || CURRENT_DATE::text), entity_key LIMIT 50)
)
SELECT s.entity_key, s.generated_at, p.updated_at, coalesce(a.hits, 0),
       CASE WHEN p.updated_at <= s.generated_at THEN (
           SELECT max(ev.ts) FROM events ev
           WHERE ev.symbol=s.entity_key AND ev.event_type IN ('congress_trade','insider_trade')
             AND ev.ts>s.generated_at AND ev.ts<=CURRENT_TIMESTAMP
       ) END AS disclosure_at, s.entity_key AS event_symbol
FROM pool
JOIN inventory s USING (entity_key)
JOIN ticker_meta t ON upper(t.symbol)=s.entity_key
LEFT JOIN activity a ON a.symbol=s.entity_key
JOIN LATERAL (
    SELECT updated_at, date, close FROM price_cache p
    WHERE upper(p.symbol)=s.entity_key
    ORDER BY p.date DESC LIMIT 1
) p ON true
WHERE p.date <= to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC','YYYY-MM-DD')
  AND p.date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
  AND p.close > 0 AND p.close < 'Infinity'::float8
  AND t.company_name IS NOT NULL AND trim(t.company_name)<>''
LIMIT 5001
"""


def grouped(rows):
    """Reject ambiguous metadata instead of applying the same ticker twice."""
    if len(rows) > 5000:
        raise ValueError("inventory too large, skip rather than truncate")
    collapsed = {}
    seen = set()
    for symbol, generated, price, activity, disclosure, source in rows:
        if (symbol, source) in seen or (source and source.upper() != symbol):
            raise ValueError("ambiguous metadata, skip rather than double count")
        seen.add((symbol, source))
        prev = collapsed.get(symbol)
        if prev:
            if prev[1:3] != (generated, price):
                raise ValueError("conflicting snapshot identity")
            activity += prev[3]
            disclosure = max((t for t in (prev[4], disclosure) if t), default=None)
        collapsed[symbol] = (symbol, generated, price, activity, disclosure)
    return list(collapsed.values())


def choose(rows, now, cap=125):
    """Reserve 40 percent for active symbols, then serve oldest changed profiles."""
    if len(rows) > 5000 or len({row[0] for row in rows}) != len(rows):
        raise ValueError("ambiguous or oversized snapshot inventory")
    if not 1 <= cap <= 125:
        raise ValueError("invalid cap")
    eligible = [
        (key, generated, price, activity)
        for key, generated, price, activity, disclosure in rows
        if generated and price and price <= now
        and (generated < price or (disclosure and generated < disclosure <= now))
    ]
    busy = sorted(eligible, key=lambda row: (-row[3], -row[2].timestamp(), row[0]))
    priority = [row for row in busy if row[3] > 0][:max(1, cap * 2 // 5)]
    tail = sorted(busy[len(priority):], key=lambda row: (row[1], -row[3], row[0]))
    return [row[0] for row in (priority + tail)[:cap]]


def guard(db):
    # Local to this transaction. Never change limits on pooled customer sessions.
    db.execute(text("""
        SELECT set_config('statement_timeout', '1500ms', true),
               set_config('lock_timeout', '150ms', true),
               set_config('max_parallel_workers_per_gather', '0', true)
    """))
    busy = db.scalar(text("""
        SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory'
                       AND classid=0 AND objid=84193690 AND granted)
            OR EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                       AND wait_event_type='Lock')
            OR (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                AND state='active' AND pid<>pg_backend_pid()) >= 3
    """))
    if busy:
        raise RuntimeError("defer ticker maintenance while database is busy")


def select_existing(db, cap):
    guard(db)
    rows = grouped(db.execute(text(CANDIDATES)).all())
    keys = choose(rows, datetime.now(timezone.utc), cap)
    generated = {row[0]: row[1] for row in rows}
    if any(not key or normalize_snapshot_key("ticker", key) != key for key in keys):
        raise ValueError("invalid published symbol")
    return [(key, generated[key]) for key in keys]


def refresh_existing(db, key, generated):
    guard(db)
    # Never publish a new key or overwrite another job's newer version.
    current = db.scalar(select(SeoEntitySnapshot).where(
        SeoEntitySnapshot.entity_type == "ticker",
        SeoEntitySnapshot.entity_key == key,
        SeoEntitySnapshot.generated_at == generated,
        SeoEntitySnapshot.indexable.is_(True),
    ).with_for_update(skip_locked=True))
    if current is None:
        return False
    old_as_of = current.data_as_of
    result = refresh_ticker_seo_snapshot(db, key)
    payload = result["payload"]
    if (not result["indexable"] or result["canonical_path"] != "/ticker/" + key
            or payload.get("symbol") != key or not payload.get("price_date")
            or payload["price_date"] > datetime.now(timezone.utc).date().isoformat()
            or not payload.get("price") or payload["price"] <= 0
            or (old_as_of and (not current.data_as_of or current.data_as_of < old_as_of))):
        raise ValueError("invalid ticker refresh or date regression")
    return True
