from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app.db import SessionLocal
from app.models import SeoEntitySnapshot
from app.services.seo_snapshots import list_seo_snapshot_batch_candidates, refresh_seo_snapshot

logger = logging.getLogger(__name__)
ENTITY_TYPES = ("ticker", "member", "insider")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Refresh precomputed SEO snapshots from persisted Walnut data.")
    parser.add_argument("--entity-type", choices=[*ENTITY_TYPES, "all"], required=True)
    parser.add_argument("--entity-key", action="append", default=[], help="Symbol, member slug/Bioguide ID, or insider reporting CIK. Repeatable.")
    parser.add_argument("--batch", action="store_true", help="Select stored-data candidates automatically for the requested entity type.")
    parser.add_argument("--limit", type=int, default=25, help="Maximum candidates per entity type in batch mode. Capped by the service.")
    parser.add_argument("--include-existing", action="store_true", help="Allow batch mode to refresh snapshots that already exist.")
    parser.add_argument("--dry-run", action="store_true", help="Print selected candidates without writing snapshots.")
    return parser.parse_args()


def _requested_entity_types(entity_type: str) -> tuple[str, ...]:
    return ENTITY_TYPES if entity_type == "all" else (entity_type,)


def _expansion_paused(now: datetime | None = None) -> bool:
    raw = os.getenv("SEO_SNAPSHOT_PAUSE_START_UTC", "").strip()
    if not raw:
        return False
    start = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if start.tzinfo is None or start.utcoffset() != timedelta(0):
        raise ValueError("SEO_SNAPSHOT_PAUSE_START_UTC requires a UTC timestamp")
    current = now if now is not None else datetime.now(timezone.utc)
    return start <= current < start + timedelta(days=30)


def _selected_entity_keys(db, args: argparse.Namespace, entity_type: str) -> list[str]:
    if args.batch:
        # An explicit maintenance hold limits automated SEO expansion only.
        # An include-existing batch can otherwise select new profiles as well.
        hold = _expansion_paused()
        if hold and not args.include_existing:
            return []
        candidates = list_seo_snapshot_batch_candidates(
            db,
            entity_type,
            limit=args.limit,
            include_existing=args.include_existing,
        )
        if not hold or not candidates:
            return candidates
        published = set(db.scalars(select(SeoEntitySnapshot.entity_key).where(
            SeoEntitySnapshot.entity_type == entity_type,
            SeoEntitySnapshot.entity_key.in_(candidates),
            SeoEntitySnapshot.indexable.is_(True),
        )))
        return [key for key in candidates if key in published]
    if args.entity_type == "all":
        raise ValueError("--entity-type all requires --batch")
    return list(args.entity_key)


def _maintenance_limit(db, args, entity_type):
    if not (args.batch and args.include_existing and entity_type == "ticker"):
        return 0
    configured = int(os.getenv("SEO_TICKER_MAINTENANCE_LIMIT", "0"))
    if configured == 0 or db.get_bind().dialect.name != "postgresql":
        return 0
    if not 1 <= configured <= 125 or args.limit < 1:
        raise ValueError("invalid ticker maintenance limit")
    return min(configured, args.limit)


def _maintain_tickers(db, limit, dry_run):
    from app.services.ticker_maintenance import refresh_existing, select_existing

    started = time.monotonic()
    candidates = select_existing(db, limit)
    db.rollback()  # Release the selector transaction before rendering.
    keys = [key for key, _ in candidates]
    count = 0
    if not dry_run:
        for key, generated in candidates:
            if time.monotonic() - started >= 20:
                logger.warning("ticker_maintenance_time_budget reached refreshed=%s", count)
                break
            if refresh_existing(db, key, generated):
                db.commit()
                count += 1
            else:
                db.rollback()
    return keys, count


def main() -> int:
    args = _parse_args()
    refreshed = 0
    failed = 0
    selected: dict[str, list[str]] = {}
    if not args.batch and not args.entity_key:
        raise SystemExit("--entity-key is required unless --batch is set")
    with SessionLocal() as db:
        for entity_type in _requested_entity_types(args.entity_type):
            if args.batch and args.include_existing and entity_type == "member":
                from app.services.seo_snapshots import maintain_members

                try:
                    keys = maintain_members(db, args.limit, args.dry_run)
                    selected[entity_type] = keys
                    if not args.dry_run:
                        db.commit()
                        refreshed += len(keys)
                    else:
                        db.rollback()
                except Exception:
                    db.rollback()
                    logger.exception("member_maintenance_stopped")
                    return 1
                continue
            maintenance = _maintenance_limit(db, args, entity_type)
            if maintenance:
                try:
                    keys, count = _maintain_tickers(db, maintenance, args.dry_run)
                    selected[entity_type] = keys
                    refreshed += count
                except Exception:
                    db.rollback()
                    logger.exception("ticker_maintenance_stopped")
                    return 1
                continue
            entity_keys = _selected_entity_keys(db, args, entity_type)
            selected[entity_type] = entity_keys
            if args.dry_run:
                continue
            for entity_key in entity_keys:
                try:
                    refresh_seo_snapshot(db, entity_type, entity_key)
                    db.commit()
                    refreshed += 1
                except Exception:
                    db.rollback()
                    failed += 1
                    logger.exception("seo_snapshot_refresh_failed entity_type=%s entity_key=%s", entity_type, entity_key)
    print({
        "status": "dry_run" if args.dry_run else "ok" if failed == 0 else "partial",
        "selected": selected,
        "refreshed": refreshed,
        "failed": failed,
    })
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
