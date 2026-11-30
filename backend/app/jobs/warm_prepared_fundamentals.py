"""Populate the separate free-provider cache without selecting it or sending alerts."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import time
from sqlalchemy import select
from app.db import SessionLocal
from app.models import FundamentalsCache, InsightsSnapshot
from app.services.prepared_free_fundamentals import fetch_fundamentals
from app.services.fundamentals_cache import upsert_fundamentals_cache


def run(*, limit=10, symbols=None, include_market=True):
    if not 1 <= limit <= 100:
        raise ValueError('Batch limit must be between 1 and 100')
    from app.background_job_guard import check_background_job_guard
    guard = check_background_job_guard('prepared-fundamentals-warming')
    if not guard.proceed:
        return dict(status='skipped', reason=guard.reason, processed=0, failed=[])
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        if symbols is None:
            row = db.get(InsightsSnapshot, 'sec-fundamentals:warming:v1')
            symbols = sorted(json.loads(row.payload_json).get('metric_attempted_at', {})) if row else []
        if len(symbols) > 4000:
            raise ValueError('Prepared universe exceeds migration bound')
        cached = {row.symbol: row for row in db.scalars(select(FundamentalsCache).where(
            FundamentalsCache.provider == 'free_direct', FundamentalsCache.symbol.in_(symbols)))}
        pending = []
        for symbol in symbols:
            row = cached.get(symbol)
            stamp = row.updated_at if row is not None else None
            if stamp is not None:
                stamp = stamp.replace(tzinfo=stamp.tzinfo or timezone.utc)
            if stamp is None or not timedelta(0) <= now-stamp < timedelta(hours=20):
                pending.append(symbol)
    result = dict(universe=len(symbols), pending=len(pending), processed=0, failed=[], provider='free_direct', selected_provider_changed=False)
    for symbol in pending[:limit]:
        try:
            values = fetch_fundamentals(symbol, include_market=include_market)
            with SessionLocal() as db:
                upsert_fundamentals_cache(db, values);db.commit()
            result['processed'] += 1
        except Exception as exc:
            result['failed'].append(dict(symbol=symbol, error_type=type(exc).__name__))
            break
        time.sleep(.25)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--symbols')
    parser.add_argument('--without-market', action='store_true')
    args = parser.parse_args()
    result = run(limit=args.limit, symbols=args.symbols.split(',') if args.symbols else None,
                 include_market=not args.without_market)
    print(json.dumps(result))
    raise SystemExit(1 if result['failed'] else 0)
