"""Prepare SEC financial panels without changing public selection or canonical data."""
from datetime import datetime, timedelta, timezone
import json
import os
import uuid

from sqlalchemy import func, select, text
from app.db import SessionLocal
from app.jobs.warming_outcome import exit_code
from app.models import InsightsSnapshot, Security, Watchlist, WatchlistItem, DataEnrichmentJob
from app.services import sec_financial_statements
from app.background_job_guard import check_background_job_guard
from app.jobs.collect_direct_feeds import collector_lock
from app.clients.direct_sources import DirectSourceError
from app.services.finnhub_news_warming import _owner, _lease_active
from app.utils.symbols import normalize_symbol

KEY = 'sec-research:warming:v1'


def _panel_result(symbol, payload):
    return {'scope': symbol, 'status': payload['status'],
            'annual_periods': len(payload.get('annual', [])),
            'quarterly_periods': len(payload.get('quarterly', [])),
            'source': payload.get('source'), 'updated_at': payload.get('updatedAt'),
            'reason': payload.get('reason')}


def _active_holds(state, symbols, now):
    # Keep source protection in this job only. Do not replace customer panels
    # or make an invalid filing look fresh.
    holds = {}
    for symbol, stamp in state.get('source_holds', {}).items():
        try:
            if symbol in symbols and now < datetime.fromisoformat(stamp) <= now + timedelta(hours=24):
                holds[symbol] = stamp
        except (TypeError, ValueError):
            continue
    return holds


def _run_locked():
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        if db.get_bind().dialect.name == 'postgresql':
            if not db.scalar(text('SELECT pg_try_advisory_xact_lock(hashtext(:key))'), {'key': KEY}):
                return {'status': 'busy'}
        row = db.get(InsightsSnapshot, KEY, populate_existing=True)
        state = json.loads(row.payload_json) if row else {}
        owner = _owner()
        if _lease_active(state.get('lease') or {}, now, owner):
            return {'status': 'busy', 'reason': 'active_warming_lease'}
        watched = list(db.scalars(select(func.upper(Security.symbol)).select_from(WatchlistItem)
            .join(Watchlist, Watchlist.id == WatchlistItem.watchlist_id)
            .join(Security, Security.id == WatchlistItem.security_id)
            .where(Watchlist.owner_user_id.is_not(None), WatchlistItem.target_type == 'ticker')
            .distinct().order_by(func.upper(Security.symbol)).limit(1001)))
        from app.services.data_enrichment_queue import _recently_viewed_ticker_symbols, DEFAULT_PREWARM_SYMBOLS
        symbols = sorted({s for raw in [*watched[:1000], *_recently_viewed_ticker_symbols(db, limit=100),
            *DEFAULT_PREWARM_SYMBOLS] if (s := normalize_symbol(raw))})
        # A newly requested panel may sit behind unrelated general enrichment.
        # Read only due financial requests, then bulk-check their separate cache.
        requested_rows = list(db.scalars(select(DataEnrichmentJob.symbol).where(
            DataEnrichmentJob.job_type == 'ticker_financials',
            DataEnrichmentJob.status == 'queued', DataEnrichmentJob.next_run_at <= now)
            .order_by(DataEnrichmentJob.priority, DataEnrichmentJob.created_at, DataEnrichmentJob.id)
            .limit(1001)))
        requested = list(dict.fromkeys(s for raw in requested_rows[:1000] if (s := normalize_symbol(raw))))
        cache_scopes = sorted(set(symbols) | set(requested))
        cache_symbols = {f'sec-financials:{s}:v1': s for s in cache_scopes}
        fresh = {}
        if cache_symbols:
            # Keep only freshness decisions, not every full financial payload.
            for cached in db.scalars(select(InsightsSnapshot).where(
                    InsightsSnapshot.kind.in_(cache_symbols)).execution_options(yield_per=100)):
                symbol = cache_symbols[cached.kind]
                payload = sec_financial_statements.cached_row_payload(cached, symbol, now=now)
                if payload is not None:
                    fresh[symbol] = _panel_result(symbol, payload)
        holds = _active_holds(state, set(cache_scopes) - fresh.keys(), now)
        missing = [s for s in requested if s not in fresh]
        retained = set(symbols) | set(requested)
        attempts = {key: value for key, value in state.get('attempted_at', {}).items() if key in retained}
        order = lambda s: (attempts.get(s, ''), s)
        # Reserve up to half the existing 20 slots for fresh demand. Continue
        # rotating watched/default scopes, then fill unused slots with demand.
        request_order = {s: i for i, s in enumerate(requested)}
        missing.sort(key=lambda s: (attempts.get(s, ''), request_order[s]))
        selected = [s for s in missing if s not in holds][:10]
        # Preserve due watched/default work, then use unused source-work slots
        # for demand. Fresh watched caches cannot displace pending requests.
        selected.extend(s for s in sorted(symbols, key=order) if s not in selected and s not in fresh and s not in holds)
        selected.extend(s for s in missing if s not in selected and s not in holds)
        selected.extend(s for s in sorted(symbols, key=order) if s not in selected and s in fresh)
        symbols = selected
        token = uuid.uuid4().hex
        if row is None:
            row = InsightsSnapshot(kind=KEY, source='free_direct', fetched_at=now, payload_json='{}')
            db.add(row)
        row.payload_json = json.dumps({**state, 'lease': {'token': token, 'owner': owner,
            'until': (now+timedelta(minutes=20)).isoformat()}}, sort_keys=True)
        db.commit()
    # Planning commits before nested directory/panel cache transactions.
    results = []
    errors = 0
    for symbol in symbols[:20]:
        try:
            # Reuse the validated result from the bulk read. Never re-fetch
            # each fresh row in its own transaction just to report it.
            result = fresh.get(symbol) or _panel_result(symbol, sec_financial_statements.prepared(symbol))
        except Exception as exc:
            from app.services.sec_inline_financials import InlineFactsError
            if isinstance(exc, InlineFactsError) or (
                    isinstance(exc, DirectSourceError) and str(exc).startswith('Source exceeds size limit:')):
                holds[symbol] = (now + timedelta(hours=24)).isoformat()
            else:
                errors += 1
            result = {'scope': symbol, 'status': 'unavailable', 'reason': type(exc).__name__}
            if isinstance(exc, DirectSourceError):
                # This transport accepts only fixed public SEC hosts; no credentials.
                result['reason'] = str(exc)[:300]
        results.append(result)
        attempts[symbol] = now.isoformat()
        if str(result.get('reason', '')).startswith(('Source transport failed', 'Source cooldown', 'Source HTTP 403:', 'Source HTTP 429:')):
            break
    receipt = {'status': 'partial' if holds or len(watched)>1000 or len(requested_rows)>1000 or any(r['status'] not in {'ok','partial'} for r in results) else 'ok',
        'observed_at': now.isoformat(), 'universe_size': len(symbols), 'universe_truncated': len(watched)>1000 or len(requested_rows)>1000,
        'execution_errors': errors,
        'deferred_source_holds': len(holds),
        'cached_results': sum(r['scope'] in fresh for r in results),
        'requested_scopes': len(requested), 'requested_cache_misses': len(missing),
        'planned_scopes': min(20, len(symbols)), 'completed_scopes': len(results), 'results': results,
        'financial_selection': os.getenv('FINANCIAL_STATEMENTS_PROVIDER', 'fmp'),
        'metadata_selection': os.getenv('COMPANY_METADATA_PROVIDER', 'fmp'), 'canonical_writes': 0, 'emails': 0}
    with SessionLocal() as db:
        row = db.get(InsightsSnapshot, KEY, populate_existing=True, with_for_update=True)
        current = json.loads(row.payload_json) if row else {}
        if (current.get('lease') or {}).get('token') != token:
            return {**receipt, 'status': 'partial', 'reason': 'warming_lease_lost', 'execution_errors': errors + 1}
        row.payload_json = json.dumps({'attempted_at': attempts, 'source_holds': holds, 'runs': [*current.get('runs', [])[-19:], receipt]}, sort_keys=True)
        row.fetched_at = now
        db.commit()
    return receipt


def run():
    if os.getenv('SEC_RESEARCH_WARMING_ENABLED', '0') != '1':
        return {'status': 'disabled'}
    guard = check_background_job_guard('sec-research-warming')
    if not guard.proceed:
        return {'status': 'held', **guard.to_dict()}
    # Share SEC collector serialization; detach its lock connection from pool.
    with collector_lock() as acquired:
        if not acquired:
            return {'status': 'busy', 'reason': 'source_collection_active'}
        return _run_locked()


if __name__ == '__main__':
    result = run()
    print(json.dumps(result, sort_keys=True))
    raise SystemExit(exit_code(result))
