"""Prepare SEC company identities without changing public selection or canonical data."""
from datetime import datetime, timedelta, timezone
import json
import os
import uuid

from sqlalchemy import func, select, text
from app.db import SessionLocal
from app.jobs.warming_outcome import exit_code
from app.models import InsightsSnapshot, ResearchThesis, Security, Watchlist, WatchlistItem
from app.services import sec_directory
from app.background_job_guard import check_background_job_guard
from app.jobs.collect_direct_feeds import collector_lock
from app.clients.direct_sources import DirectSourceError
from app.services.finnhub_news_warming import _owner, _lease_active
from app.utils.symbols import normalize_symbol

KEY = 'sec-metadata:warming:v1'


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
        research = list(db.scalars(select(func.upper(Security.symbol)).join(ResearchThesis, ResearchThesis.security_id == Security.id).where(ResearchThesis.status == 'active').distinct().order_by(func.upper(Security.symbol)).limit(1001)))
        from app.services.data_enrichment_queue import _recently_viewed_ticker_symbols, DEFAULT_PREWARM_SYMBOLS
        symbols = sorted({s for raw in [*watched[:1000], *research[:1000], *_recently_viewed_ticker_symbols(db, limit=100),
            *DEFAULT_PREWARM_SYMBOLS] if (s := normalize_symbol(raw))})
        attempts = {key: value for key, value in state.get('attempted_at', {}).items() if key in symbols}
        symbols.sort(key=lambda s: (attempts.get(s, ''), s))
        token = uuid.uuid4().hex
        if row is None:
            row = InsightsSnapshot(kind=KEY, source='free_direct', fetched_at=now, payload_json='{}')
            db.add(row)
        row.payload_json = json.dumps({**state, 'lease': {'token': token, 'owner': owner,
            'until': (now+timedelta(minutes=20)).isoformat()}}, sort_keys=True)
        db.commit()
    # Planning commits before nested directory/panel cache transactions.
    results = []
    for symbol in symbols[:5]:
        try:
            name, exchange, sector, industry, country = sec_directory.symbol_metadata(symbol)
            result = {'scope': symbol, 'status': 'ok', 'source': sec_directory.SOURCE,
                      'has_name': bool(name), 'has_exchange': bool(exchange),
                      'has_sic_industry': bool(industry)}

        except Exception as exc:
            result = {'scope': symbol, 'status': 'unavailable', 'reason': type(exc).__name__}
            if isinstance(exc, DirectSourceError):
                # This transport accepts only fixed public SEC hosts; no credentials.
                result['reason'] = str(exc)[:300]
        if (os.getenv('SEC_FILINGS_WARMING_ENABLED', '0') == '1'
                and (result['status'] == 'ok' or result.get('reason') == 'symbol_absent_from_sec_directory')):
            try:
                from app.services.sec_company_filings import get_company_filings
                filing_list = get_company_filings(symbol=symbol)
                result['filings_status'] = filing_list.get('status')
                if filing_list.get('stale'):
                    result['filings_reason'] = 'stale_after_refresh_failure'
                    result['status'] = 'partial'
                elif filing_list.get('status') not in {'ok', 'empty'}:
                    result['filings_reason'] = filing_list.get('reason') or 'unavailable'
                result['filings_provider'] = filing_list.get('provider')
                result['filings_source_count'] = (filing_list.get('coverage') or {}).get('source_row_count')
                if result['status'] == 'ok' and filing_list.get('status') not in {'ok', 'empty'}:
                    result['status'] = 'partial'
            except Exception as exc:
                result['filings_status'] = 'unavailable'
                result['filings_reason'] = type(exc).__name__
                if result['status'] == 'ok':
                    result['status'] = 'partial'
        results.append(result)
        attempts[symbol] = now.isoformat()
        if str(result.get('reason', '')).startswith(('Source transport failed', 'Source cooldown', 'Source HTTP ')):
            break
    absence = 'symbol_absent_from_sec_directory'
    errors = sum(
        (r['status'] != 'ok' and r.get('reason') != absence)
        or r.get('filings_reason') not in (None, absence)
        for r in results
    )
    receipt = {'execution_errors': errors, 'status': 'partial' if (len(watched)>1000 or len(research)>1000) or any(r['status'] != 'ok' for r in results) else 'ok',
        'observed_at': now.isoformat(), 'universe_size': len(symbols), 'universe_truncated': (len(watched)>1000 or len(research)>1000),
        'planned_scopes': min(5, len(symbols)), 'completed_scopes': len(results), 'results': results,
        'metadata_selection': os.getenv('COMPANY_METADATA_PROVIDER', 'fmp'),
        'filings_selection': os.getenv('SEC_FILINGS_PROVIDER', 'fmp'),
        'filings_preparation_enabled': os.getenv('SEC_FILINGS_WARMING_ENABLED', '0') == '1',
        'canonical_writes': 0, 'model_calls': 0, 'emails': 0}
    with SessionLocal() as db:
        row = db.get(InsightsSnapshot, KEY, populate_existing=True, with_for_update=True)
        current = json.loads(row.payload_json) if row else {}
        if (current.get('lease') or {}).get('token') != token:
            return {**receipt, 'status': 'partial', 'reason': 'warming_lease_lost', 'execution_errors': errors + 1}
        row.payload_json = json.dumps({'attempted_at': attempts, 'runs': [*current.get('runs', [])[-19:], receipt]}, sort_keys=True)
        row.fetched_at = now
        db.commit()
    return receipt


def run():
    if os.getenv('SEC_METADATA_WARMING_ENABLED', '0') != '1':
        return {'status': 'disabled'}
    guard = check_background_job_guard('sec-metadata-warming')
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
