"""Prepare free, dated identifier evidence without enabling institutional publication."""
from datetime import date, datetime, timedelta, timezone
import json
from itertools import zip_longest
import os
import re
from app.jobs.reference_schedule import PLAN_VERSION, PLAN_TTL, periods as _periods, attempts as reference_attempts, active_holds

if __name__ == '__main__':
    from app.jobs.reference_preflight import early_result
    early = early_result()
    if early is not None:
        print(json.dumps(early, sort_keys=True))
        raise SystemExit(0)  # No work due, even when coverage remains partial.

from sqlalchemy import or_, func, select, text
from app.background_job_guard import check_background_job_guard
from app.clients.massive_stocks import MassiveStocksClient, MassiveStocksError
from app.db import SessionLocal
from app.jobs.warming_outcome import exit_code
from app.jobs.collect_direct_feeds import collector_lock
from app.models import InsightsSnapshot, InstitutionalPosition, InstitutionalFiling
from app.services.direct_feed_store import DirectFeedDocument
from app.services.institutional_reference import FEED, OTC_FEED, capture_reference, stage_reference, next_reference_market
from app.services.institutional_sec_snapshot import mapped_symbol

KEY = 'institutional-reference:warming:v1'
BATCH_SIZE = 2
MAX_DOCUMENTS = 500
MAX_SCOPES = 5000


def _now():
    return datetime.now(timezone.utc)


def _mapping_dates():
    # Match the publisher's exact text predicate once per filing. Missing
    # parents and NULL metadata still contribute their independent mappings.
    excluded = (select(InstitutionalFiling.id)
        .where(InstitutionalFiling.raw_metadata_json.like('%"reference_evidence"%'))
        .cte('reference_derived_filings').prefix_with('MATERIALIZED', dialect='postgresql'))
    return (select(InstitutionalPosition.cusip, InstitutionalPosition.normalized_symbol,
                   func.min(InstitutionalPosition.filing_date))
        .where(InstitutionalPosition.normalized_symbol.is_not(None), InstitutionalPosition.cusip.is_not(None),
               ~select(excluded.c.id).where(excluded.c.id == InstitutionalPosition.filing_id).exists())
        .group_by(InstitutionalPosition.cusip, InstitutionalPosition.normalized_symbol))


def plan_scopes(db, now, attempted_at, universe=None, *, source_scan_before_id=None, source_holds=None):
    periods = _periods(now.date())
    if type(source_scan_before_id) is not int or source_scan_before_id <= 0:
        source_scan_before_id = None
    attempts, attempt_times, recent_attempts = reference_attempts(attempted_at, now)
    # A cached no-match in both markets or an unsupported security
    # cannot benefit from another daily retry. Preserve the staged evidence.
    held_keys = set(source_holds or {})
    already_prepared = set()
    if universe is None:
        # Completed identities must not permanently occupy the bounded queue.
        # A later plan can then advance beyond its initial 5000-scope window.
        for key, raw in db.execute(select(DirectFeedDocument.source_key, DirectFeedDocument.parsed_json).where(
                DirectFeedDocument.feed.in_([FEED, OTC_FEED]), DirectFeedDocument.status == 'parsed',
                or_(*(DirectFeedDocument.source_key.like('%:' + period) for period in periods)))):
            try:
                if json.loads(raw)['identity']['status'] == 'verified':
                    already_prepared.add(key)
            except (ValueError, TypeError, KeyError):
                continue
        # Keep only distinct identifiers and references to them per filing.
        # Dated alias checks still run in original document and CUSIP order.
        identifiers = {}
        filings = []
        period_weights = {period: {} for period in periods}
        # Keyset rotation reaches older filings without increasing the scan or
        # source-request budget. Finish a descending pass, then wrap to new arrivals.
        truncated = source_scan_before_id is not None
        examined = 0; held = 0; last_source_id = None; next_before_id = None
        query = select(DirectFeedDocument.id, DirectFeedDocument.parsed_json).where(
            DirectFeedDocument.feed=='sec_13f', DirectFeedDocument.status=='parsed')
        if source_scan_before_id is not None:
            query = query.where(DirectFeedDocument.id < source_scan_before_id)
        query = query.order_by(DirectFeedDocument.id.desc()).limit(MAX_DOCUMENTS+1)
        for source_id, raw in db.execute(query.execution_options(yield_per=5)):
            examined += 1
            if examined > MAX_DOCUMENTS:
                truncated = True; next_before_id = last_source_id; break
            last_source_id = source_id
            if not raw or len(raw)>16_000_000: held+=1;continue
            try:
                parsed=json.loads(raw);meta=parsed['metadata'];period=meta['report_period'];filed=meta['filing_date']
                if period not in periods:continue
                if not period <= filed <= now.date().isoformat():held+=1;continue
                year,quarter=int(period[:4]),int(period[5:7])//3
                cusips={str(row.get('cusip','')).strip().upper() for row in parsed['positions']
                        if row.get('shareType')=='SH' and not row.get('putCall')}
            except (ValueError,TypeError,KeyError,AttributeError):held+=1;continue
            eligible = [identifiers.setdefault(c, c) for c in sorted(cusips)
                        if re.fullmatch(r'[A-Z0-9]{9}', c)
                        and c+':'+period not in already_prepared and c+':'+period not in held_keys]
            if eligible:
                filings.append((period, filed, year, quarter, eligible))

        # Avoid grouping every position when the window needs only a subset.
        # Keep all historical dates and aliases for each requested identifier.
        mappings = {}
        if identifiers:
            query = _mapping_dates()
            if len(identifiers) <= 10000:
                query = query.where(InstitutionalPosition.cusip.in_(list(identifiers)))
            for cusip, symbol, first in db.execute(query):
                if first is not None:
                    mappings.setdefault(cusip, []).append((symbol, first.isoformat()))
        for period, filed, year, quarter, eligible in filings:
            weights = period_weights[period]
            for cusip in eligible:
                candidates={symbol for symbol,first in mappings.get(cusip,[]) if first<=filed}
                if mapped_symbol(cusip,candidates,year,quarter) is not None:continue
                key=cusip+':'+period
                if key not in weights and len(weights)>=MAX_SCOPES:truncated=True;continue
                weights[key]=weights.get(key,0)+1
        # Bound collection separately for both quarters before applying the
        # shared cap. Otherwise the first large source can fill the entire
        # window before the other quarter is even visited.
        ranked = [sorted(period_weights[period],
                         key=lambda key: (period_weights[period][key], key), reverse=True)
                  for period in sorted(periods, reverse=True)]
        balanced = [key for pair in zip_longest(*ranked) for key in pair if key is not None]
        truncated = truncated or len(balanced) > MAX_SCOPES
        weights = {key: period_weights[key.split(':')[1]][key] for key in balanced[:MAX_SCOPES]}
    else:
        weights = universe['weights']
        truncated = universe['universe_truncated']
        held = universe['held_documents']
        next_before_id = universe.get('source_scan_next_before_id')
        examined = universe.get('source_scan_documents', 0)
    prepared=set()
    # Only load compact identity metadata. Never hydrate the whole document
    # for every key in a cached plan each minute.
    query = select(DirectFeedDocument.source_key, DirectFeedDocument.parsed_json).where(
        DirectFeedDocument.feed.in_([FEED, OTC_FEED]), DirectFeedDocument.status == 'parsed',
        DirectFeedDocument.source_key.in_(list(weights)))
    for source_key, raw in db.execute(query):
        try:
            if json.loads(raw)['identity']['status']=='verified':
                prepared.add(source_key)
        except (ValueError,TypeError,KeyError):held+=1
    candidates=[]
    for key,weight in weights.items():
        if key in prepared:continue
        if key in recent_attempts or key in held_keys:continue
        cusip,period=key.split(':')
        candidates.append({'key':key,'cusip':cusip,'report_period':period,'filing_count':weight})
    # Untried scopes precede expired failures. Once all have been attempted,
    # oldest attempts lead; frequency remains the tie-breaker within a quarter.
    candidates.sort(key=lambda r:(r['report_period'],r['key'] not in attempt_times,
        -attempt_times.get(r['key'],now).timestamp(),r['filing_count'],r['cusip']),reverse=True)
    # Comparisons require both quarters. A large current-quarter backlog must
    # not starve prior-quarter evidence. Keep attempt/frequency priority within each
    # quarter, and let remaining work use both slots when one quarter is empty.
    by_period = [[row for row in candidates if row['report_period'] == period]
                 for period in sorted(periods, reverse=True)]
    interleaved = [row for pair in zip_longest(*by_period) for row in pair if row is not None]
    return {'scopes':interleaved[:BATCH_SIZE],'universe_size':len(weights),'pending_scopes':len(candidates),
            'prepared_scopes':len(prepared),'deferred_scopes':len(weights)-len(prepared)-len(candidates),'universe_truncated':truncated,'held_documents':held,
            # Retain both comparison quarters of history across windows and daily expiry,
            # so expired failures cannot repeatedly starve unattempted scopes.
            # Old quarters and completed scopes no longer need retry history.
            'attempted_at':{key:stamp for key,stamp in attempts.items() if key not in prepared and key not in already_prepared},
            'universe':{'version':PLAN_VERSION,'weights':weights,'universe_truncated':truncated,'held_documents':held,'periods':sorted(periods),
                        'source_holds':len(held_keys), 'source_scan_next_before_id':next_before_id,
                        'source_scan_documents':min(examined, MAX_DOCUMENTS)}}


def _run_locked():
    now=_now()
    with SessionLocal() as db:
        row=db.get(InsightsSnapshot,KEY)
        state=json.loads(row.payload_json) if row else {}
        until=state.get('cooldown_until')
        if until and now<datetime.fromisoformat(until):return {'status':'cooldown','until':until}
        last=state.get('last_started_at')
        if last and now-datetime.fromisoformat(last)<timedelta(seconds=60):return {'status':'cooldown'}
        cached_universe=state.get('universe')
        planned_at=state.get('universe_prepared_at')
        fresh_plan=(cached_universe and cached_universe.get('version')==PLAN_VERSION
                    and planned_at and cached_universe.get('periods')==sorted(_periods(now.date()))
                    and now-datetime.fromisoformat(planned_at)<PLAN_TTL)
        # Cursor belongs to this plan version and quarter set. Never carry an
        # old schema/quarter cursor into a newly selected universe.
        compatible_plan=(cached_universe and cached_universe.get('version')==PLAN_VERSION
                         and cached_universe.get('periods')==sorted(_periods(now.date())))
        cursor=cached_universe.get('source_scan_next_before_id') if compatible_plan else None
        holds = active_holds(state.get('source_holds', {}), now)
        if not fresh_plan and db.get_bind().dialect.name == 'postgresql':
            db.execute(text('SET LOCAL max_parallel_workers_per_gather = 0'))
        plan=plan_scopes(db,now,state.get('attempted_at',{}),cached_universe if fresh_plan else None,
                         source_scan_before_id=cursor, source_holds=holds)
        planned_at=planned_at if fresh_plan else now.isoformat()
        if row is None:
            row=InsightsSnapshot(kind=KEY,source=FEED,fetched_at=now,payload_json='{}');db.add(row)
        row.payload_json=json.dumps({**state,'last_started_at':now.isoformat(),
            'universe':plan['universe'],'universe_prepared_at':planned_at},sort_keys=True)
        db.commit()
    # Both planning and every staging transaction finish before provider HTTP.
    results=[];attempts=plan.pop('attempted_at');cooldown=None
    for scope in plan['scopes']:
        try:
            # A dated stock-market no-match can be an OTC listing. Use the next
            # ordinary budgeted request, retaining the original stock evidence.
            with SessionLocal() as db:
                market = next_reference_market(db, cusip=scope['cusip'],
                    report_period=scope['report_period'], observed_by=now.isoformat())
            options = {'market': market} if market == 'otc' else {}
            document=capture_reference(MassiveStocksClient(),cusip=scope['cusip'],report_period=scope['report_period'], **options)
            with SessionLocal() as db:
                staged=stage_reference(db,document);db.commit()
            result={**scope,**staged}
            if (staged.get('identity_reason') == 'unsupported_reference_security'
                    or (market == 'otc' and staged.get('identity_reason') == 'no_reference_match')):
                holds[scope['key']] = (now + timedelta(days=7)).isoformat()
            attempts[scope['key']]=now.isoformat()
        except MassiveStocksError as exc:
            reason=str(exc)
            cooldown=(now+timedelta(minutes=5)).isoformat()
            results.append({**scope,'status':'unavailable','reason':reason});break
        except Exception as exc:
            results.append({**scope,'status':'held','reason':type(exc).__name__})
            attempts[scope['key']]=now.isoformat();continue
        results.append(result)
    # An identity miss is an evidence result. A provider failure or failed
    # stage is an execution error, even when other scopes were completed.
    errors = sum(r.get('status') not in {'reused', 'staged'}
                 or r.get('identity_reason') == 'provider_response_unavailable' for r in results)
    receipt={'execution_errors': errors, 'observed_at':now.isoformat(),'source_holds':len(holds),
        'status':'partial' if errors or holds or plan['universe_truncated'] or plan['held_documents']
        or any(r.get('identity_status')!='verified' for r in results) else 'ok',
        **{key:value for key,value in plan.items() if key not in {'scopes','universe'}},'results':results,
        'planned_scopes':len(plan['scopes']),'completed_scopes':len(results),
        'public_writes':0,'price_requests':0,'emails':0}
    with SessionLocal() as db:
        row=db.get(InsightsSnapshot,KEY,with_for_update=True)
        state=json.loads(row.payload_json)
        row.payload_json=json.dumps({'last_started_at':now.isoformat(),'cooldown_until':cooldown,
            'universe':plan['universe'],'universe_prepared_at':planned_at,'attempted_at':attempts,'source_holds':holds,
            'runs':[*state.get('runs',[])[-19:],receipt]},sort_keys=True)
        row.fetched_at=_now();db.commit()
    return receipt


def run():
    if (os.getenv('INSTITUTIONAL_REFERENCE_WARMING_ENABLED','0')!='1'
            or os.getenv('DIRECT_FEEDS_MODE','off')!='shadow'):
        return {'status':'disabled'}
    guard=check_background_job_guard('institutional-reference-warming')
    if not guard.proceed:return {'status':'held',**guard.to_dict()}
    with collector_lock() as acquired:
        if not acquired:return {'status':'busy','reason':'source_collection_active'}
        return _run_locked()


if __name__=='__main__':
    result=run();print(json.dumps(result,sort_keys=True))
    raise SystemExit(exit_code(result))
