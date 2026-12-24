"""One bounded, independently hosted publication window; no scheduler or API.

Uses the unchanged publisher and its durable per-filing transactions. Run IDs
are single use: an interrupted launch is reconciled, never automatically retried.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

API_MACHINE = '8d1099c53ed378'
LOCK_KEY = 84193690
HEALTH_URLS = (
    'https://congress-tracker-api.fly.dev/api/events?limit=25&recent_days=30',
    'https://congress-tracker-api.fly.dev/api/tickers/NBIS/context-bundle?side=all&limit=3',
)
MAX_RSS_KIB = 750 * 1024
MIN_AVAILABLE_KIB = 750 * 1024


def health(opener=urllib.request.urlopen, clock=time.monotonic):
    observations = []
    for endpoint, url in zip(('feed', 'NBIS'), HEALTH_URLS, strict=True):
        status, reason = None, 'ok'
        started = clock()
        try:
            with opener(url, timeout=5) as response:
                # Measure completed responses, but bound memory and input size.
                raw = response.read(2_000_001)
                status = response.status
                ok = status == 200 and len(raw) <= 2_000_000 and response.geturl() == url
                if not ok:
                    reason = 'status_size_or_redirect'
                elif endpoint == 'NBIS':
                    body = json.loads(raw)
                    ok = (body.get('symbol') == 'NBIS' and body.get('status') not in ('lightweight', 'skipped')
                          and bool(body.get('quote', {}).get('current_price')))
                    if not ok:
                        reason = 'invalid_bundle'
        except Exception as exc:
            status = getattr(exc, 'code', status)
            reason = 'timeout' if isinstance(exc, TimeoutError) else 'request_or_payload_error'
            ok = False
        seconds = clock() - started
        observations.append({'ok': ok and seconds < 5, 'seconds': round(seconds, 3),
                             'endpoint': endpoint, 'http_status': status,
                             'reason': 'latency' if ok and seconds >= 5 else reason})
    return {'healthy': all(row['ok'] for row in observations), 'responses': observations}


def resource_ok(pid, root=Path('/proc')):
    def values(path):
        return {line.split(':', 1)[0]: int(line.split()[1])
                for line in path.read_text().splitlines()
                if line.startswith(('VmRSS:', 'MemAvailable:'))}
    try:
        rss = values(root / str(pid) / 'status')['VmRSS']
        available = values(root / 'meminfo')['MemAvailable']
        return rss <= MAX_RSS_KIB and available >= MIN_AVAILABLE_KIB
    except (OSError, KeyError, ValueError):
        return False


def child_environment(environment):
    result = dict(environment)
    result.update(FMP_PROVIDER_DISABLED='1', DIRECT_13F_PUBLICATION_ENABLED='true',
                  DIRECT_13F_PREPARED_PEERS_ENABLED='true',
                  COMBINED_SCHEDULER_ENABLED='false', FLY_PROCESS_GROUP='cron',
                  DB_POOL_SIZE='1', DB_MAX_OVERFLOW='0', DB_POOL_TIMEOUT='3',
                  CRON_DB_POOL_SIZE='1', CRON_DB_MAX_OVERFLOW='0', CRON_DB_POOL_TIMEOUT='3',
                  BACKGROUND_DB_PRESSURE_GUARD_ENABLED='true',
                  BACKGROUND_DB_PRESSURE_GUARD_FAIL_CLOSED='true',
                  BACKGROUND_DB_ACTIVE_CONNECTION_LIMIT='16', BACKGROUND_DB_TOTAL_CONNECTION_LIMIT='32',
                  PGOPTIONS='-c statement_timeout=15000 -c lock_timeout=2000 -c idle_in_transaction_session_timeout=180000')
    return result


def command(limit):
    if not 1 <= limit <= 100:
        raise ValueError('Batch outside reviewed bound')
    return [sys.executable, str(Path(__file__).resolve()), '--publish-child', str(limit)]


def terminate(child):
    if child.poll() is None:
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait(timeout=5)


def monitor(child, *, deadline, stop_requested, heartbeat, probe=health,
            resources=resource_ok, clock=time.monotonic, sleep=time.sleep):
    started = clock()
    next_probe = started
    while child.poll() is None:
        now = clock()
        if stop_requested():
            return 'operator_stop'
        if now >= deadline:
            return 'window_expired'
        if now - started >= 1200:
            return 'batch_timeout'
        if now >= next_probe:
            if not resources(child.pid):
                return 'resource_hold'
            sample = probe()
            heartbeat(sample)
            if not sample['healthy']:
                return 'public_latency_hold'
            next_probe = clock() + 15
        sleep(1)
    return None


def child_diagnostic(path, exit_code):
    """Keep enough evidence to distinguish CPU exits from receipt failures.

    Never retain arbitrary child output, which can include database details.
    This does not retry a batch or weaken any existing stop condition.
    """
    size = path.stat().st_size
    return {'exit_code': exit_code, 'output_bytes': size,
        'reason': 'cpu_limit' if exit_code == -24 else 'child_exit' if exit_code not in (0, 1)
            else 'output_limit' if size > 1_000_000 else 'receipt_requires_validation'}


def result_from_output(path, exit_code):
    if exit_code not in (0, 1) or path.stat().st_size > 1_000_000:
        raise ValueError('Publisher failed; inspect before another batch')
    output = path.read_text()
    decoder = json.JSONDecoder()
    receipts = []
    # Accept a complete JSON receipt alongside logging, including indentation.
    # Never interpret a trailing log line as the receipt.
    offset = 0
    while offset < len(output):
        start = output.find('{', offset)
        if start < 0:
            break
        try:
            value, length = decoder.raw_decode(output[start:])
        except json.JSONDecodeError:
            offset = start + 1
            continue
        offset = start + length
        if isinstance(value, dict) and 'status' in value:
            receipts.append(value)
        elif isinstance(value, dict) and value.get('job') == 'direct-13f-publication' and value.get('proceed') is False:
            receipts.append({'status': 'skipped', 'reason': value.get('reason', 'database_pressure')})
    if len(receipts) != 1:
        raise ValueError('Expected one unambiguous publisher receipt')
    result = receipts[0]
    if result.get('status') == 'skipped':
        return {'status': 'skipped', 'reason': str(result.get('reason', 'unspecified'))[:100]}
    if result.get('status') not in ('ok', 'partial') or not isinstance(result.get('processed'), int):
        # Admission holds are terminal for this window, not a busy retry loop.
        raise ValueError('Publisher did not produce a completed batch receipt')
    report={key: result[key] for key in ('status','processed','feed_events','email_deliveries')}
    if 'commit_gaps' in result:
        gaps=result['commit_gaps']
        if len(gaps)!=max(0,result['processed']-1) or not all(type(x) in (float,int) and math.isfinite(x) and x>=1 for x in gaps):
            raise ValueError('Timing proof')
        report['commit_gaps']=gaps
    return report


class Journal:
    def __init__(self, db, run_id):
        self.db = db
        self.kind = 'institutional_isolated_window_v1:' + run_id

    def claim(self, state):
        if not self.db.execute('SELECT pg_try_advisory_lock(%s)', (LOCK_KEY,)).fetchone()[0]:
            raise RuntimeError('Another isolated worker owns publication')
        permit().check()
        row = self.db.execute('''INSERT INTO insights_snapshots
            (kind,payload_json,source,fetched_at,updated_at) VALUES (%s,%s,'sec_edgar',now(),now())
            ON CONFLICT (kind) DO NOTHING RETURNING kind''',
            (self.kind, json.dumps(state))).fetchone()
        if row is None:
            raise RuntimeError('Run ID already exists; reconcile without relaunch')

    def source_collection_active(self):
        # Observe only: never take or terminate the source collector's lock.
        return bool(self.db.execute("""SELECT EXISTS (
            SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted
            AND classid=0 AND objid=84193647 AND objsubid=1
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))""").fetchone()[0])

    def save(self, state):
        permit().check(between=True)
        if self.db.execute('''UPDATE insights_snapshots SET payload_json=%s,
                fetched_at=now(),updated_at=now() WHERE kind=%s''',
                (json.dumps(state), self.kind)).rowcount != 1:
            raise RuntimeError('Window receipt disappeared')


def limits():
    import resource
    resource.setrlimit(resource.RLIMIT_CPU, (600, 610))


def publication_summary(result):
    """Detailed per-filing reports are already committed; do not print them."""
    keys = ('status', 'processed', 'feed_events', 'email_deliveries')
    if result.get('status') not in {'ok', 'partial'}:
        raise ValueError('Unexpected publication result')
    summary = {key: result[key] for key in keys}
    if any(type(summary[key]) is not int or summary[key] < 0 for key in keys[1:]):
        raise ValueError('Invalid publication counts')
    if summary['email_deliveries'] != 0:
        raise ValueError('Publication must not send messages')
    return summary


"""Local worker-side permits. Only the supervisor can renew via private Fly machine access."""
import math,time,json,os
from pathlib import Path
class Permit:
    def __init__(self,run,machine,end,file,clock=time.time,sleep=time.sleep):
        self.run=run;self.machine=machine;self.end=end;self.file=Path(file)
        self.seq=0;self.last=None;self.clock=clock;self.sleep=sleep
        self.failed=False
    def check(self,between=False):
        if self.failed:raise RuntimeError('Permit already revoked')
        try:
            started=self.clock()
            while True:
                raw=self.file.read_bytes()
                if len(raw)>2048:raise ValueError('Permit size')
                d=json.loads(raw)
                now=self.clock()
                if (not self.run or not self.machine or d['run']!=self.run or d['machine']!=self.machine
                    or type(d['seq'])!=int or d['seq']<=0 or d['seq']<self.seq or d['seq']==self.seq and raw!=self.last
                    or d['mode'] not in ('open','paused') or not all(type(x) in (int,float) and math.isfinite(x) for x in (d['at'],d['until'],now,self.end))
                    or not d['at']-2<=now<d['until']<=self.end or d['until']-d['at']>(18 if d['mode']=='open' else 60)
                    or d['until']<=d['at'] or now-started>=60):
                    raise RuntimeError('Invalid or expired worker permit')
                self.seq=d['seq'];self.last=raw
                if d['mode']=='open':return True
                if not between:raise RuntimeError('Interrupted transaction')
                self.sleep(.1)
        except BaseException:
            self.failed=True
            raise
    def install(self,db):
        from sqlalchemy import event
        def allow(*_):self.check()
        event.listen(db,'before_flush',allow)
        event.listen(db,'after_flush_postexec',allow)
        @event.listens_for(db,'after_begin')
        def on_begin(session,tx,conn):
            if tx.parent is None:
                event.listen(conn,'commit',allow)
                @event.listens_for(conn,'before_cursor_execute')
                def before_sql(connection,cursor,statement,parameters,context,many):
                    self.check()
                    if re.search(r'(?i)\b(?:insert\s+into|update|delete\s+from)\s+(?:public\.)?[" ]*(?:events|email_deliveries)\b',statement):
                        raise RuntimeError('Customer write forbidden')
        @event.listens_for(db,'do_orm_execute')
        def guard_statement(ctx):
            self.check(between=not ctx.session.in_transaction())
        event.listen(db,'before_commit',allow)
        @event.listens_for(db,'after_transaction_end')
        def after(s,tx):
            if tx.parent is None and not s.in_transaction() and not self.failed:self.check(between=True)


import hashlib
from datetime import date

def read_manifest(raw, digest):
    if hashlib.sha256(raw).hexdigest()!=digest:
        raise ValueError('Manifest changed')
    plan=json.loads(raw)
    run=plan['run']
    if not re.fullmatch('w1-four-20-(trial|continuation)-[a-f0-9]{16}',run):
        raise ValueError('Run identity')
    groups=plan['groups']
    if not 1<=len(groups)<=50 or any(not 1<=len(group)<=100 or sum(r[1] for r in group)>100000000 for group in groups):
        raise ValueError('Group bounds')
    docs=[row for group in groups for row in group]
    if len({r[0] for r in docs})!=len(docs) or any(type(i)!=int or i<1 or type(size)!=int or not 0<size<=30000000
            or date.fromisoformat(day).isoformat()!=day for i,size,day in docs):
        raise ValueError('Order or source')
    if '-trial-' in run and (len(docs)>5 or len(groups)!=1):
        raise ValueError('Trial size')
    if not 0<plan['end']-plan['start']<=(1770 if '-trial-' in run else 25080):
        raise ValueError('Time bound')
    if len(plan['pending'])>25 or sum(r[3] for r in plan['pending'])>8000000 or [r[0] for r in plan['pending']]!=[r[0] for r in plan['prepared']]:
        raise ValueError('Preparation bounds')
    if "transfer_sha256" in plan or "WALNUT_13F_TRANSFER_SHA" in os.environ:
        from transfer import PACKET_SHA, payload
        from transfer_wire import WIRE
        if (plan.get("transfer_sha256") not in (PACKET_SHA, WIRE)
                or os.getenv("WALNUT_13F_TRANSFER_SHA")!=plan["transfer_sha256"]
                or os.getenv("WALNUT_13F_CHANGE_GUARD")!="1"):
            raise ValueError("Transfer requires an explicit pin and change guard")
        payload(plan)
    return plan

PLAN=read_manifest(Path('/tmp/walnut-queue.json').read_bytes(),os.environ['WALNUT_MANIFEST_SHA'])
RUN=PLAN['run']
GROUPS=tuple(tuple(r[0] for r in b) for b in PLAN['groups'])
CURRENT=frozenset(r[0] for b in PLAN['groups'] for r in b if r[2]>='2026-10-07')
OPEN_UTC=datetime.fromtimestamp(PLAN['start'],timezone.utc)
STOP_UTC=datetime.fromtimestamp(PLAN['end'],timezone.utc)
def select_batch(number):
    if type(number)!=int or not 1<=number<=len(GROUPS):raise ValueError('batch')
    return GROUPS[number-1]
_PERMIT=None
def permit():
    global _PERMIT
    if _PERMIT is None:
        _PERMIT=Permit(RUN,os.environ['FLY_MACHINE_ID'],datetime.fromisoformat(os.environ['WALNUT_NIGHT_END']).timestamp(),'/tmp/w1-permit.json')
    return _PERMIT
EXPECTED_DOCS = select_batch(int(os.getenv('WALNUT_NIGHT_BATCH','1')))
def allowed(now, end):
    return OPEN_UTC <= now < end <= STOP_UTC and (end-now).total_seconds() <= 25200
def check_write_time():
    end=datetime.fromisoformat(os.environ['WALNUT_NIGHT_END'])
    if not allowed(datetime.now(timezone.utc),end):raise RuntimeError('Outside overnight window')

YIELD_SECONDS = 1


_times=[]
def install_pacing(db, receipt_model, sleep=time.sleep):
    """Only slow this isolated session. Never sleep inside a writer transaction."""
    from sqlalchemy import event
    committed = []
    pending = {}
    successful = set()

    @event.listens_for(db, 'before_commit')
    def clock_gate(session):
        check_write_time()
    @event.listens_for(db, 'before_flush')
    def check_receipt(session, *_):
        for obj in session.new.union(session.dirty).union(session.deleted):
            if getattr(obj,'__tablename__',None) in ('events','email_deliveries'):
                raise ValueError('Customer effect forbidden')
        for row in session.dirty.union(session.deleted):
            if isinstance(row, receipt_model):
                raise ValueError('A first visit cannot modify an earlier receipt')
        for row in session.new:
            if not isinstance(row, receipt_model):
                continue
            tx = session.get_transaction()
            report = json.loads(row.report_json)
            if (tx in pending or session.in_nested_transaction() or len(committed) >= len(EXPECTED_DOCS)
                    or row.document_id != EXPECTED_DOCS[len(committed)]
                    or row.source_generation != 1 or row.publish_since != '2026-10-07'
                    or row.status not in ('published', 'waiting', 'held', 'existing')
                    or report.get('status') != row.status or report.get('feed_events') != 0
                    or report.get('email_deliveries', 0) != 0 or report.get('event_ids')
                    or report.get('holder_event_ids') or (row.status != 'held'
                    and (report.get('derived_state') not in ('waiting_complete_prior_quarter','waiting_verified_prior_quarter',
                      'waiting_distribution_treatment','waiting_equity_symbol_mapping','waiting_symbol_transition',
                      'waiting_security_transition','published','existing_pipeline_unchanged') if row.document_id in CURRENT
                      else report.get('derived_state') != 'historical_no_alerts'))):
                raise ValueError('Unexpected filing or publication effects')
            pending[tx] = row.document_id

    @event.listens_for(db, 'after_commit')
    def record_commit(session):
        tx = session.get_transaction()
        if not session.in_nested_transaction() and tx in pending:
            successful.add(tx)

    @event.listens_for(db, 'after_transaction_end')
    def yield_database(session, tx):
        doc = pending.pop(tx, None)
        if tx not in successful:
            return
        successful.remove(tx)
        committed.append(doc)
        _times.append(time.monotonic())
        if session.in_transaction():
            raise RuntimeError('Transaction still active at pacing boundary')
        if len(committed) < len(EXPECTED_DOCS):
            sleep(YIELD_SECONDS)
    return committed


def drain(db, identifiers, limit):
    from sqlalchemy import select
    from app.services.direct_13f_queue import enqueue,resume,slots
    def check(stage):
        check_write_time()
        return permit().check()
    if limit!=len(EXPECTED_DOCS):
        raise ValueError('Wrong publication limit')
    remaining=list(EXPECTED_DOCS)
    partial=False
    while remaining:
        check('ownership')
        rows=db.execute(select(slots.c.document_id, slots.c.plan).where(
            slots.c.document_id.in_(remaining))).all()
        known=dict(rows)
        if len(known)!=len(rows):
            raise ValueError('Ambiguous prior queue')
        plan=known.get(remaining[0])
        if plan:
            segment=list(db.scalars(select(slots.c.document_id).where(
                slots.c.plan==plan, slots.c.receipt_id.is_(None)).order_by(slots.c.ordinal).limit(len(remaining))))
            if not segment or segment!=remaining[:len(segment)]:
                raise ValueError('Resume order changed')
            db.rollback()
        else:
            segment=remaining[:next((i for i,x in enumerate(remaining) if x in known), len(remaining))]
            db.rollback()
            plan=enqueue(db, ids=segment, identifier_documents=identifiers, check=check)
        result=resume(db,plan=plan,identifier_documents=identifiers,check=check,limit=len(segment),
                      change_guard=os.environ.get("WALNUT_13F_CHANGE_GUARD") == "1")
        if result['processed']!=len(segment):
            raise ValueError('Incomplete queue segment')
        partial |= bool(set(result['counts']) & {'waiting','held'})
        del remaining[:len(segment)]
    return publication_summary(dict(status='partial' if partial else 'ok',processed=limit,
                                    feed_events=0,email_deliveries=0))


def publish_once(limit):
    """Same selected-source publisher and locks as the existing CLI, small output."""
    permit().check(between=True)
    command(limit)  # Apply the same explicit limit bound before touching data.
    from app.background_job_guard import check_background_job_guard
    from app.db import SessionLocal
    from app.jobs.collect_direct_feeds import collector_lock
    from app.services.direct_13f_identifiers import load_staged_identifiers
    from app.services.feed_source_control import FeedSourceMismatch, FeedWriterBusy
    guard = check_background_job_guard('direct-13f-publication')
    if not guard.proceed:
        return {'status': 'skipped', 'reason': guard.reason}
    try:
        with collector_lock(recover_orphaned=False) as acquired:
            if not acquired:
                return {'status': 'skipped', 'reason': 'source_collection_active'}
            with SessionLocal() as db:
                # Repeat inside publication ownership, before entering the publisher.
                verify_sources(db)
                prepared_proof(db)
                transfer_mode = "transfer_sha256" in PLAN
                identifiers = load_staged_identifiers(db, '/app/config/sec_13f_identifiers.json')
                from app.services.direct_feed_worker import DirectFeedPublication
                permit().install(db)
                commits = install_pacing(db, DirectFeedPublication)
                db.rollback()
                if transfer_mode:
                    from transfer import publish
                    def check(stage):
                        check_write_time()
                        return permit().check()
                    summary = publication_summary(publish(db, PLAN, identifiers, limit, check))
                else:
                    summary = drain(db,identifiers,limit)
                if summary['processed'] != len(commits) or summary['feed_events']:
                    raise ValueError('Receipt count or event mismatch')
                summary['commit_gaps']=[round(b-a,6) for a,b in zip(_times,_times[1:])]
                return summary
    except (FeedSourceMismatch, FeedWriterBusy) as exc:
        return {'status': 'skipped', 'reason': type(exc).__name__}


def guarded_chunks(prepare_chunks, session_factory, checkpoint):
    try:
        return prepare_chunks(session_factory, checkpoint=checkpoint)
    except Exception as exc:
        # SQLSTATE 57014 includes operator cancellation. Never retry it.
        if getattr(getattr(exc, 'orig', None), 'sqlstate', None) == '57014':
            return {'status': 'query_cancelled'}
        raise


PINNED_INPUTS = PLAN['pending']
MISSING_SQL = "select d.id,r.id,d.content_hash,octet_length(r.source_bytes),d.metadata_json::jsonb->>'filing_date',r.xmin::text || ':' || r.ctid::text || ':' || r.tableoid::text,encode(sha256(r.source_bytes),'hex') from direct_feed_documents d join direct_feed_revisions r on r.document_id=d.id and r.content_hash=d.content_hash left join prepared_13f_parses p on p.document_id=d.id left join direct_feed_publications f on f.document_id=d.id where d.feed='sec_13f' and d.status='parsed' and p.document_id is null and f.id is null order by d.id limit 26"
PENDING_SQL = "select count(*) filter(where p.document_id is null) unprepared,count(*) filter(where p.revision_id is distinct from r.id) changed,count(*) filter(where p.source_token is distinct from r.xmin::text || ':' || r.ctid::text || ':' || r.tableoid::text) stale_token,count(*) filter(where r.id is null) no_original, sum(octet_length(r.source_bytes)) original_bytes,sum(octet_length(p.payload_json)) prepared_bytes from direct_feed_documents d left join direct_feed_revisions r on r.document_id=d.id and r.content_hash=d.content_hash left join prepared_13f_parses p on p.document_id=d.id where d.feed='sec_13f' and d.status='parsed'"
XID_SQL = 'select count(*) from prepared_13f_parses where verified_xid>txid_snapshot_xmax(txid_current_snapshot()) or txid_snapshot_xmax(txid_current_snapshot())-verified_xid>=1000000000'
def validate_sources(pending, xid, missing, allow_preparation):
    rows=[list(row) for row in missing]
    count=len(rows)
    if xid or tuple(pending[:4])!=(count,count,count,0):
        raise RuntimeError('Unknown original, stale source or transaction identity')
    if count and (not allow_preparation or rows!=PINNED_INPUTS):
        raise RuntimeError('Preparation must finish before publication')
    if allow_preparation and rows!=PINNED_INPUTS:
        raise RuntimeError('Preparation scope changed')
    return count

EXPECTED_PREPARED=list(map(tuple,PLAN['prepared']))
def prepared_proof(db):
    from sqlalchemy import text
    if not EXPECTED_PREPARED:return
    rows=db.execute(text('''select document_id,revision_id,source_token,parser_version,payload_sha256,octet_length(payload_json)
          from prepared_13f_parses where document_id in ('''+','.join(str(m[0]) for m in EXPECTED_PREPARED)+''') order by document_id''')).all()
    if list(map(tuple,rows))!=EXPECTED_PREPARED:
        raise RuntimeError('Prepared evidence drift')

def verify_sources(db,allow_preparation=False):
    query=db.connection().exec_driver_sql
    return validate_sources(query(PENDING_SQL).one(),query(XID_SQL).scalar_one(),query(MISSING_SQL).all(),allow_preparation)

def prepare_once():
    """Prepare new/changed originals under the existing bounded chunk contract.

    The supervisor's PostgreSQL singleton replaces the API's local queue
    ownership; the shared collector and preparation locks remain mandatory.
    """
    import resource
    from app.background_job_guard import check_background_job_guard
    from app.db import SessionLocal
    from app.jobs.collect_direct_feeds import collector_lock
    from app.jobs.prepare_direct_13f_peers import (
        prepare_chunks, _stop_for_work_budget, PreparationMemoryHold,
    )
    guard = check_background_job_guard('direct-13f-peer-preparation')
    if not guard.proceed:
        return {'status': 'skipped', 'reason': guard.reason}
    started, cpu = time.monotonic(), time.process_time()
    def checkpoint():
        if time.monotonic() - started > 60 or time.process_time() - cpu > 45:
            _stop_for_work_budget()
        if not resource_ok(os.getpid()):
            raise PreparationMemoryHold('memory_headroom')
    signal.signal(signal.SIGALRM, _stop_for_work_budget)
    signal.signal(signal.SIGXCPU, _stop_for_work_budget)
    resource.setrlimit(resource.RLIMIT_CPU, (60, 65))
    signal.alarm(70)
    try:
        with collector_lock(recover_orphaned=False) as acquired:
            if not acquired:
                return {'status': 'skipped', 'reason': 'source_collection_active'}
            with SessionLocal() as pre:
                number=int(os.environ['WALNUT_NIGHT_BATCH'])
                if select_batch(number)!=EXPECTED_DOCS:raise RuntimeError('Unexpected preparation group')
                if number==1:
                    verify_sources(pre,allow_preparation=True)
                else:
                    verify_sources(pre)
                    prepared_proof(pre)
                if "transfer_sha256" in PLAN:
                    # An approved transfer cannot start an unrelated preparation sweep.
                    verify_sources(pre)
                    permit().check()
                    return {"status":"ok","processed":0,"feed_events":0,"email_deliveries":0}
            def checked_session():
                permit().check(between=True)
                session=SessionLocal()
                permit().install(session)
                return session
            result = guarded_chunks(prepare_chunks, checked_session, checkpoint)
            if result.get('status') == 'sweep_complete':
                with SessionLocal() as post:
                    verify_sources(post)
                    prepared_proof(post)
        if result['status'] != 'sweep_complete':
            return {'status': 'skipped', 'reason': 'preparation_' + result['status']}
        return {'status': 'ok', 'processed': result['processed'],
                'feed_events': 0, 'email_deliveries': 0}
    finally:
        signal.alarm(0)


def run_child(cmd, *, deadline, stopped, journal, state):
    """Supervise preparation and publication identically; always reap the child."""
    if stopped() or time.monotonic() >= deadline:
        state['status'] = 'window_stopped'
        return None
    child = None
    try:
        with tempfile.TemporaryDirectory(prefix='walnut-publisher-') as directory:
            output = Path(directory) / 'result.txt'
            with output.open('w') as stream:
                child = subprocess.Popen(cmd, cwd='/app', env=child_environment(os.environ),
                    stdout=stream, start_new_session=True, preexec_fn=limits)
                state.update(status='running', child_pid=child.pid)
                journal.save(state)
                def heartbeat(sample):
                    state['health'] = sample
                    state['heartbeat'] = datetime.now(timezone.utc).isoformat()
                    journal.save(state)
                hold = monitor(child, deadline=deadline, stop_requested=stopped, heartbeat=heartbeat)
                terminate(child)
            if hold:
                state.update(status=hold, exit_code=child.returncode)
                return None
            state['child_diagnostic'] = child_diagnostic(output, child.returncode)
            journal.save(state)
            result = result_from_output(output, child.returncode)
            if result['status'] == 'skipped':
                state.update(status='admission_hold', admission=result)
                return None
            return result
    finally:
        if child is not None:
            terminate(child)


def run_admitted_child(cmd, *, deadline, stopped, journal, state):
    """Wait only for an explicitly unacquired source lock, never retry work.

    The existing child returns this receipt before preparation/publication.
    Other holds, failures and uncertain outcomes remain terminal. The same
    process, run identity, batch limit and absolute deadline remain in force.
    """
    wait_seconds = state.get('source_wait_seconds', 300)
    if type(wait_seconds) is not int or not 1 <= wait_seconds <= 900:
        raise ValueError('Source wait exceeds reviewed phase bound')
    remaining_wait = 1800 - state.get('timing', {}).get('source_lock_wait_seconds', 0.0)
    if remaining_wait <= 0:
        state['status'] = 'source_wait_budget_exhausted'
        return None
    wait_until = min(deadline, time.monotonic() + min(wait_seconds, remaining_wait))
    attempts = (wait_seconds + 29) // 30
    for attempt in range(attempts + 1):
        child_started = time.monotonic()
        try:
            result = run_child(cmd, deadline=deadline, stopped=stopped,
                               journal=journal, state=state)
        finally:
            elapsed = max(0.0, time.monotonic() - child_started)
            lock_busy = (state.get('status') == 'admission_hold' and state.get('admission')
                         == {'status': 'skipped', 'reason': 'source_collection_active'})
            category = 'source_admission_attempt_seconds' if lock_busy else 'child_processing_seconds'
            timing = state.setdefault('timing', {})
            timing[category] = round(timing.get(category, 0.0) + elapsed, 6)
            if not lock_busy:
                phase_key = state.get('phase', 'unknown') + '_child_seconds'
                timing[phase_key] = round(timing.get(phase_key, 0.0) + elapsed, 6)
            journal.save(state)
        if result is not None:
            return result
        if (state.get('status') != 'admission_hold'
                or state.get('admission') != {'status': 'skipped', 'reason': 'source_collection_active'}
                or attempt == attempts):
            return None
        state.update(status='waiting_for_source', child_pid=None)
        state['source_admission_waits'] = state.get('source_admission_waits', 0) + 1
        journal.save(state)
        while True:
            for _ in range(30):
                if stopped() or time.monotonic() >= deadline:
                    state['status'] = 'window_stopped'
                    return None
                if time.monotonic() >= wait_until:
                    state['status'] = ('source_wait_budget_exhausted' if
                        state.get('timing', {}).get('source_lock_wait_seconds', 0.0) >= 1800
                        else 'source_admission_wait_exhausted')
                    return None
                sleep_started = time.monotonic()
                try:
                    time.sleep(1)
                finally:
                    timing = state.setdefault('timing', {})
                    timing['source_lock_wait_seconds'] = round(timing.get('source_lock_wait_seconds', 0.0)
                        + max(0.0, time.monotonic() - sleep_started), 6)
            if stopped() or time.monotonic() >= deadline:
                state['status'] = 'window_stopped'
                return None
            if time.monotonic() >= wait_until:
                state['status'] = ('source_wait_budget_exhausted' if
                    state.get('timing', {}).get('source_lock_wait_seconds', 0.0) >= 1800
                    else 'source_admission_wait_exhausted')
                return None
            if not resource_ok(os.getpid()):
                state['status'] = 'resource_hold'
                return None
            state['health'] = health()
            if not state['health']['healthy']:
                state['status'] = 'public_latency_hold'
                return None
            source_busy = journal.source_collection_active()
            state['source_lock_observations'] = state.get('source_lock_observations', 0) + 1
            journal.save(state)
            if not source_busy:
                break
            # Wait without repeatedly importing/parsing application code in a
            # child that cannot acquire collection ownership. A release is
            # advisory only; the child must still acquire the real source lock.
        state.pop('admission', None)
        journal.save(state)
    return None


def run_prepared_batch(limit, *, deadline, stopped, journal, state):
    state.update(status='launching', phase='preparation')
    journal.save(state)
    prepared = run_admitted_child([sys.executable, str(Path(__file__).resolve()), '--prepare-child'],
        deadline=deadline, stopped=stopped, journal=journal, state=state)
    if prepared is None:
        return None
    state.update(status='launching', phase='publication', preparation=prepared)
    journal.save(state)
    result = run_admitted_child(command(limit), deadline=deadline, stopped=stopped, journal=journal, state=state)
    if result is not None and 'commit_gaps' not in result:raise RuntimeError('Missing timing proof')
    return dict(prepared=prepared['processed'], **result) if result is not None else None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--deadline', required=True)
    parser.add_argument('--expected-parser', required=True)
    parser.add_argument('--max-batches', type=int, default=197)
    parser.add_argument('--limit', type=int, default=100)
    parser.add_argument('--source-wait-seconds', type=int, default=300)
    args = parser.parse_args(argv)
    if args.run_id != RUN or args.max_batches != len(GROUPS) or args.limit != len(EXPECTED_DOCS):
        parser.error('This qualification is limited to the sealed overnight batch count')
    if not re.fullmatch(r'[a-z0-9-]{1,80}', args.run_id):
        parser.error('Invalid run identity')
    if not 1 <= args.max_batches <= 197:
        parser.error('Batch count exceeds reviewed window')
    command(args.limit)
    if not 1 <= args.source_wait_seconds <= 900:
        parser.error('Source wait must be between one and 900 seconds')
    remaining = (datetime.fromisoformat(args.deadline) - datetime.now(timezone.utc)).total_seconds()
    if not allowed(datetime.now(timezone.utc),datetime.fromisoformat(args.deadline)):
        parser.error('Outside approved window')
    os.environ['WALNUT_NIGHT_END']=args.deadline
    if not 0 < remaining <= 25080:
        parser.error('Supply a future deadline within the approved window')
    if os.getenv('FLY_MACHINE_ID', '') in ('', API_MACHINE):
        raise RuntimeError('Requires a separate Fly machine')
    if os.getenv('FMP_PROVIDER_DISABLED') != '1':
        raise RuntimeError('FMP must remain disabled')
    if os.getenv('COMBINED_SCHEDULER_ENABLED', '').lower() == 'true':
        raise RuntimeError('Worker must not run the combined scheduler')
    # Parent only imports application code to qualify the exact installed parser.
    os.environ.update(child_environment(os.environ))
    sys.path.insert(0, '/app')
    from app.services.direct_13f_preparation import parser_version
    if parser_version() != args.expected_parser:
        raise RuntimeError('Prepared parser changed')
    import psycopg
    url = os.environ['DATABASE_URL'].replace('postgresql+psycopg://', 'postgresql://', 1)
    deadline = time.monotonic() + (datetime.fromisoformat(args.deadline)-datetime.now(timezone.utc)).total_seconds()
    stopped = False
    def request_stop(*_):
        nonlocal stopped
        stopped = True
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    state = dict(status='claimed', run_id=args.run_id, machine=os.environ['FLY_MACHINE_ID'],
                 deadline=args.deadline, batches=[], provider_requests=0, customer_sends=0,
                 source_wait_seconds=args.source_wait_seconds, source_wait_budget_seconds=1800)
    with psycopg.connect(url, autocommit=True, connect_timeout=5,
                         application_name='walnut:isolated-publication-supervisor',
                         options='-c statement_timeout=5000 -c lock_timeout=2000') as db:
        journal = Journal(db, args.run_id)
        until=min(deadline,time.monotonic()+60)
        while not Path('/tmp/w1-permit.json').exists() and time.monotonic()<until and not stopped:
            time.sleep(.2)
        if stopped:raise RuntimeError('operator stop')
        permit().check(between=True)
        journal.claim(state)
        try:
            for number in range(1, args.max_batches + 1):
                if stopped or time.monotonic() >= deadline:
                    state['status'] = 'window_stopped'
                    break
                permit().check(between=True)
                sample = health()
                state['health'] = sample
                if not sample['healthy']:
                    state['status'] = 'public_latency_hold'
                    break
                if deadline-time.monotonic() < 260:
                    state['status']='window_stopped'
                    break
                os.environ['WALNUT_NIGHT_BATCH']=str(number)
                state['batch'] = number
                result = run_prepared_batch(len(select_batch(number)), deadline=deadline,
                    stopped=lambda: stopped, journal=journal, state=state)
                if result is None:
                    break
                if result['processed'] != len(select_batch(number)):
                    state['status']='partial_batch_hold'
                    break
                state['batches'].append(dict(batch=number, **result))
                state.update(status='between_batches', child_pid=None)
                journal.save(state)
                if result['processed'] == 0:
                    state['status'] = 'untouched_backlog_complete'
                    break
                # Yield database capacity and allow operator cancellation between batches.
                for _ in range(30):
                    if stopped or time.monotonic() >= deadline:
                        break
                    time.sleep(1)
            else:
                state['status'] = 'batch_cap_reached'
        except BaseException as exc:
            state.update(status='held', error=type(exc).__name__)
            raise
        finally:
            state['finished_at'] = datetime.now(timezone.utc).isoformat()
            journal.save(state)
            print(json.dumps(state), flush=True)
    # Machine restart policy must be "no"; exiting ends billable compute.


if __name__ == '__main__':
    if sys.argv[1:2] in (['--prepare-child'],['--publish-child']):
        check_write_time()
        permit().check(between=True)
        # Child has an independent wall-clock cutoff even if the supervisor is lost.
        remaining=(datetime.fromisoformat(os.environ['WALNUT_NIGHT_END'])-datetime.now(timezone.utc)).total_seconds()
        if remaining<=75:raise SystemExit('Insufficient time for safe child')
        signal.alarm(int(remaining))
    if sys.argv[1:] == ['--prepare-child']:
        sys.path.insert(0, '/app')
        print(json.dumps(prepare_once()), flush=True)
    elif len(sys.argv) == 3 and sys.argv[1] == '--publish-child':
        sys.path.insert(0, '/app')
        print(json.dumps(publish_once(int(sys.argv[2]))), flush=True)
    else:
        main()
