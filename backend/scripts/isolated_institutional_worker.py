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
    for url in HEALTH_URLS:
        started = clock()
        try:
            with opener(url, timeout=5) as response:
                # Measure completed responses, but bound memory and input size.
                raw = response.read(2_000_001)
                ok = response.status == 200 and len(raw) <= 2_000_000
        except Exception:
            ok = False
        seconds = clock() - started
        observations.append({'ok': ok and seconds < 5, 'seconds': round(seconds, 3)})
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
    return {key: result[key] for key in ('status', 'processed', 'feed_events', 'email_deliveries')}


class Journal:
    def __init__(self, db, run_id):
        self.db = db
        self.kind = 'institutional_isolated_window_v1:' + run_id

    def claim(self, state):
        if not self.db.execute('SELECT pg_try_advisory_lock(%s)', (LOCK_KEY,)).fetchone()[0]:
            raise RuntimeError('Another isolated worker owns publication')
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


def publish_once(limit):
    """Same selected-source publisher and locks as the existing CLI, small output."""
    command(limit)  # Apply the same explicit limit bound before touching data.
    from app.background_job_guard import check_background_job_guard
    from app.db import SessionLocal
    from app.jobs.collect_direct_feeds import collector_lock
    from app.services.direct_13f_batch import publish_13f_batch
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
                identifiers = load_staged_identifiers(db, '/app/config/sec_13f_identifiers.json')
                return publication_summary(publish_13f_batch(db, identifier_documents=identifiers,
                    limit=limit, retry_waiting=False, include_waiting=False,
                    use_staged_references=True, use_prepared_peers=True))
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
            result = guarded_chunks(prepare_chunks, SessionLocal, checkpoint)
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
    if not re.fullmatch(r'[a-z0-9-]{1,80}', args.run_id):
        parser.error('Invalid run identity')
    if not 1 <= args.max_batches <= 197:
        parser.error('Batch count exceeds reviewed window')
    command(args.limit)
    if not 1 <= args.source_wait_seconds <= 900:
        parser.error('Source wait must be between one and 900 seconds')
    remaining = (datetime.fromisoformat(args.deadline) - datetime.now(timezone.utc)).total_seconds()
    if not 0 < remaining <= 8 * 3600:
        parser.error('Supply a future deadline within eight hours')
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
    deadline = time.monotonic() + remaining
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
        journal.claim(state)
        try:
            for number in range(1, args.max_batches + 1):
                if stopped or time.monotonic() >= deadline:
                    state['status'] = 'window_stopped'
                    break
                sample = health()
                state['health'] = sample
                if not sample['healthy']:
                    state['status'] = 'public_latency_hold'
                    break
                state['batch'] = number
                result = run_prepared_batch(args.limit, deadline=deadline,
                    stopped=lambda: stopped, journal=journal, state=state)
                if result is None:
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
    if sys.argv[1:] == ['--prepare-child']:
        sys.path.insert(0, '/app')
        print(json.dumps(prepare_once()), flush=True)
    elif len(sys.argv) == 3 and sys.argv[1] == '--publish-child':
        sys.path.insert(0, '/app')
        print(json.dumps(publish_once(int(sys.argv[2]))), flush=True)
    else:
        main()
