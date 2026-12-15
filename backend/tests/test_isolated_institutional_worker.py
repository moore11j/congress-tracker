import importlib.util
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
import uuid

import pytest

spec = importlib.util.spec_from_file_location('isolated_worker', Path(__file__).parents[1] / 'scripts/isolated_institutional_worker.py')
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


def test_health_checks_completed_response_and_rejects_slow_or_failed_pages():
    class Response:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def read(self, bound): return b'{}'
    ticks = iter([0, 0.5, 1, 6])
    assert not worker.health(lambda *a, **k: Response(), lambda: next(ticks))['healthy']
    def fail(*a, **k): raise TimeoutError()
    assert not worker.health(fail)['healthy']


@pytest.mark.parametrize('reason', ['public_latency_hold', 'resource_hold', 'operator_stop', 'window_expired', 'batch_timeout'])
def test_monitor_stops_active_batch_for_each_guard(reason):
    ticks = iter([0, 1201] if reason == 'batch_timeout' else [0, 2])
    heartbeats = []
    child = SimpleNamespace(pid=123, poll=lambda: None)
    actual = worker.monitor(child, deadline=1 if reason == 'window_expired' else 2000,
        stop_requested=lambda: reason == 'operator_stop', heartbeat=heartbeats.append,
        probe=lambda: {'healthy': reason != 'public_latency_hold'},
        resources=lambda pid: reason != 'resource_hold', clock=lambda: next(ticks))
    assert actual == reason
    assert len(heartbeats) == (1 if reason == 'public_latency_hold' else 0)


def test_finished_child_does_not_trigger_new_database_or_health_work():
    assert worker.monitor(SimpleNamespace(poll=lambda: 0), deadline=20,
        stop_requested=lambda: False, heartbeat=lambda _: pytest.fail('finished heartbeat'),
        probe=lambda: pytest.fail('finished probe')) is None


@pytest.mark.parametrize('exit_code,size,reason',[(-24,10,'cpu_limit'),(-15,10,'child_exit'),
    (0,1_000_001,'output_limit'),(1,10,'receipt_requires_validation')])
def test_durable_diagnostic_distinguishes_failures_without_exposing_output(tmp_path,exit_code,size,reason):
    path=tmp_path/'output';path.write_text('s'*size)
    assert worker.child_diagnostic(path,exit_code)==dict(exit_code=exit_code,output_bytes=size,reason=reason)


def test_resource_hold_includes_memory_headroom_and_missing_process(tmp_path):
    (tmp_path / '42').mkdir()
    (tmp_path / '42/status').write_text('VmRSS:\t512000 kB\n')
    (tmp_path / 'meminfo').write_text('MemAvailable: 900000 kB\n')
    assert worker.resource_ok(42, tmp_path)
    (tmp_path / 'meminfo').write_text('MemAvailable: 700000 kB\n')
    assert not worker.resource_ok(42, tmp_path)
    assert not worker.resource_ok(99, tmp_path)


def test_existing_publisher_is_first_visits_only_and_connection_limits_are_explicit():
    cmd = worker.command(100)
    assert '--include-waiting' not in cmd and '--retry-waiting' not in cmd
    assert cmd[2:] == ['--publish-child', '100']
    env = worker.child_environment({'CRON_DB_POOL_SIZE': '9', 'FMP_PROVIDER_DISABLED': '0'})
    assert env['CRON_DB_POOL_SIZE'] == env['DB_POOL_SIZE'] == '1'
    assert env['CRON_DB_MAX_OVERFLOW'] == env['DB_MAX_OVERFLOW'] == '0'
    assert env['COMBINED_SCHEDULER_ENABLED'] == 'false'
    assert env['FMP_PROVIDER_DISABLED'] == '1'
    assert 'lock_timeout=2000' in env['PGOPTIONS']
    with pytest.raises(ValueError): worker.command(101)


def test_admission_or_failed_child_requires_reconciliation(tmp_path):
    result = tmp_path / 'result.txt'
    result.write_text(json.dumps({'status': 'skipped', 'reason': 'source_collection_active'}, indent=2))
    assert worker.result_from_output(result, 0) == {'status': 'skipped', 'reason': 'source_collection_active'}
    result.write_text(json.dumps({'job': 'direct-13f-publication', 'proceed': False, 'reason': 'db_active_connection_pressure'}))
    assert worker.result_from_output(result, 0)['reason'] == 'db_active_connection_pressure'
    result.write_text('Starting publication\n' + json.dumps({'status': 'partial', 'processed': 20, 'feed_events': 0, 'email_deliveries': 0}, indent=2) + '\nFinished\n')
    assert worker.result_from_output(result, 1)['processed'] == 20
    with pytest.raises(ValueError): worker.result_from_output(result, -15)
    result.write_text(result.read_text() + json.dumps({'status': 'ok', 'processed': 3}))
    with pytest.raises(ValueError, match='unambiguous'): worker.result_from_output(result, 0)


def test_owned_child_is_terminated_and_reaped(monkeypatch):
    killed = []
    waits = []
    child = SimpleNamespace(pid=42, poll=lambda: None, wait=lambda timeout: waits.append(timeout))
    monkeypatch.setattr(worker.os, 'killpg', lambda pid, sig: killed.append(pid), raising=False)
    worker.terminate(child)
    assert killed == [42] and waits == [10]


@pytest.mark.parametrize('prepared', [None, {'status': 'ok', 'processed': 6}])
def test_preparation_hold_never_launches_publication(monkeypatch, prepared):
    calls = []
    def run(cmd, **kwargs):
        calls.append(cmd)
        return prepared if len(calls) == 1 else {'status': 'ok', 'processed': 20}
    monkeypatch.setattr(worker, 'run_child', run)
    result = worker.run_prepared_batch(20, deadline=100, stopped=lambda: False,
        journal=SimpleNamespace(source_collection_active=lambda: False, save=lambda state: None), state={})
    assert calls[0][-1] == '--prepare-child'
    if prepared is None:
        assert result is None and len(calls) == 1
    else:
        assert calls[1] == worker.command(20)
        assert result['prepared'] == 6 and result['processed'] == 20


def test_expired_window_cannot_launch_next_phase(monkeypatch):
    monkeypatch.setattr(worker.subprocess, 'Popen', lambda *a, **k: pytest.fail('expired launch'))
    state = {}
    assert worker.run_child([], deadline=0, stopped=lambda: False,
        journal=None, state=state) is None
    assert state['status'] == 'window_stopped'


def test_large_durable_reports_are_excluded_from_completion_output(tmp_path):
    result = {'status': 'partial', 'processed': 20, 'feed_events': 0,
              'email_deliveries': 0, 'results': [{'source_proof': 'x' * 10_383_373}]}
    summary = worker.publication_summary(result)
    assert len(json.dumps(summary)) < 150
    assert result['results'][0]['source_proof']  # Existing detailed report untouched.
    path = tmp_path / 'summary.json'
    path.write_text(json.dumps(summary))
    assert worker.result_from_output(path, 0) == summary
    result['email_deliveries'] = 1
    with pytest.raises(ValueError, match='must not send'): worker.publication_summary(result)


def test_postgres_singleton_receipts_survive_disconnect_and_reject_duplicate_run():
    url = os.getenv('INSTITUTIONAL_TEST_POSTGRES_URL')
    if not url:
        pytest.skip('Requires isolated PostgreSQL')
    import psycopg
    url = url.replace('postgresql+psycopg://', 'postgresql://', 1)
    schema = 'worker_' + uuid.uuid4().hex
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute('CREATE SCHEMA ' + schema)
        try:
            admin.execute('CREATE TABLE ' + schema + '.insights_snapshots (kind text primary key,payload_json text,source text,fetched_at timestamptz,updated_at timestamptz)')
            options = '-c search_path=' + schema
            with psycopg.connect(url, autocommit=True, options=options) as first:
                journal = worker.Journal(first, 'test-one')
                journal.claim({'status': 'launching'})
                with psycopg.connect(url, autocommit=True, options=options) as second:
                    with pytest.raises(RuntimeError, match='Another isolated'):
                        worker.Journal(second, 'test-two').claim({})
                journal.save({'status': 'public_latency_hold', 'processed': 3})
            with psycopg.connect(url, autocommit=True, options=options) as resumed:
                saved = resumed.execute('SELECT payload_json FROM insights_snapshots').fetchone()[0]
                assert json.loads(saved) == {'status': 'public_latency_hold', 'processed': 3}
                with pytest.raises(RuntimeError, match='Run ID already exists'):
                    worker.Journal(resumed, 'test-one').claim({})
        finally:
            admin.execute('DROP SCHEMA ' + schema + ' CASCADE')


@pytest.mark.parametrize('stop_reason', ['clear', 'busy', 'operator', 'deadline', 'memory', 'latency', 'other_hold', 'uncertain'])
def test_source_wait_is_bounded_and_never_retries_other_holds(monkeypatch, stop_reason):
    now = [0.0]
    calls = []
    saved = []
    state = {}
    expected = {'status': 'ok', 'processed': 20}
    def run(cmd, **kwargs):
        calls.append(cmd)
        if len(calls) > 1 and stop_reason == 'clear':
            return expected
        state.update(status='admission_hold', admission={'status': 'skipped', 'reason': 'source_collection_active'})
        if stop_reason == 'other_hold':
            state['admission']['reason'] = 'db_active_connection_pressure'
        if stop_reason == 'uncertain':
            state['status'] = 'held'
        return None
    monkeypatch.setattr(worker, 'run_child', run)
    monkeypatch.setattr(worker.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(worker.time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(worker, 'resource_ok', lambda pid: stop_reason != 'memory')
    monkeypatch.setattr(worker, 'health', lambda: {'healthy': stop_reason != 'latency'})
    result = worker.run_admitted_child(['unchanged-child'], deadline=5 if stop_reason == 'deadline' else 1000,
        stopped=lambda: stop_reason == 'operator', journal=SimpleNamespace(source_collection_active=lambda: False, save=lambda x: saved.append(dict(x))), state=state)
    if stop_reason == 'clear':
        assert result == expected and len(calls) == 2 and now[0] == 30
        assert 'admission' not in state
    else:
        assert result is None
        assert now[0] <= (5 if stop_reason == 'deadline' else 300)
        assert len(calls) == (10 if stop_reason == 'busy' else 1)
    if stop_reason in ('other_hold', 'uncertain'):
        assert now[0] == 0 and len(calls) == 1


def test_source_wait_does_not_repeat_successful_or_partial_publication(monkeypatch):
    calls = []
    def run(cmd, **kwargs):
        calls.append(cmd)
        return {'status': 'partial', 'processed': 7}
    monkeypatch.setattr(worker, 'run_child', run)
    result = worker.run_admitted_child([], deadline=99999999999, stopped=lambda: False,
        journal=SimpleNamespace(source_collection_active=lambda: False, save=lambda _: None), state={})
    assert result['processed'] == 7 and len(calls) == 1


@pytest.mark.parametrize('outcome', ['success', 'failed', 'partial'])
def test_processing_and_lock_wait_timing_are_separate_and_durable(monkeypatch, outcome):
    now = [0.0]; calls = []; saved = []; state = {'phase': 'publication'}
    def run(cmd, **kwargs):
        calls.append(cmd);now[0] += 2
        if len(calls) == 1:
            state.update(status='admission_hold', admission={'status':'skipped','reason':'source_collection_active'})
            return None
        state['status'] = 'running'
        if outcome == 'failed':
            raise ValueError('uncertain receipt')
        return {'status': 'partial' if outcome == 'partial' else 'ok', 'processed': 1}
    monkeypatch.setattr(worker, 'run_child', run)
    monkeypatch.setattr(worker.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(worker.time, 'sleep', lambda n: now.__setitem__(0, now[0] + n))
    monkeypatch.setattr(worker, 'resource_ok', lambda pid: True)
    monkeypatch.setattr(worker, 'health', lambda: {'healthy': True})
    def execute():
        return worker.run_admitted_child([],deadline=400,stopped=lambda:False,
            journal=SimpleNamespace(source_collection_active=lambda: False, save=lambda s: saved.append(json.loads(json.dumps(s)))),state=state)
    if outcome == 'failed':
        with pytest.raises(ValueError):execute()
    else:
        assert execute()['processed'] == 1
    assert len(calls)==2
    assert saved[-1]['timing']=={'source_admission_attempt_seconds':2.0,
        'source_lock_wait_seconds':30.0,'child_processing_seconds':2.0,'publication_child_seconds':2.0}


@pytest.mark.parametrize('clear_after,expected_calls,expected_time,status', [
    (360, 2, 360, 'running'), (9999, 1, 900, 'source_admission_wait_exhausted')])
def test_busy_collector_is_observed_without_relaunching_children(monkeypatch, clear_after, expected_calls, expected_time, status):
    now=[0.0]; calls=[]; state={'source_wait_seconds':900}
    def child(*args, **kwargs):
        calls.append(now[0])
        if now[0]>=clear_after:
            state['status']='running'
            return {'status':'ok','processed':20}
        state.update(status='admission_hold',admission={'status':'skipped','reason':'source_collection_active'})
    monkeypatch.setattr(worker,'run_child',child)
    monkeypatch.setattr(worker.time,'monotonic',lambda:now[0])
    monkeypatch.setattr(worker.time,'sleep',lambda n:now.__setitem__(0,now[0]+n))
    monkeypatch.setattr(worker,'resource_ok',lambda _:True)
    monkeypatch.setattr(worker,'health',lambda:{'healthy':True})
    journal=SimpleNamespace(save=lambda _:None,source_collection_active=lambda:now[0]<clear_after)
    worker.run_admitted_child([],deadline=2000,stopped=lambda:False,journal=journal,state=state)
    assert len(calls)==expected_calls and now[0]==expected_time and state['status']==status
    assert state['timing']['source_lock_wait_seconds']==expected_time


def test_cumulative_source_wait_budget_cannot_reset_between_phases(monkeypatch):
    now=[0.0]; calls=[]
    state={'source_wait_seconds':900,'timing':{'source_lock_wait_seconds':1790.0}}
    def child(*args,**kwargs):
        calls.append(1)
        state.update(status='admission_hold',admission={'status':'skipped','reason':'source_collection_active'})
    monkeypatch.setattr(worker,'run_child',child)
    monkeypatch.setattr(worker.time,'monotonic',lambda:now[0])
    monkeypatch.setattr(worker.time,'sleep',lambda n:now.__setitem__(0,now[0]+n))
    journal=SimpleNamespace(save=lambda _:None,source_collection_active=lambda:True)
    worker.run_admitted_child([],deadline=9999,stopped=lambda:False,journal=journal,state=state)
    assert now[0]==10 and len(calls)==1
    assert state['status']=='source_wait_budget_exhausted'
    worker.run_admitted_child([],deadline=9999,stopped=lambda:False,journal=journal,state=state)
    assert len(calls)==1


@pytest.mark.parametrize('seconds',[0,901,True])
def test_source_wait_rejects_unqualified_bound(seconds):
    with pytest.raises(ValueError):
        worker.run_admitted_child([],deadline=9999,stopped=lambda:False,journal=None,
            state={'source_wait_seconds':seconds})


def test_postgres_source_observation_neither_acquires_nor_releases_collector_lock():
    url=os.getenv('INSTITUTIONAL_TEST_POSTGRES_URL')
    if not url:
        pytest.skip('Requires isolated PostgreSQL')
    import psycopg
    url=url.replace('postgresql+psycopg://','postgresql://',1)
    with psycopg.connect(url,autocommit=True) as owner, psycopg.connect(url,autocommit=True) as observer:
        journal=worker.Journal(observer,'test-observation-only')
        assert not journal.source_collection_active()
        assert owner.execute('SELECT pg_try_advisory_lock(84193647)').fetchone()[0]
        try:
            assert journal.source_collection_active()
            assert journal.source_collection_active()
            assert not observer.execute('SELECT pg_try_advisory_lock(84193647)').fetchone()[0]
        finally:
            assert owner.execute('SELECT pg_advisory_unlock(84193647)').fetchone()[0]
        assert not journal.source_collection_active()


def test_cancelled_preparation_is_terminal_and_sanitized():
    calls = []
    def failed(*args, **kwargs):
        calls.append(1)
        exc = RuntimeError('private statement parameters')
        exc.orig = SimpleNamespace(sqlstate='57014')
        raise exc
    assert worker.guarded_chunks(failed, None, None) == {'status': 'query_cancelled'}
    assert calls == [1]
    with pytest.raises(ZeroDivisionError):
        worker.guarded_chunks(lambda *a, **kw: 1 / 0, None, None)
