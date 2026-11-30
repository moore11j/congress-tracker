import importlib.util
from pathlib import Path
import sqlite3
import subprocess

import pytest
from app.jobs import schedule_13f_preparation as trigger


def test_disabled_trigger_does_not_create_a_queue(tmp_path, monkeypatch):
    queue = tmp_path / 'queue.sqlite3'
    monkeypatch.delenv('DIRECT_13F_PEER_PREPARATION_ENABLED', raising=False)
    monkeypatch.setenv('SCHEDULED_QUEUE_PATH', str(queue))
    assert trigger.run() == {'status': 'disabled'}
    assert not queue.exists()


def test_enabled_trigger_uses_fixed_serialized_job_and_coalesces(tmp_path, monkeypatch):
    queue, manifest = tmp_path / 'queue.sqlite3', tmp_path / 'manifest.json'
    manifest.write_text('{}')
    monkeypatch.setenv('DIRECT_13F_PEER_PREPARATION_ENABLED', 'true')
    monkeypatch.setenv('SCHEDULED_QUEUE_PATH', str(queue))
    monkeypatch.setenv('SCHEDULED_MANIFEST_PATH', str(manifest))
    assert trigger.run()['status'] == 'queued'
    with sqlite3.connect(queue) as db:
        first = db.execute('SELECT key,lane,pending_at,runs FROM jobs').fetchall()
    assert first[0][:2] == (trigger.JOB, 'data') and first[0][3] == 0
    trigger.run()
    with sqlite3.connect(queue) as db:
        assert db.execute('SELECT key,lane,pending_at,runs FROM jobs').fetchall() == first


def test_failed_enqueue_is_not_reported_successful(monkeypatch):
    monkeypatch.setenv('DIRECT_13F_PEER_PREPARATION_ENABLED', 'true')
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, args[0])
    monkeypatch.setattr(trigger.subprocess, 'run', fail)
    with pytest.raises(subprocess.CalledProcessError):
        trigger.run()


def test_calendar_uses_data_lane_before_hourly_publication(tmp_path):
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location('schedule_trigger_test', root / 'scripts/scheduled_jobs.py')
    scheduler = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(scheduler)
    cron = (root / 'crontab').read_text()
    line = next(line for line in cron.splitlines() if 'app.jobs.schedule_13f_preparation' in line)
    assert line.split(None, 5)[:5] == ['6-56/10', '*', '*', '*', '*']
    _, manifest = scheduler.compile_schedule(cron, root / 'scripts/scheduled_jobs.py', tmp_path / 'manifest', tmp_path / 'queue')
    entry = next(row for row in manifest.values() if 'app.jobs.schedule_13f_preparation' in row['command'])
    assert entry['lane'] == 'data'
    assert 'DIRECT_13F_PEER_PREPARATION_ENABLED' not in entry['environment']
