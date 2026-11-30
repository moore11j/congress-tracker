"""Keep selected institutional peer preparations current through the existing queue."""
import json
import os
from pathlib import Path
import subprocess
import sys

JOB = 'maintenance-institutional-preparation-v1'


def run():
    if os.getenv('DIRECT_13F_PEER_PREPARATION_ENABLED', 'false').strip().lower() != 'true':
        return {'status': 'disabled'}
    script = Path(__file__).resolve().parents[2] / 'scripts' / 'scheduled_jobs.py'
    subprocess.run([
        sys.executable, str(script),
        '--queue', os.getenv('SCHEDULED_QUEUE_PATH', '/data/scheduled-jobs.sqlite3'),
        '--manifest', os.getenv('SCHEDULED_MANIFEST_PATH', '/tmp/walnut-schedule.json'),
        'enqueue', JOB,
    ], check=True, capture_output=True, text=True, timeout=15)
    return {'status': 'queued', 'job': JOB}


if __name__ == '__main__':
    print(json.dumps(run()), flush=True)
