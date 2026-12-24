FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS runtime
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app FMP_PROVIDER_DISABLED=1 COMBINED_SCHEDULER_ENABLED=false
COPY isolated13f/requirements.txt /worker/requirements.txt
RUN pip install --disable-pip-version-check --no-cache-dir --only-binary=:all: --require-hashes -r /worker/requirements.txt && pip check
COPY app ./app
COPY config ./config
COPY isolated13f/worker.py isolated13f/transfer.py isolated13f/transfer_wire.py isolated13f/transfer_receipts.py ./
COPY isolated13f/offline/common.py isolated13f/offline/packet.py ./
RUN DATABASE_URL=sqlite:// python -c "import transfer, transfer_receipts"
RUN DATABASE_URL=sqlite:// python -c "import ast, pathlib; ast.parse(pathlib.Path('worker.py').read_text()); import app.db"
RUN DATABASE_URL=sqlite:// python -c "from app.jobs.collect_direct_feeds import collector_lock; from app.services import direct_13f_queue; from app.jobs.prepare_direct_13f_peers import prepare_chunks; import importlib.util; assert importlib.util.find_spec('PIL') is None"
CMD ["python","-c","raise SystemExit('No supervised queue invocation')"]

FROM runtime AS contracts
RUN pip install --disable-pip-version-check --no-cache-dir pytest httpx && pip check
COPY tests ./tests
COPY isolated13f/test_runner.py ./tests/test_runner.py
COPY crontab ./crontab
CMD ["python","-m","pytest","-q","tests/test_runner.py","tests/test_direct_13f_queue.py","tests/test_direct_13f_change_guard.py","tests/test_direct_13f_preparation_postgres.py","tests/test_direct_13f_worker.py","tests/test_direct_13f_batch.py","--tb=short","-p","no:cacheprovider"]
