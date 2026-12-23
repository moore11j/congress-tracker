"""Real publisher on disposable PG17. Synthetic SEC originals, no external services."""
from collections import Counter
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import time

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.orm import Session
from sqlalchemy.exc import OperationalError

from app.models import Event, EmailDelivery, InstitutionalPosition, InstitutionalFiling
from app.services import direct_13f_queue as queue
from test_direct_13f_preparation_postgres import (
    pg, preparation, select_feed_source, DirectFeedPublication as Receipt,
    DirectFeedDocument as Doc, DirectFeedRevision as Revision,
)
from test_direct_13f_publication import document, CIK


def original(i, count):
    # Group by quarter to exercise a mixed historical inventory.
    period = (i - 1) * 12 // count if count >= 1000 else 0
    year = 2023 + period // 4
    month = (period % 4 + 1) * 3
    day = 31 if month in (3, 12) else 30
    filed = date(year + int(month == 12), month % 12 + 1, 24).isoformat()
    cik = f"{5000000+i:010d}"
    rows = [("000361105", 100, 1000 if i % 10 else 1000000, "")]
    if i % 10:
        rows += [("000361106", 10, 100, ""), ("000361106", 20, 200, "")]
        if i % 7 == 0:
            rows.append(("037833100", 10, 100, ""))
        if i % 100 == 1:
            rows.extend((str(100000000+j), 100, 1000, "") for j in range(505))
    d = document(serial=i, quarter=2, filed=filed, rows=rows)
    raw = d["raw"].replace(CIK.encode(), cik.encode()).replace(
        b"06-30-2026", f"{month:02}-{day:02}-{year}".encode())
    meta = d["metadata"]
    meta.update(cik=cik, url=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{meta['key']}.txt")
    digest = hashlib.sha256(raw).hexdigest()
    return (dict(id=i, feed="sec_13f", source_key=meta["key"], source_url=meta["url"],
                 metadata_json=json.dumps(meta), content_hash=digest, status="parsed"),
            dict(id=i, document_id=i, content_hash=digest, source_text="", source_bytes=raw, parsed_json="{}"))


def allow(stage):
    return True


def setup_queue(pg, count):
    queue.queue_metadata.create_all(pg)
    with Session(pg) as db:
        assert db.scalar(text("select current_database()")) == "institutional_preparation_test"
        assert db.scalar(text("select current_schema()")).startswith("prep_")
        select_feed_source(db, feed="sec_13f", provider="sec_edgar", publish_since=date(2026, 10, 7),
                           expected_generation=0, reason="Local disposable queue test")
        for i, (cusip, symbol) in enumerate([("000361105", "AAA"), ("000361106", "BBB")]):
            db.add(InstitutionalPosition(filing_id=990001+i, cik="0000000999", cusip=cusip,
                normalized_symbol=symbol, symbol=symbol, shares=1, value_usd=10, report_year=2022,
                report_quarter=4, filing_date=date(2023, 2, 1)))
        db.commit()
        for start in range(1, count+1, 200):
            docs, revisions = zip(*(original(i, count) for i in range(start, min(start+200, count+1))))
            db.execute(insert(Doc), list(docs))
            db.execute(insert(Revision), list(revisions))
            db.commit()
        for _ in range(count+1):
            result = preparation.advance_preparation(db)
            db.commit()
            if result["status"] == "sweep_complete":
                break
        else:
            pytest.fail("Preparation incomplete")
        return queue.enqueue(db, ids=list(range(1, count+1)), identifier_documents=[],
                             use_staged_references=False, check=allow)


def drain(pg, plan, check=allow, limit=5000, **kw):
    with Session(pg) as db:
        return queue.resume(db, plan=plan, identifier_documents=[], check=check,
                            use_staged_references=False, limit=limit, **kw)


def count_rows(db, model):
    return db.scalar(select(func.count()).select_from(model))


def test_load(pg, monkeypatch):
    def deny(*args, **kwargs):
        pytest.fail("External delivery attempted")
    monkeypatch.setattr("app.services.email_digests._send_digest", deny)
    size = int(os.getenv("QUEUE_TEST_SIZE", "20"))
    assert size in (20, 5000)
    begin = time.monotonic()
    mode = os.environ.get("QUEUE_TEST_GUARD", "full")
    assert mode in ("full", "changes")
    if mode == "changes":
        from app.services.direct_13f_change_guard import provision
        with pg.begin() as conn:
            provision(conn)
    plan = setup_queue(pg, size)
    from sqlalchemy import event
    probes = Counter()

    @event.listens_for(pg, "before_cursor_execute")
    def record_check(conn, cursor, statement, parameters, context, many):
        if "AS documents" in statement and "string_agg" in statement:
            probes["full"] += 1
        if "s.last_value" in statement:
            probes["tokens"] += 1

    def measure_cpu():
        # Disposable Linux cgroup v2 only. Never enable on a shared database.
        if os.getenv("QUEUE_TEST_CGROUP") != "1":
            return None
        with pg.connect() as conn:
            assert conn.scalar(text("select current_database()")) == "institutional_preparation_test"
            raw = conn.scalar(text("select pg_read_file('/sys/fs/cgroup/cpu.stat')"))
            return int(dict(line.split() for line in raw.splitlines())["usage_usec"]) / 1e6

    before_cpu = measure_cpu()
    def visit(*args, **kw):
        return drain(pg, plan, *args, change_guard=mode == "changes", **kw)

    start = time.monotonic()
    print("prepared", size, round(start-begin, 3), flush=True)
    stages = Counter()
    def permit(stage):
        stages[stage] += 1
        return stage != "after_copy" or stages[stage] != 1
    with pytest.raises(RuntimeError, match="permit"):
        visit(permit)
    with Session(pg) as db:
        assert count_rows(db, Receipt) == count_rows(db, InstitutionalFiling) == 0
        assert count_rows(db, InstitutionalPosition) == 2
    observed = []
    cutoff = size // 2
    def committed(doc, status):
        observed.append(doc)
        if doc % 250 == 0:
            print(doc, round(time.monotonic()-start, 2), flush=True)
        if doc == cutoff:
            raise ConnectionError("lost acknowledgement")
    lock_stops = []
    def fresh_local_run():
        # Only this disposable test grants fresh admissions after a lock refusal.
        # Each failed transaction has unwound and closed its session first.
        for _ in range(10):
            try:
                return visit(permit, after_commit=committed)
            except OperationalError as exc:
                if getattr(exc.orig, "sqlstate", None) != "55P03":
                    raise
                lock_stops.append(len(observed))
                print("lock refused", len(observed), flush=True)
                with Session(pg) as db:
                    assert count_rows(db, Receipt) == len(observed)
                time.sleep(1)
        pytest.fail("Persistent PostgreSQL contention")
    with pytest.raises(ConnectionError, match="acknowledgement"):
        fresh_local_run()
    result = fresh_local_run()
    assert result["previous"] == max([cutoff] + lock_stops)
    assert result["processed"] == size-result["previous"] and result["remaining"] == 0
    assert observed == list(range(1, size+1))
    elapsed = time.monotonic()-start
    after_cpu = measure_cpu()
    assert visit() == dict(processed=0, previous=size, remaining=0, counts={})
    with Session(pg) as db:
        assert count_rows(db, Receipt) == size
        assert count_rows(db, Event) == count_rows(db, EmailDelivery) == 0
        assert db.scalar(select(func.count(func.distinct(queue.slots.c.receipt_id)))) == size
        counts = dict(db.execute(select(Receipt.status, func.count()).group_by(Receipt.status)).all())
        positions = count_rows(db, InstitutionalPosition)-2
        assert positions == sum(json.loads(report).get("inserted_positions", 0)
                                for report in db.scalars(select(Receipt.report_json).execution_options(yield_per=32)))
        assert positions > size and counts.get("published", 0) and counts.get("waiting", 0) and counts.get("held", 0)
        decisions = db.execute(select(Receipt.document_id, Receipt.status, Receipt.source_hash)
                               .order_by(Receipt.document_id)).all()
        digest = hashlib.sha256(json.dumps([list(row) for row in decisions]).encode()).hexdigest()
    assert bool(probes["tokens"]) == (mode == "changes")
    report = dict(decisions_sha256=digest, probes=dict(probes), guard=mode,
                  postgres_cpu_seconds=None if before_cpu is None else after_cpu-before_cpu,
                  synthetic=True, total=size, counts=counts, positions=positions, seconds=elapsed,
                  setup_seconds=start-begin, per_hour=size*3600/elapsed, resumed_at=cutoff, stages=dict(stages),
                  replay_writes=0, events=0, emails=0, rollback_verified=True, lock_stops=lock_stops)
    print(report, flush=True)
    if os.getenv("QUEUE_TEST_REPORT"):
        Path(os.environ["QUEUE_TEST_REPORT"]).write_text(json.dumps(report, indent=2))


@pytest.mark.parametrize("phase", ["admission", "targets", "before_copy", "after_copy", "checkpoint", "before_commit"])
def test_permit_loss_no_partial_commit(pg, phase):
    plan = setup_queue(pg, 4)
    with pytest.raises(RuntimeError, match="permit"):
        drain(pg, plan, lambda stage: stage != phase)
    with Session(pg) as db:
        assert count_rows(db, Receipt) == count_rows(db, InstitutionalFiling) == 0
        assert count_rows(db, InstitutionalPosition) == 2
        assert db.scalar(select(func.count(queue.slots.c.receipt_id))) == 0
    assert drain(pg, plan, limit=2)["remaining"] == 2
    assert drain(pg, plan)["previous"] == 2


@pytest.mark.parametrize("case", ["source", "metadata", "generation", "receipt", "checkpoint", "missing", "order"])
def test_resume_rejects_drift(pg, case):
    plan = setup_queue(pg, 5)
    drain(pg, plan, limit=2)
    with pg.begin() as conn:
        if case == "source":
            conn.execute(update(Doc).where(Doc.id == 3).values(content_hash="a"*64))
        elif case == "metadata":
            conn.execute(update(Doc).where(Doc.id == 1).values(metadata_json="{}"))
        elif case == "generation":
            from app.services.feed_source_control import FeedSourceControl
            conn.execute(update(FeedSourceControl).values(generation=99))
        elif case == "receipt":
            conn.execute(update(Receipt).where(Receipt.document_id == 1).values(report_json='{"status":"waiting"}'))
        elif case == "checkpoint":
            conn.execute(update(queue.slots).where(queue.slots.c.ordinal == 0).values(proof="e"*64))
        elif case == "missing":
            conn.execute(Receipt.__table__.delete().where(Receipt.document_id == 1))
        else:
            conn.execute(update(queue.slots).where(queue.slots.c.ordinal == 1).values(ordinal=42))
    with pytest.raises(ValueError):
        drain(pg, plan)
    with Session(pg) as db:
        assert db.scalar(select(Receipt.id).where(Receipt.document_id >= 3)) is None


def test_nowait_contention_and_verified_resume(pg):
    plan = setup_queue(pg, 6)
    assert drain(pg, plan, limit=1)["remaining"] == 5
    with pg.connect() as other:
        other.execute(text("LOCK TABLE direct_feed_revisions IN ROW EXCLUSIVE MODE"))
        with pytest.raises(OperationalError) as exc:
            drain(pg, plan)
        assert exc.value.orig.sqlstate == "55P03"
        other.rollback()
    result = drain(pg, plan)
    assert (result["previous"], result["processed"]) == (1, 5)


def test_foreign_receipt_and_busy_writer_rejected(pg):
    from app.services.feed_source_control import FeedWriterBusy
    plan = setup_queue(pg, 5)
    with Session(pg) as other:
        queue.require_selected_source(other, "sec_13f", "sec_edgar")
        with pytest.raises(FeedWriterBusy):
            drain(pg, plan)
        other.rollback()
        from app.services.direct_13f_batch import publish_13f_batch
        assert publish_13f_batch(other, identifier_documents=[], limit=1, use_prepared_peers=True)["processed"] == 1
    with pytest.raises(ValueError, match="receipt or order"):
        drain(pg, plan)


def test_same_canonical_positions_as_orm(pg):
    from app.services.direct_13f_batch import publish_13f_batch
    from app.services.direct_13f_copy import COLUMNS
    from app.services import direct_13f_copy
    from unittest.mock import patch
    plan = setup_queue(pg, 6)
    # Observe a complete projection but roll back the transaction, then compare
    # the durable bulk path with the unmodified ORM path on the same source.
    with Session(pg) as db:
        columns = [getattr(InstitutionalPosition, k) for k in COLUMNS if k != "filing_id"]
        query = select(*columns).where(InstitutionalPosition.filing_id < 990001).order_by(InstitutionalPosition.id)
        expected = []
        class Abort(Exception):
            pass
        def before_commit(session):
            if not session.in_nested_transaction():
                session.flush()
                expected.extend(session.execute(query).all())
                raise Abort()
        from sqlalchemy import event
        event.listen(db, "before_commit", before_commit)
        with pytest.raises(Abort):
            publish_13f_batch(db, identifier_documents=[], limit=1, use_prepared_peers=True)
        assert len(expected) == 507
    with patch.object(direct_13f_copy, "copy_positions", wraps=direct_13f_copy.copy_positions) as copied:
        assert drain(pg, plan, limit=1)["processed"] == 1
        copied.assert_called_once()
    with Session(pg) as db:
        assert db.execute(query).all() == expected


def test_large_sec_original_with_chunk_checks(pg):
    """Compare all business columns on the captured JPMorgan filing."""
    import gzip
    from types import SimpleNamespace
    from app.clients.direct_sources import parse_13f_submission
    from app.services.direct_13f_copy import COLUMNS
    from app.services.feed_source_control import writer_transaction
    from app.services.institutional_activity import upsert_positions_for_filing

    base = Path(__file__).parent / "fixtures" / "sec_13f_preparation_buffers"
    data = json.loads((base / "jpm-2026q2-metadata.json").read_bytes())
    raw = gzip.decompress((base / "jpm-2026q2.txt.gz").read_bytes())
    assert hashlib.sha256(raw).hexdigest() == data["content_hash"]
    meta = data["metadata"]
    _, parsed = parse_13f_submission(raw, meta)
    assert len(parsed["positions"]) == 34064
    filing = SimpleNamespace(id=1, cik=meta["cik"], filing_date=date.fromisoformat(meta["filing_date"]),
        report_year=parsed["metadata"]["report_year"], report_quarter=parsed["metadata"]["report_quarter"],
        accession_number=meta["key"], raw_metadata_json="{}")
    with Session(pg) as db:
        select_feed_source(db, feed="sec_13f", provider="sec_edgar", publish_since=date(2026, 10, 7),
                           expected_generation=0, reason="Disposable bulk parity")
        db.commit()
    calls = Counter()
    def check(stage):
        calls[stage] += 1
        return True
    query = select(*(getattr(InstitutionalPosition, k) for k in COLUMNS)).order_by(InstitutionalPosition.id)
    def project(check):
        with Session(pg) as db, writer_transaction(db, "sec_13f", "sec_edgar"), db.begin_nested():
            result = upsert_positions_for_filing(db, filing=filing, rows=parsed["positions"],
                                                 reconciled_snapshot=True, copy_check=check)
            db.flush()
            assert result == dict(inserted_positions=7720, updated_positions=0, skipped_positions=0)
            return db.execute(query).all()
    expected = project(None)
    with pg.begin() as conn:
        conn.execute(text("TRUNCATE institutional_positions"))
    assert project(check) == expected
    assert calls == {"copy_start": 1, "before_copy": 16, "after_copy": 16}


def test_queue_bounds_and_reference_mode_are_pinned(pg):
    plan = setup_queue(pg, 4)
    for invalid in (0, True, -1, 5001):
        with pytest.raises(ValueError, match="run limit"):
            drain(pg, plan, limit=invalid)
    with Session(pg) as db:
        with pytest.raises(ValueError, match="evidence changed"):
            queue.resume(db, plan=plan, identifier_documents=[], limit=1, check=allow)
        with pytest.raises(ValueError, match="Invalid queue"):
            queue.enqueue(db, ids=[1, 1], identifier_documents=[], check=allow)
        with pytest.raises(ValueError, match="Invalid queue"):
            queue.enqueue(db, ids=list(range(1, 5002)), identifier_documents=[], check=allow)
        with pytest.raises(RuntimeError, match="permit"):
            queue.enqueue(db, ids=[1], identifier_documents=[], check=lambda stage: stage != "queue_commit")
        assert count_rows(db, queue.slots) == 4
        db.rollback()
        # An independently pinned first visit can only be committed by one plan.
        references = queue.enqueue(db, ids=[1, 2], identifier_documents=[], check=allow)
        assert queue.resume(db, plan=references, identifier_documents=[], limit=1, check=allow)["processed"] == 1
        with pytest.raises(ValueError, match="first visits"):
            queue.enqueue(db, ids=[1], identifier_documents=[], check=allow)
    with pytest.raises(ValueError, match="receipt or order"):
        drain(pg, plan)


def test_rollback_on_customer_effect(pg, monkeypatch):
    plan = setup_queue(pg, 4)
    complete = queue.Item.complete
    def altered(self, db):
        receipt = db.scalar(select(Receipt).where(Receipt.document_id == self.document_id))
        report = json.loads(receipt.report_json)
        report["feed_events"] = 1
        receipt.report_json = json.dumps(report)
        db.flush()
        complete(self, db)
    monkeypatch.setattr(queue.Item, "complete", altered)
    with pytest.raises(ValueError, match="customer effects"):
        drain(pg, plan)
    with Session(pg) as db:
        assert count_rows(db, Receipt) == count_rows(db, InstitutionalFiling) == 0
        assert count_rows(db, InstitutionalPosition) == 2
