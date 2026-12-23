"""Explicit, bounded first visits only. No scheduler, network, retries or automatic DDL.

Provision queue_metadata separately. Keep the approved digest outside the worker.
Use a dedicated Session with the normal worker permit and customer-effect guards.
A fresh admission is required for every invocation, including after an uncertain commit.
"""
from collections import Counter
from dataclasses import dataclass
import hashlib
import json

from sqlalchemy import Column, Integer, MetaData, String, Table, UniqueConstraint, select, update

from app.services.direct_13f_batch import _bound_target_work, prepare_13f_batch
from app.services.direct_13f_preparation import parser_version
from app.services.direct_13f_revision_guard import verify
from app.services.direct_13f_worker import publish_13f_document
from app.services.direct_feed_store import DirectFeedDocument as Doc, dumps
from app.services.direct_feed_worker import DirectFeedPublication as Receipt
from app.services.feed_source_control import require_selected_source, writer_transaction


queue_metadata = MetaData()
slots = Table("direct_13f_queue", queue_metadata,
    Column("plan", String(64), primary_key=True),
    Column("ordinal", Integer, primary_key=True),
    Column("document_id", Integer, nullable=False),
    Column("source", String(64), nullable=False),
    Column("metadata_hash", String(64), nullable=False),
    Column("receipt_id", Integer, unique=True),
    Column("proof", String(64)),
    UniqueConstraint("plan", "document_id"),
)


def _hash(value):
    return hashlib.sha256(dumps(value).encode()).hexdigest()


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _permit(check, stage):
    if check(stage) is not True:
        raise RuntimeError("No current publication permit")


def _plan(control, targets, identifiers, references):
    evidence = [(d["content_hash"], hashlib.sha256(d["raw"]).hexdigest(), d["url"])
                for d in identifiers]
    return _hash(["queue-v1", control.generation, control.publish_since.isoformat(),
                  parser_version(), evidence, references, targets])


def _targets(db, ids):
    _require(0 < len(ids) <= 5000 and all(type(i) is int and i > 0 for i in ids)
             and len(set(ids)) == len(ids), "Invalid queue size or identities")
    rows = db.execute(select(Doc.id, Doc.content_hash, Doc.metadata_json).where(
        Doc.id.in_(ids), Doc.feed == "sec_13f", Doc.status == "parsed"))
    by_id = {i: (i, source, _hash(json.loads(meta))) for i, source, meta in rows}
    _require(len(by_id) == len(ids) and all(t[1] and len(t[1]) == 64 for t in by_id.values()),
             "Missing queue source")
    return [by_id[i] for i in ids]


def enqueue(db, *, ids, identifier_documents, check, use_staged_references=True):
    """Freeze a reviewed ordered set. Never extend a queue on resume."""
    _require(db.get_bind().dialect.name == "postgresql" and not db.in_transaction(), "Dedicated PostgreSQL session required")
    _permit(check, "enqueue")
    with writer_transaction(db, "sec_13f", "sec_edgar") as control:
        targets = _targets(db, ids)
        _require(db.scalar(select(Receipt.id).where(Receipt.document_id.in_(ids)).limit(1)) is None,
                 "Queue requires first visits")
        plan = _plan(control, targets, identifier_documents, use_staged_references)
        _permit(check, "queue_write")
        db.execute(slots.insert(), [
            dict(plan=plan, ordinal=n, document_id=i, source=h, metadata_hash=m)
            for n, (i, h, m) in enumerate(targets)])
        _permit(check, "queue_commit")
    return plan


def _proof(receipt, target, generation, boundary):
    doc, source, meta = target
    _require(receipt is not None and receipt.document_id == doc and receipt.source_hash == source
             and receipt.metadata_hash == meta and receipt.source_generation == generation
             and receipt.publish_since == boundary and receipt.status in ("held", "waiting", "published", "existing"),
             "Receipt identity mismatch")
    report = json.loads(receipt.report_json)
    _require(report["status"] == receipt.status and not report.get("feed_events")
             and not report.get("event_ids") and not report.get("email_deliveries"),
             "Unexpected receipt or customer effects")
    return _hash([doc, source, meta, generation, boundary, receipt.id, receipt.status,
                  hashlib.sha256(receipt.report_json.encode()).hexdigest()])


@dataclass(frozen=True)
class Item:
    plan: str
    ordinal: int
    target: tuple
    generation: int
    boundary: str
    permit: object

    @property
    def document_id(self):
        return self.target[0]

    def check(self, stage):
        _permit(self.permit, stage)

    def claim(self, db, control):
        self.check("claim")
        _require((control.generation, control.publish_since.isoformat()) == (self.generation, self.boundary),
                 "Source control changed")
        row = db.execute(select(slots).where(slots.c.plan == self.plan,
            slots.c.ordinal == self.ordinal).with_for_update(nowait=True)).one()
        _require((row.document_id, row.source, row.metadata_hash) == self.target and
                 row.receipt_id is None and row.proof is None and
                 db.scalar(select(Receipt.id).where(Receipt.document_id == self.document_id)) is None,
                 "Queue claim changed")

    def complete(self, db):
        self.check("checkpoint")
        receipt = db.scalar(select(Receipt).where(Receipt.document_id == self.document_id))
        proof = _proof(receipt, self.target, self.generation, self.boundary)
        result = db.execute(update(slots).where(slots.c.plan == self.plan,
            slots.c.ordinal == self.ordinal, slots.c.receipt_id.is_(None)).values(
                receipt_id=receipt.id, proof=proof))
        _require(result.rowcount == 1, "Lost queue claim")


def _resume(db, plan, identifiers, references, check):
    control = require_selected_source(db, "sec_13f", "sec_edgar")
    rows = db.execute(select(slots).where(slots.c.plan == plan).order_by(slots.c.ordinal).limit(5001)).all()
    targets = _targets(db, [r.document_id for r in rows])
    _require(_plan(control, targets, identifiers, references) == plan, "Queue evidence changed")
    generation, boundary = control.generation, control.publish_since.isoformat()
    done = 0
    # Stream the potentially large reports. Never retain an entire night's peer evidence.
    query = select(slots.c.ordinal, Receipt).select_from(slots.outerjoin(
        Receipt, slots.c.document_id == Receipt.document_id)).where(slots.c.plan == plan).order_by(slots.c.ordinal)
    for n, (ordinal, receipt) in enumerate(db.execute(query.execution_options(yield_per=32))):
        if n % 32 == 0:
            _permit(check, "reconcile")
        row = rows[n]
        _require(ordinal == row.ordinal == n and (row.document_id, row.source, row.metadata_hash) == targets[n],
                 "Queue order or source changed")
        if receipt is None:
            _require(row.receipt_id is None and row.proof is None, "Committed receipt missing")
        else:
            _require(done == n and row.receipt_id == receipt.id and
                     row.proof == _proof(receipt, targets[n], generation, boundary), "Queue receipt or order changed")
            done += 1
    return [Item(plan, i, t, generation, boundary, check) for i, t in enumerate(targets) if i >= done], done


def resume(db, *, plan, identifier_documents, check, limit, use_staged_references=True, after_commit=None, change_guard=False):
    """Drain up to limit first visits. Any failure propagates. Never retry a write here."""
    _require(db.get_bind().dialect.name == "postgresql" and not db.in_transaction(), "Dedicated PostgreSQL session required")
    _require(type(limit) is int and 1 <= limit <= 5000, "Invalid run limit")
    _permit(check, "admission")
    try:
        pending, done = _resume(db, plan, identifier_documents, use_staged_references, check)
    finally:
        db.rollback()
    counts = Counter()
    processed = 0
    while processed < min(limit, len(pending)):
        _permit(check, "page")
        items = pending[processed:min(limit, processed + 200)]
        try:
            ids, _ = _bound_target_work(db, [item.document_id for item in items], [])
            prepared = prepare_13f_batch(db, ids=ids, identifier_documents=identifier_documents,
                use_prepared_peers=True, use_staged_references=use_staged_references,
                checkpoint=lambda phase: _permit(check, phase))
        finally:
            db.rollback()
        try:
            guard = prepared["peer_guard"]
            _require(guard is not None, "Missing complete peer verification")
            def check_inventory(*, locked=False):
                verify(db, guard)
            if change_guard:
                from app.services.direct_13f_change_guard import PageGuard
                check_inventory = PageGuard(db, guard)
            for item in items[:len(ids)]:
                doc = item.document_id
                period = prepared["target_periods"][doc] if prepared["summary"]["comparison_periods"] is not None else None
                scope = prepared["reference_scopes"].get(doc, set())
                item.check("publish")
                result = publish_13f_document(db, doc, identifier_documents=identifier_documents,
                    comparison_documents=prepared["groups"][period], prepared_evidence=prepared["evidence"][period],
                    reference_documents=[r for r in prepared["references"] if (r["query"]["cusip"], r["query"]["date"]) in scope],
                    verify_prepared=check_inventory, queue_item=item)
                processed += 1
                counts[result["status"]] += 1
                if after_commit is not None:
                    after_commit(doc, result["status"])
        finally:
            for cohort in prepared["groups"].values():
                cohort.close()
    return dict(previous=done, processed=processed, remaining=len(pending) - processed, counts=dict(counts))
