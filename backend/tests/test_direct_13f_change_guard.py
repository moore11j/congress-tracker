"""No production database. Verify change detection at both publication boundaries."""
from unittest.mock import patch

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.orm import Session

from app.services import direct_13f_change_guard as guard
from test_direct_13f_queue import Receipt, drain, pg, queue, setup_queue


def install(pg):
    plan = setup_queue(pg, 5)
    with pg.begin() as conn:
        guard.provision(conn)
    return plan


def receipts(pg):
    with Session(pg) as db:
        return list(db.scalars(select(Receipt.document_id).order_by(Receipt.document_id)))


def test_one_seal_per_page_and_rollback(pg):
    plan = install(pg)
    with patch.object(guard, "verify", wraps=guard.verify) as verify:
        assert drain(pg, plan, change_guard=True, limit=4)["processed"] == 4
        assert verify.call_count == 2
    with pg.begin() as conn:
        guard.remove(conn)
    with pytest.raises(ProgrammingError):
        drain(pg, plan, change_guard=True)
    assert receipts(pg) == [1, 2, 3, 4]
    assert drain(pg, plan)["previous"] == 4
    assert receipts(pg) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("sql", [
    "UPDATE direct_feed_documents SET metadata_json=metadata_json WHERE id=5",
    "UPDATE direct_feed_revisions SET source_bytes=source_bytes WHERE document_id=5",
    "UPDATE prepared_13f_parses SET payload_json=payload_json WHERE document_id=5",
    "DELETE FROM prepared_13f_parses WHERE document_id=5",
    "TRUNCATE prepared_13f_parses",
])
def test_changed_peer_between_transactions(pg, sql):
    plan = install(pg)

    def mutate(doc, status):
        if doc == 1:
            with pg.begin() as conn:
                conn.exec_driver_sql(sql)

    with pytest.raises(ValueError, match="preparation changed"):
        drain(pg, plan, change_guard=True, after_commit=mutate)
    assert receipts(pg) == [1]


def test_insert_peer_between_transactions(pg):
    from test_direct_13f_queue import original, Doc, Revision
    from sqlalchemy import insert
    plan = install(pg)

    def mutate(doc, status):
        if doc == 1:
            d, r = original(6, 6)
            with pg.begin() as conn:
                conn.execute(insert(Doc), [d])
                conn.execute(insert(Revision), [r])

    with pytest.raises(ValueError, match="preparation changed"):
        drain(pg, plan, change_guard=True, after_commit=mutate)
    assert receipts(pg) == [1]


@pytest.mark.parametrize("disable", [False, True])
def test_trigger_change_blocks_reuse(pg, disable):
    plan = install(pg)

    def mutate(doc, status):
        if doc == 1:
            with pg.begin() as conn:
                conn.exec_driver_sql("ALTER TABLE direct_feed_documents DISABLE TRIGGER direct_13f_mark_change")
                if not disable:
                    conn.exec_driver_sql("UPDATE direct_feed_documents SET metadata_json=metadata_json WHERE id=5")
                    conn.exec_driver_sql("ALTER TABLE direct_feed_documents ENABLE ALWAYS TRIGGER direct_13f_mark_change")

    with pytest.raises(ValueError, match="source triggers|preparation changed"):
        drain(pg, plan, change_guard=True, after_commit=mutate)
    assert receipts(pg) == [1]


def test_rollback_only_costs_recheck(pg):
    plan = install(pg)

    def mutate(doc, status):
        if doc == 1:
            with pg.connect() as conn:
                conn.exec_driver_sql("UPDATE direct_feed_documents SET metadata_json=metadata_json WHERE id=5")
                conn.rollback()

    with patch.object(guard, "verify", wraps=guard.verify) as verify:
        assert drain(pg, plan, change_guard=True, after_commit=mutate)["processed"] == 5
        assert verify.call_count == 4


@pytest.mark.parametrize("committed", [False, True])
def test_late_peer_change_cannot_commit(pg, monkeypatch, committed):
    plan = install(pg)
    complete = queue.Item.complete
    with pg.connect() as other:
        def alter(item, db):
            complete(item, db)
            if item.ordinal == 1:
                other.execute(text("UPDATE direct_feed_revisions SET parsed_json=parsed_json WHERE document_id=5"))
                if committed:
                    other.commit()

        monkeypatch.setattr(queue.Item, "complete", alter)
        with pytest.raises(ValueError if committed else OperationalError) as error:
            drain(pg, plan, change_guard=True)
        if committed:
            assert "preparation changed" in str(error.value)
        else:
            assert error.value.orig.sqlstate == "55P03"
        other.rollback()
    assert receipts(pg) == [1]


def test_permit_loss_after_fast_check_rolls_back(pg):
    plan = install(pg)
    checks = []

    def permit(stage):
        if stage == "before_commit":
            checks.append(stage)
        return len(checks) < 2

    with pytest.raises(RuntimeError, match="permit"):
        drain(pg, plan, change_guard=True, check=permit)
    assert receipts(pg) == [1]
    assert drain(pg, plan, change_guard=True)["previous"] == 1
