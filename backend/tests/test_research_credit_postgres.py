"""Reuse ledger concurrency contracts on a disposable schema in local PostgreSQL 16/17."""
import os
from pathlib import Path
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

from app.services.research_credits import CreditStore, CreditError, metadata
from test_research_credit_sandbox import (
    test_concurrent_duplicate_payment_grants_once,
    test_concurrent_spend_cannot_overdraw_and_failure_rolls_back,
    test_refund_before_or_after_fulfillment_blocks_new_spend_and_purchase,
    test_concurrent_clarifications_claim_only_one_slot,
)
from test_research_credit_subscriptions import test_concurrent_invoice_delivery_is_one_grant
from test_research_credit_allowances import (
    test_concurrent_complimentary_and_paid_never_duplicate,
    test_disabling_new_allowances_preserves_spent_credit_overlap_protection,
    test_disabled_account_grants_still_hold_misaligned_existing_allowance,
)
from test_research_credit_live import test_live_async_failure_late_success_and_duplicates


@pytest.fixture
def store():
    value = os.getenv("WALNUT_CREDIT_TEST_POSTGRES_URL")
    if not value:
        pytest.skip("Explicit local PostgreSQL test URL is required")
    url = make_url(value)
    if (url.get_backend_name() != "postgresql" or url.host != "127.0.0.1" or url.port != 55432
            or url.database != "institutional_preparation_test" or url.username != "walnut_local"):
        pytest.fail("Refusing any database other than the approved local PostgreSQL test target")
    admin = create_engine(url, hide_parameters=True, connect_args={"connect_timeout": 5})
    schema = "credit_test_" + uuid4().hex
    engine = None
    try:
        with admin.begin() as conn:
            assert 160000 <= int(conn.scalar(text("SHOW server_version_num"))) < 180000
            conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        engine = create_engine(url, hide_parameters=True, pool_size=12,
            connect_args={"options": f"-csearch_path={schema} -clock_timeout=10000 -cstatement_timeout=20000"})
        ledger = CreditStore(engine)
        # Exercise the exact reviewed release DDL, not create_all's substitute.
        ddl = Path(__file__).resolve().parents[1] / "config/research-credits.postgres.sql"
        raw = engine.raw_connection()
        try:
            with raw.cursor() as cursor:
                cursor.execute(ddl.read_text())
                cursor.execute(ddl.with_name("research-credit-allowances.postgres.sql").read_text())
            raw.commit()
        finally:
            raw.close()
        inspector = inspect(engine)
        assert set(inspector.get_table_names()) == set(metadata.tables)
        for name, table in metadata.tables.items():
            actual = inspector.get_columns(name)
            assert [(c["name"], str(c["type"]), c["nullable"]) for c in actual] == [
                (c.name, str(c.type), c.nullable) for c in table.columns]
            assert inspector.get_pk_constraint(name)["constrained_columns"] == [c.name for c in table.primary_key]
            assert {tuple(i["column_names"]) for i in inspector.get_indexes(name)
                    if not i.get("duplicates_constraint")} == {
                tuple(c.name for c in index.columns) for index in table.indexes}
        yield ledger
    finally:
        if engine:
            engine.dispose()
        if engine:
            with admin.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        admin.dispose()


def test_concurrent_refund_and_success_always_end_held(store):
    store.create_order("u", "o", 500)
    store.bind_session("u", "o", "cs_live_race")
    def race(number):
        if number % 2:
            return store.hold_payment("evt_refund", "pi_race", "charge.refunded")
        return store.fulfill("o", "cs_live_race", "pi_race", 500)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(race, range(12)))
    assert store.balance("u")["billing_hold"] is True
    with pytest.raises(CreditError, match="Billing review"):
        store.reserve("u", "new_spend", 25)


def test_concurrent_failure_cannot_downgrade_success(store):
    store.create_order("u", "o", 500)
    store.bind_session("u", "o", "cs_live_race")
    def race(number):
        return store.fail_session("cs_live_race", "failed") if number % 2 else store.fulfill("o", "cs_live_race", "pi_race", 500)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(race, range(12)))
    assert store.fail_session("cs_live_race", "expired") == "paid"
    assert store.balance("u")["available"] == 250
