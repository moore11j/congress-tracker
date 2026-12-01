"""Bounded concurrent normalized institutional holder indexes; no row changes."""
from __future__ import annotations

import argparse
import json
import os
import time

from sqlalchemy import text
from app.db import engine

SCHEMA = 'public'
TABLES = ('institutional_positions', 'institutional_position_changes', 'institutional_activity_events')


def index_name(table):
    if table not in TABLES:
        raise ValueError('Unsupported holder lookup table')
    return 'ix_' + table + '_normalized_holder_period'


def inspect_index(conn, table):
    row = conn.execute(text("""SELECT i.indisvalid AS valid, i.indisready AS ready,
        pg_get_indexdef(i.indexrelid) AS definition, pg_relation_size(i.indexrelid) AS bytes
        FROM pg_index i WHERE i.indexrelid=to_regclass(:name)"""),
        {'name': SCHEMA + '.' + index_name(table)}).mappings().one_or_none()
    return dict(row) if row else None


def verify_index(row, table):
    prefix = f"CREATE INDEX {index_name(table)} ON {SCHEMA}.{table} USING btree "
    definitions = {prefix + "(ltrim(cik, '0'::text), report_year, report_quarter)",
                   prefix + "(ltrim((cik)::text, '0'::text), report_year, report_quarter)"}
    if not row or not row['valid'] or not row['ready'] or row['definition'] not in definitions:
        raise ValueError('Holder index absent, invalid or different; inspect before retrying')
    return row


def create_indexes(conn):
    # Fail before any new DDL if an earlier attempt left uncertain catalog state.
    existing = {table: inspect_index(conn, table) for table in TABLES}
    for table, row in existing.items():
        if row is not None:
            verify_index(row, table)
    conn.execute(text("SET statement_timeout='300s'"))
    conn.execute(text("SET lock_timeout='2s'"))
    conn.execute(text("SET maintenance_work_mem='32MB'"))
    conn.execute(text("SET max_parallel_maintenance_workers=0"))
    result = []
    for table in TABLES:
        if existing[table] is None:
            conn.exec_driver_sql(f"CREATE INDEX CONCURRENTLY {index_name(table)} ON {SCHEMA}.{table} ((ltrim(cik,'0')), report_year, report_quarter)")
        row = verify_index(inspect_index(conn, table), table)
        result.append(dict(table=table,created=existing[table] is None,index=row))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if engine.dialect.name != "postgresql":
        raise ValueError("This bounded concurrent migration requires PostgreSQL")
    if args.apply and (os.getenv("FLY_PROCESS_GROUP") != "cron" or not os.getenv("WALNUT_JOB_TOKEN")):
        raise ValueError("Apply only through the serialized scheduled-jobs data lane")
    started = time.monotonic()
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        # Do not return maintenance session settings to the API connection pool.
        conn.detach()
        result = create_indexes(conn) if args.apply else [dict(table=t,index=inspect_index(conn,t)) for t in TABLES]
    print(json.dumps({"indexes": result, "apply_requested": args.apply, "seconds": round(time.monotonic()-started, 3),
                      "canonical_row_writes": 0, "provider_requests": 0, "emails": 0}))


if __name__ == "__main__":
    main()
