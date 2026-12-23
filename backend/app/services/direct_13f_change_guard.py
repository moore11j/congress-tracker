"""Optional change detection for one verified PostgreSQL queue page.

No schema changes during processing. A rollback can advance the counter, which
only forces an extra full check. Never seal a new token outside the final locks.
"""
import re

from sqlalchemy import text

from app.services.direct_13f_preparation import MAX_XID_AGE, parser_version
from app.services.direct_13f_revision_guard import verify

TABLES = ("direct_feed_documents", "direct_feed_revisions", "prepared_13f_parses")
SEQ = "direct_13f_source_changes"
FN = "mark_13f_source_change"
TRIGGER = "direct_13f_mark_change"


def _body(schema):
    if not re.fullmatch("[a-z_][a-z_0-9]{0,62}", schema):
        raise ValueError("Invalid 13F source schema")
    return f"BEGIN PERFORM pg_catalog.nextval('{schema}.{SEQ}'::pg_catalog.regclass); RETURN NULL; END;"


def provision(conn):
    """Explicit transactional migration. Source writers need sequence USAGE."""
    schema = conn.scalar(text("SELECT current_schema()"))
    body = _body(schema)
    conn.exec_driver_sql("SET LOCAL lock_timeout = '500ms'")
    conn.exec_driver_sql(f"CREATE SEQUENCE {schema}.{SEQ} AS bigint CACHE 1 NO CYCLE")
    conn.exec_driver_sql(f"""CREATE FUNCTION {schema}.{FN}() RETURNS trigger
        LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $guard${body}$guard$""")
    for table in TABLES:
        conn.exec_driver_sql(f"""CREATE TRIGGER {TRIGGER}
            AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON {schema}.{table}
            FOR EACH STATEMENT EXECUTE FUNCTION {schema}.{FN}()""")
        conn.exec_driver_sql(f"ALTER TABLE {schema}.{table} ENABLE ALWAYS TRIGGER {TRIGGER}")


def remove(conn):
    """Rollback with the opt-in worker stopped. Keep all data and receipts."""
    schema = conn.scalar(text("SELECT current_schema()"))
    _body(schema)
    conn.exec_driver_sql("SET LOCAL lock_timeout = '500ms'")
    for table in TABLES:
        conn.exec_driver_sql(f"DROP TRIGGER {TRIGGER} ON {schema}.{table}")
    conn.exec_driver_sql(f"DROP FUNCTION {schema}.{FN}()")
    conn.exec_driver_sql(f"DROP SEQUENCE {schema}.{SEQ}")


# Require statement triggers for all four operations, including replica mode.
# Include physical identities so rewrites or DDL also invalidate the shortcut.
_TOKEN = text(f"""
SELECT current_schema(), txid_current(), s.last_value, s.is_called,
       seq.oid, seq.relfilenode, attr.xmin::text, p.oid, p.xmin::text, p.prosrc,
       c.relname, c.oid, c.relfilenode, t.oid, t.xmin::text
FROM {SEQ} s
JOIN pg_catalog.pg_class seq ON seq.oid = '{SEQ}'::regclass
JOIN pg_catalog.pg_sequence attr ON attr.seqrelid = seq.oid
JOIN pg_catalog.pg_proc p ON p.oid = '{FN}()'::regprocedure
JOIN pg_catalog.pg_trigger t ON t.tgfoid = p.oid
JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
WHERE c.oid IN ('direct_feed_documents'::regclass,'direct_feed_revisions'::regclass,
                'prepared_13f_parses'::regclass)
  AND c.relnamespace = current_schema()::regnamespace
  AND c.relnamespace = seq.relnamespace AND c.relnamespace = p.pronamespace
  AND c.relkind = 'r' AND NOT c.relhassubclass AND NOT c.relispartition
  AND c.relpersistence = 'p' AND seq.relpersistence = 'p'
  AND attr.seqcache = 1 AND attr.seqincrement = 1 AND NOT attr.seqcycle
  AND t.tgname = '{TRIGGER}' AND t.tgenabled = 'A' AND t.tgtype = 60
  AND t.tgqual IS NULL AND t.tgnargs = 0 AND NOT t.tgisinternal
  AND NOT p.prosecdef AND p.prolang = (SELECT oid FROM pg_catalog.pg_language WHERE lanname='plpgsql')
ORDER BY c.relname
""")


class PageGuard:
    def __init__(self, db, expected):
        self.db = db
        self.expected = expected
        self.sealed = None

    def __call__(self, *, locked=False):
        rows = self.db.execute(_TOKEN).all()
        if tuple(row[10] for row in rows) != TABLES or rows[0][9] != _body(rows[0][0]):
            raise ValueError("Missing or changed 13F source triggers")
        if (self.expected["parser_version"] != parser_version()
                or not 0 <= rows[0][1] - self.expected["xid"] < MAX_XID_AGE):
            raise ValueError("Complete institutional preparation changed")
        token = tuple(row[2:] for row in rows)
        if token != self.sealed:
            verify(self.db, self.expected)
            if locked:
                self.sealed = token
