"""Cheap invalidation of a fully checked peer cohort between writer transactions.

This is not source qualification. Capture before complete preparation and compare
after it; every publication compares again while the existing source-table locks
are held. PostgreSQL physical row versions detect changes even if saved hashes
were not updated. SQLite keeps the original complete-byte verification path.
"""
from sqlalchemy import text

from app.services.direct_13f_preparation import MAX_XID_AGE, parser_version


SNAPSHOT = text("""
SELECT count(*) AS documents,
 encode(sha256(convert_to(coalesce(string_agg(jsonb_build_array(
   d.id,d.xmin::text,d.ctid::text,d.tableoid::text,
   r.id,r.xmin::text,r.ctid::text,r.tableoid::text,
   p.document_id,p.xmin::text,p.ctid::text,p.tableoid::text
 )::text, E'\\n' ORDER BY d.id),''),'UTF8')),'hex') AS sha256,
 txid_current() AS xid
FROM direct_feed_documents d
LEFT JOIN direct_feed_revisions r ON r.document_id=d.id AND r.content_hash=d.content_hash
LEFT JOIN prepared_13f_parses p ON p.document_id=d.id
WHERE d.feed='sec_13f' AND d.status='parsed'
""")


def capture(db):
    if db.bind.dialect.name != 'postgresql':
        return None
    row = dict(db.execute(SNAPSHOT).mappings().one())
    if not row['documents']:
        raise ValueError('Missing complete institutional inventory')
    return {**row, 'parser_version': parser_version()}


def verify(db, expected):
    if expected is None:
        raise ValueError('Missing institutional row-version guard')
    actual = capture(db)
    if (actual is None or any(actual[k] != expected[k] for k in ('documents','sha256','parser_version'))
            or not 0 <= actual['xid'] - expected['xid'] < MAX_XID_AGE):
        raise ValueError('Complete institutional preparation changed')
