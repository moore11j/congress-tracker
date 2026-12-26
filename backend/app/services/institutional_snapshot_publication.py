"""Explicit, supervised 13F holdings receipts. No scheduler, DDL or automatic retries."""
from datetime import datetime, timezone
import re

from sqlalchemy import text, insert, delete
from sqlalchemy.orm import Session

from app.services.feed_source_control import writer_transaction
from app.services.institutional_snapshot import (
    BOUNDARY, CANARY, DirectFeedPublication, STATUS, require,
)

# Same source fence as the isolated 13F worker, without importing its parser or DDL.
TABLES = ("direct_feed_documents", "direct_feed_revisions", "prepared_13f_parses")
SEQ = "direct_13f_source_changes"
FN = "mark_13f_source_change"
TRIGGER = "direct_13f_mark_change"


def _body(schema):
    if not re.fullmatch("[a-z_][a-z_0-9]{0,62}", schema):
        raise ValueError("Invalid 13F source schema")
    return f"BEGIN PERFORM pg_catalog.nextval('{schema}.{SEQ}'::pg_catalog.regclass); RETURN NULL; END;"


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


def _token(db):
    rows = db.execute(_TOKEN).all()
    require(tuple(row[10] for row in rows) == TABLES and rows[0][9] == _body(rows[0][0]),
            "Missing or changed source triggers")
    return tuple(row[2:] for row in rows)


def _limits(db):
    require(db.get_bind().dialect.name == "postgresql", "PostgreSQL only")
    db.execute(text("SET LOCAL statement_timeout='2s'"))
    db.execute(text("SET LOCAL lock_timeout='100ms'"))
    db.execute(text("SET LOCAL idle_in_transaction_session_timeout='5s'"))


def qualify(engine, cat):
    """Seal the entire peer population once. Any subsequent write invalidates the seal."""
    with Session(engine) as db:
        _limits(db)
        token = _token(db)
        sources = db.execute(text("""
            select id,content_hash,encode(sha256(convert_to(metadata_json,'UTF8')),'hex'),
                   source_key,source_url from direct_feed_documents
            where feed='sec_13f' and status='parsed' order by id
        """)).all()
        require({i:(h,m) for i,h,m,k,u in sources} == cat.sources, "Source cohort changed")
        for i,h,m,k,u in sources:
            if i in cat.docs:
                f = cat.docs[i]
                require((k,u)==(f.accession,f.url), "Staged identity mismatch")
        require(token == _token(db), "Sources moved during audit")
        return token


def _destination(db, targets):
    ids = [f.doc for f in targets]
    require(not db.scalar(text("select exists(select from direct_13f_queue where document_id=any(:ids))"),
                          {"ids":ids}), "Reserved document")
    rows = db.execute(text("""
        select cik,report_year,report_quarter,accession_number from institutional_filings
        where ltrim(cik,'0')=any(:managers) or accession_number=any(:accessions)
        """), {"managers":[f.cik.lstrip("0") for f in targets],
               "accessions":[f.accession for f in targets]}).all()
    occupied = {(c.lstrip("0"),y,q) for c,y,q,a in rows}
    accessions = {a for c,y,q,a in rows}
    require(all((f.cik.lstrip("0"),f.year,f.quarter) not in occupied
                and f.accession not in accessions for f in targets), "Canonical collision")


def _receipt(f):
    return dict(document_id=f.doc,source_hash=f.source,metadata_hash=f.metadata,
                source_generation=1,publish_since=BOUNDARY,status=STATUS,report_json=f.report())


def transact(engine, cat, token, docs, *, permit, expanded=False, reverse=None):
    """Return document to receipt IDs only after commit. Reverse requires exact owned IDs.

    permit is a fresh local supervisor check, never a remote call under the locks.
    The historical canary is the only accepted scope without explicit expansion.
    """
    ids = list(docs)
    require(0<len(ids)<=100 and len(set(ids))==len(ids) and set(ids)<=cat.docs.keys(),
            "Invalid page")
    require(expanded is True or tuple(ids)==CANARY, "Outside canary")
    require(reverse is None or set(reverse)==set(ids), "Incomplete reversal")
    scope = getattr(cat, "expanded_docs", None) or cat.added
    require(set(ids) <= scope, "Outside supplement")
    targets = [cat.docs[i] for i in ids]
    require(permit("admission") is True, "Missing permit")
    with Session(engine) as db:
        _limits(db)
        for key in (84193690,84193647):
            require(db.scalar(text("select pg_try_advisory_xact_lock(:k)"),{"k":key}),"Concurrent writer")
        with writer_transaction(db,"sec_13f","sec_edgar") as control:
            require(control.generation==1 and control.publish_since.isoformat()==BOUNDARY,"Control changed")
            require(_token(db)==token, "Source fence changed")
            require(cat.intact(), "Package changed")
            hashes = db.execute(text("""
                select d.id,encode(sha256(r.source_bytes),'hex') from direct_feed_documents d
                join direct_feed_revisions r on r.document_id=d.id and r.content_hash=d.content_hash
                where d.id=any(:ids) and d.feed='sec_13f' and d.status='parsed'
                """),{"ids":ids}).all()
            require(dict(hashes)=={f.doc:f.source for f in targets},"Original mismatch")
            _destination(db, targets)
            table = DirectFeedPublication.__table__
            old = db.execute(table.select().where(table.c.document_id.in_(ids)).with_for_update(nowait=True)).mappings()
            receipts = {}
            for row in old:
                i = row["document_id"]
                require(all(row[k]==v for k,v in _receipt(cat.docs[i]).items()), "Receipt conflict")
                receipts[i] = row["id"]
            if reverse is not None:
                require(receipts==reverse, "Receipt ownership mismatch")
                removed = db.execute(delete(table).where(table.c.id.in_(receipts.values())).returning(table.c.id))
                require(set(removed.scalars())==set(receipts.values()),"Reversal mismatch")
            else:
                now = datetime.now(timezone.utc)
                new = [dict(_receipt(f),updated_at=now) for f in targets if f.doc not in receipts]
                if new:
                    rows = db.execute(insert(table).returning(table.c.document_id,table.c.id),new)
                    receipts.update(dict(rows.all()))
                require(set(receipts)==set(ids), "Incomplete receipt page")
            db.execute(text("""LOCK TABLE direct_feed_documents,direct_feed_revisions,
                prepared_13f_parses,direct_13f_queue,institutional_filings IN SHARE MODE NOWAIT"""))
            require(_token(db)==token and cat.intact(), "Evidence changed")
            _destination(db, targets)
            require(permit("before_commit") is True, "Permit revoked")
    return receipts
