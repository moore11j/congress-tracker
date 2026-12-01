"""Batch-local disk cohorts for fully verified preparations; never a saved cache.

Keep complete peer membership while avoiding one Python metadata object per
filing per quarter. Existing source checks and value decisions remain shared.
"""
import hashlib
import json
import sqlite3
import tempfile
import zlib
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from app.services import direct_13f_evidence as evidence


class DiskPeers:
    def __init__(self):
        self.directory = tempfile.TemporaryDirectory(prefix='walnut-peer-batch-')
        self.db = None
        try:
            self.db = sqlite3.connect(str(Path(self.directory.name) / 'peers.sqlite3'))
            self.db.execute('PRAGMA page_size=4096')
            self.db.execute(f'PRAGMA max_page_count={evidence.MAX_STREAM_SPOOL_BYTES // 4096}')
            self.db.execute('PRAGMA cache_size=-2048')
            self.db.execute('PRAGMA temp_store=FILE')
            self.db.execute('PRAGMA journal_mode=OFF')
            self.db.execute('CREATE TABLE peers (id INTEGER PRIMARY KEY, identity TEXT, metadata TEXT, sha TEXT, source_bytes INTEGER, payload BLOB, digest TEXT, raw_size INTEGER)')
            self.db.execute('CREATE TABLE membership (period TEXT, peer_id INTEGER)')
            self.db.execute('CREATE INDEX membership_period ON membership(period,peer_id)')
        except BaseException:
            self.close()
            raise

    def append(self, record, compact, periods):
        raw = json.dumps(compact, default=str, separators=(',', ':')).encode()
        if len(raw) > evidence.MAX_STREAM_SUMMARY_BYTES:
            raise ValueError('Single peer summary exceeds memory budget')
        header = json.dumps([record.identity, record.metadata_json, record.content_hash, record.source_bytes, len(raw)]).encode()
        packed = zlib.compress(raw)
        cursor = self.db.execute('INSERT INTO peers(identity,metadata,sha,source_bytes,payload,digest,raw_size) VALUES (?,?,?,?,?,?,?)',
            (record.identity, record.metadata_json, record.content_hash, record.source_bytes,
             packed, hashlib.sha256(header + b'\0' + packed).hexdigest(), len(raw)))
        self.db.executemany('INSERT INTO membership VALUES (?,?)',
            [('' if p is None else p, cursor.lastrowid) for p in periods])

    def seal(self):
        self.db.commit()
        self.db.execute('PRAGMA query_only=ON')

    def summary(self):
        count, size = self.db.execute('SELECT count(*),coalesce(sum(source_bytes),0) FROM (SELECT identity,max(source_bytes) source_bytes FROM peers GROUP BY identity)').fetchone()
        return dict(comparison_documents=count, comparison_bytes=size)

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        self.directory.cleanup()


@dataclass(frozen=True)
class _DiskPeerRecord:
    identity: str
    metadata_json: str
    content_hash: str
    source_bytes: int
    _packed: bytes
    _raw_size: int
    _resident_budget: int

    @property
    def compact(self):
        # Provenance scans need only the verified header. Decode numeric values
        # only for a value comparison, retaining the same bounded Decimal data.
        decoder = zlib.decompressobj()
        raw = decoder.decompress(self._packed, evidence.MAX_STREAM_SUMMARY_BYTES + 1)
        if (not decoder.eof or decoder.unused_data or decoder.unconsumed_tail
                or len(raw) != self._raw_size):
            raise ValueError('Verified disk peer summary changed')
        compact = json.loads(raw)
        if compact is not None:
            meta, reasons, totals = compact
            compact = (meta, reasons, tuple((c, Decimal(s), Decimal(v)) for c, s, v in totals))
        record = evidence.VerifiedPeerRecord(self.identity, self.metadata_json,
            self.content_hash, self.source_bytes, compact)
        if evidence._peer_record_resident_size(record) + len(self._packed) > self._resident_budget:
            raise ValueError('Single decoded peer exceeds memory budget')
        return compact


class DiskRecords:
    def __init__(self, store, period, count, resident_budget):
        self.store, self.period, self.count = store, '' if period is None else period, count
        self.resident_budget = resident_budget

    def __len__(self):
        return self.count

    def __iter__(self):
        cursor = self.store.db.execute('SELECT p.identity,p.metadata,p.sha,p.source_bytes,p.payload,p.digest,p.raw_size FROM peers p JOIN membership m ON m.peer_id=p.id WHERE m.period=? ORDER BY p.id', (self.period,))
        for identity, metadata, sha, size, packed, digest, expected_size in cursor:
            header = json.dumps([identity, metadata, sha, size, expected_size]).encode()
            if (not 0 <= expected_size <= evidence.MAX_STREAM_SUMMARY_BYTES
                    or hashlib.sha256(header + b'\0' + packed).hexdigest() != digest):
                raise ValueError('Verified disk peer summary changed')
            header_record = evidence.VerifiedPeerRecord(identity, metadata, sha, size, None)
            if evidence._peer_record_resident_size(header_record) + len(packed) > self.resident_budget:
                raise ValueError('Single compressed peer exceeds memory budget')
            yield _DiskPeerRecord(identity, metadata, sha, size, packed, expected_size, self.resident_budget)


def prepare_disk_peer_groups(records, *, scopes):
    """Consume every verified record before returning any writable cohort."""
    from app.services.direct_feed_worker import _source_url
    periods = sorted(scopes) if scopes is not None else [None]
    scope_size = evidence._immutable_resident_size(tuple((p, frozenset(values)) for p, values in (scopes or {}).items()))
    if scope_size + 2_097_152 > evidence.MAX_STREAM_RESIDENT_BYTES:
        raise ValueError('Peer target scopes exceed memory budget')
    store = DiskPeers()
    try:
        counts = dict.fromkeys(periods, 0)
        for record in records:
            if not isinstance(record, evidence.VerifiedPeerRecord):
                raise TypeError('Expected verified original parse record')
            _source_url(json.loads(record.metadata_json))
            selected = periods
            compact = record.compact
            if compact is not None:
                metadata, reasons, totals = compact
                period = json.loads(metadata)['report_period']
                selected = [period] if period in counts else []
                if scopes is None:
                    selected = [None]
                if selected:
                    wanted = scopes[period] if scopes is not None else None
                    compact = (metadata, reasons, tuple(r for r in totals if wanted is None or r[0] in wanted))
            if selected:
                store.append(record, compact, selected)
                for p in selected:
                    counts[p] += 1
        if not all(counts.values()):
            raise ValueError('Missing staged comparison period evidence')
        store.seal()
        return {p: evidence.VerifiedPeerCohort(DiskRecords(store, p, count, evidence.MAX_STREAM_RESIDENT_BYTES - scope_size - 2_097_152), p,
                    frozenset(scopes[p]) if scopes is not None else None, 0,
                    spool=store, resident_bytes_estimate=scope_size + 2_097_152)
                for p, count in counts.items()}
    except BaseException:
        store.close()
        raise


def preparation_manifest(db, *, checkpoint=lambda: None):
    """Identity manifest only; prepared_records must still verify every payload.

    Use only between PostgreSQL row-version guards. This retains the existing
    fingerprint while avoiding a second and third full payload read.
    """
    from app.services import direct_13f_preparation as preparation
    if db.bind.dialect.name != 'postgresql':
        raise ValueError('Manifest requires PostgreSQL revision guard')
    version, xid = preparation.parser_version(), preparation._xid(db)
    digest = hashlib.sha256()
    count = 0
    for row in preparation._inventory(db, checkpoint=checkpoint, descending=True):
        if not preparation._current(row, version, xid):
            raise ValueError('Complete institutional preparation pending')
        digest.update(json.dumps([row['id'], row['revision_id'], row['identity'], row['token'],
            row['cached'].payload_sha256], separators=(',', ':')).encode() + b'\n')
        count += 1
    if not count:
        raise ValueError('Missing complete institutional inventory')
    return dict(documents=count, sha256=digest.hexdigest(), parser_version=version)
