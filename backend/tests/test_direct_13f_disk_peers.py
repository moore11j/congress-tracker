from dataclasses import replace
from decimal import localcontext
import json

import pytest

from app.services import direct_13f_evidence as evidence
from app.services.direct_13f_disk_peers import prepare_disk_peer_groups
from app.services.direct_feed_collection import parse_document
from test_direct_13f_publication import document
from test_direct_13f_batch import _independent_peer


@pytest.mark.parametrize('scenario', ['same', 'future', 'duplicate', 'confirmed', 'mixed'])
def test_complete_decisions_and_provenance_equal_existing_cohorts(scenario):
    target = document(rows=[('000361105', 100, 100, '')])
    first = _independent_peer('0000000001', 2)
    second = _independent_peer('0000000002', 3, filed='2026-10-07' if scenario == 'future' else '2026-10-05')
    sources = [target, first, second]
    if scenario == 'same':
        sources = [target]
    if scenario == 'duplicate':
        sources.append(first)
    if scenario == 'mixed':
        sources.append(document(quarter=2, serial=4))
    records = list(evidence.verified_peer_records(sources))
    scopes = {json.loads(r.compact[0])['report_period']: {'000361105'} for r in records}
    old = evidence.prepare_verified_peer_groups(iter(records), scopes=scopes, spill_to_disk=True)
    new = prepare_disk_peer_groups(iter(records), scopes=scopes)
    try:
        assert next(iter(new.values())).spool.summary() == dict(comparison_documents=len({r.identity for r in records}), comparison_bytes=sum(r.source_bytes for r in {r.identity:r for r in records}.values()))
        for source in sources:
            _, parsed, _ = parse_document('sec_13f', source['raw'], source['metadata'])
            period = parsed['metadata']['report_period']
            assert list(old[period]) == list(new[period])
            for precision in (7, 28, 50):
                with localcontext() as context:
                    context.prec = precision
                    assert list(new[period].values_for(parsed)) == list(old[period].values_for(parsed))
                    expected = evidence.value_consistency_issues(parsed, old[period], prepared=evidence.Prepared13FEvidence.build_for_cohort([], old[period]))
                    assert evidence.value_consistency_issues(parsed, new[period], prepared=evidence.Prepared13FEvidence.build_for_cohort([], new[period])) == expected
    finally:
        for group in [*old.values(), *new.values()]:
            group.close()


def test_metadata_budget_no_longer_grows_with_all_retained_peers(monkeypatch):
    sources = [document(), document(quarter=2, serial=2)]
    base = list(evidence.verified_peer_records(sources))
    records = []
    for i in range(1200):
        r = base[i % 2]
        meta = json.loads(r.metadata_json)
        meta['public_note'] = 'evidence ' * 800
        records.append(replace(r, identity=r.identity+str(i), metadata_json=json.dumps(meta)))
    scopes = {json.loads(r.compact[0])['report_period']: {'000361105'} for r in base}
    monkeypatch.setattr(evidence, 'MAX_STREAM_RESIDENT_BYTES', 4_000_000)
    with pytest.raises(ValueError, match='memory budget'):
        evidence.prepare_verified_peer_groups(iter(records), scopes=scopes, spill_to_disk=True)
    groups = prepare_disk_peer_groups(iter(records), scopes=scopes)
    store = next(iter(groups.values())).spool
    directory = store.directory.name
    try:
        assert sum(len(g) for g in groups.values()) == 1200
        assert store.summary()['comparison_documents'] == 1200
        assert all(g.resident_bytes_estimate < 4_000_000 for g in groups.values())
        assert sum(1 for g in groups.values() for _ in g.records) == 1200
    finally:
        for g in groups.values():g.close()
    from pathlib import Path
    assert not Path(directory).exists()


@pytest.mark.parametrize('column,value', [('metadata', '{}'), ('payload', b'corrupt'), ('sha', 'changed'), ('raw_size', 1)])
def test_disk_corruption_cannot_change_source_proof(column, value):
    groups = prepare_disk_peer_groups(evidence.verified_peer_records([document()]), scopes=None)
    cohort = groups[None]
    try:
        cohort.spool.db.execute('PRAGMA query_only=OFF')
        cohort.spool.db.execute(f'UPDATE peers SET {column}=?', (value,))
        with pytest.raises((ValueError, __import__('zlib').error)):
            list(cohort)
    finally:cohort.close()


def test_provenance_checks_do_not_decode_unused_values(monkeypatch):
    from app.services import direct_13f_disk_peers as disk
    source = document()
    records = list(evidence.verified_peer_records([source]))
    groups = prepare_disk_peer_groups(iter(records), scopes=None)
    cohort = groups[None]
    decoded = []
    original = disk.zlib.decompressobj
    def tracked():
        decoded.append(1)
        return original()
    monkeypatch.setattr(disk.zlib, 'decompressobj', tracked)
    try:
        assert list(cohort) == [{'feed': 'sec_13f', 'metadata': json.loads(records[0].metadata_json), 'content_hash': records[0].content_hash}]
        assert cohort.source_bytes == records[0].source_bytes
        assert not decoded
        _, parsed, _ = parse_document('sec_13f', source['raw'], source['metadata'])
        assert list(cohort.values_for(parsed))
        assert len(decoded) == 1
    finally:cohort.close()


def test_complete_scan_failure_closes_temporary_store(monkeypatch):
    from app.services import direct_13f_disk_peers as disk
    stores=[]
    original=disk.DiskPeers
    def tracked():
        store=original();stores.append(store);return store
    monkeypatch.setattr(disk, 'DiskPeers', tracked)
    def broken():
        yield from evidence.verified_peer_records([document()])
        raise ValueError('source changed')
    with pytest.raises(ValueError, match='source changed'):
        prepare_disk_peer_groups(broken(), scopes=None)
    assert stores and stores[0].db is None
