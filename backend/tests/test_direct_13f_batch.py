import hashlib
import json

import pytest
from sqlalchemy import func, select

from app.models import Event
from app.services import direct_13f_batch as batch
from app.services.direct_feed_store import DirectFeedDocument, DirectFeedRevision
from app.services.direct_feed_worker import DirectFeedPublication
from test_direct_13f_worker import db, stage, pair


def test_captured_batch_publishes_and_empty_repeat_does_not_fetch(db):
    prior, current = pair()
    stage(db, prior)
    stage(db, current)
    result = batch.publish_13f_batch(db, identifier_documents=[], limit=2)
    assert result['processed'] == 2 and result['feed_events'] > 0
    assert batch.publish_13f_batch(db, identifier_documents=[])['processed'] == 0
    assert db.scalar(select(func.count()).select_from(DirectFeedPublication)) == 2


def test_out_of_order_batch_requires_explicit_waiting_retry(db):
    prior, current = pair()
    stage(db, current)
    first = batch.publish_13f_batch(db, identifier_documents=[])
    assert first['status'] == 'partial' and first['results'][0]['status'] == 'waiting'
    stage(db, prior)
    assert batch.publish_13f_batch(db, identifier_documents=[])['processed'] == 1
    assert batch.publish_13f_batch(db, identifier_documents=[])['processed'] == 0
    retry = batch.publish_13f_batch(db, identifier_documents=[], retry_waiting=True)
    assert retry['processed'] == 1 and retry['feed_events'] > 0
    assert batch.publish_13f_batch(db, identifier_documents=[], retry_waiting=True)['processed'] == 0


def test_peer_transport_drift_aborts_before_any_publication(db):
    prior, current = pair()
    stage(db, prior)
    stage(db, current)
    revision = db.scalar(select(DirectFeedRevision))
    revision.source_bytes += b'changed'
    db.commit()
    with pytest.raises(ValueError, match='checksum'):
        batch.publish_13f_batch(db, identifier_documents=[])
    db.rollback()
    assert db.scalar(select(func.count()).select_from(DirectFeedPublication)) == 0
    assert db.scalar(select(func.count()).select_from(Event)) == 0


def test_held_receipt_cannot_starve_new_documents(db):
    prior, current = pair()
    doc_id = stage(db, prior)
    doc = db.get(DirectFeedDocument, doc_id)
    doc.metadata_json = json.dumps({**json.loads(doc.metadata_json), 'filing_date': '2099-01-01'})
    db.commit()
    stage(db, current)
    first = batch.publish_13f_batch(db, identifier_documents=[], limit=1)
    assert first['results'][0]['status'] == 'held'
    second = batch.publish_13f_batch(db, identifier_documents=[], limit=1)
    assert second['processed'] == 1 and second['results'][0]['document_id'] != doc_id


@pytest.mark.parametrize('tamper', ['checksum', 'escape', 'duplicate'])
def test_manifest_rejects_changed_or_unbounded_paths(tmp_path, tamper):
    folder = tmp_path / 'evidence'
    folder.mkdir()
    raw = b'reviewed'
    (folder / 'one.source').write_bytes(raw)
    entry = {'source_file': 'one.source', 'content_hash': hashlib.sha256(raw).hexdigest(), 'url': 'https://www.sec.gov/fixture'}
    entries = [entry]
    if tamper == 'checksum':
        (folder / 'one.source').write_bytes(b'changed')
    elif tamper == 'escape':
        (tmp_path / 'outside.source').write_bytes(raw)
        entry['source_file'] = '../outside.source'
    else:
        entries.append(dict(entry))
    manifest = folder / 'manifest.json'
    manifest.write_text(json.dumps({'documents': entries}))
    with pytest.raises(ValueError):
        batch.load_identifier_manifest(manifest)


def test_disabled_job_never_opens_manifest_or_database(monkeypatch, capsys):
    from app.jobs import publish_direct_13fs as job
    monkeypatch.delenv('DIRECT_13F_PUBLICATION_ENABLED', raising=False)
    monkeypatch.setattr('sys.argv', ['publisher'])
    monkeypatch.setattr('app.db.SessionLocal', lambda: pytest.fail('Opened DB'))
    monkeypatch.setattr(batch, 'load_identifier_manifest', lambda *a: pytest.fail('Opened manifest'))
    job.main()
    assert json.loads(capsys.readouterr().out)['status'] == 'disabled'


def test_period_scoping_preserves_relevant_peers_within_unchanged_budget(db):
    prior, current = pair()
    stage(db, prior); stage(db, current)
    budget = len(current['raw'])
    with pytest.raises(ValueError, match='oversized'):
        batch.staged_comparisons(db, byte_budget=budget)
    peers = batch.staged_comparisons(db, byte_budget=budget, report_periods={'2026-09-30'})
    assert [row['content_hash'] for row in peers] == [current['content_hash']]
    # Exclusion is based on verified original bytes, never the saved parse.
    saved = db.scalar(select(DirectFeedRevision).where(DirectFeedRevision.content_hash == prior['content_hash']))
    saved.parsed_json = json.dumps({'metadata': {'report_period': '2026-09-30'}})
    db.commit()
    assert len(batch.staged_comparisons(db, byte_budget=budget, report_periods={'2026-09-30'})) == 1
    saved.source_bytes += b'changed'
    db.commit()
    with pytest.raises(ValueError, match='checksum'):
        batch.staged_comparisons(db, byte_budget=budget, report_periods={'2026-09-30'})


def test_relevant_period_cannot_bypass_evidence_budget(db):
    prior, current = pair()
    stage(db, current)
    with pytest.raises(ValueError, match='evidence budget'):
        batch.staged_comparisons(db, byte_budget=len(current['raw'])-1, report_periods={'2026-09-30'})


def _independent_peer(cik, serial, *, filed=None):
    from test_direct_13f_evidence import peer
    item = peer(cik, serial=serial, filed=filed)
    item['metadata']['url'] = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{item['metadata']['key']}.txt"
    return item


def test_new_other_quarter_sources_cannot_erase_existing_value_hold(db):
    from test_direct_13f_publication import document
    from app.services.direct_feed_collection import parse_document
    from app.services.direct_13f_evidence import value_consistency_issues
    target = document(rows=[('000361105', 100, 100, '')])
    target_id = stage(db, target)
    for cik, serial in [('0000000001', 2), ('0000000002', 3)]:
        stage(db, _independent_peer(cik, serial))
    _, parsed, _ = parse_document('sec_13f', target['raw'], target['metadata'])
    before = batch.staged_comparisons(db, byte_budget=100_000_000, report_periods={'2026-09-30'})
    expected = value_consistency_issues(parsed, before)
    assert expected
    for serial in range(4, 503):
        stage(db, document(quarter=2, serial=serial))
    stage(db, _independent_peer('0000000003', 503, filed='2026-10-07'))
    after = batch.staged_comparisons(db, byte_budget=100_000_000, report_periods={'2026-09-30'})
    assert len(after) == 4
    assert value_consistency_issues(parsed, after) == expected
    result = batch.publish_13f_batch(db, identifier_documents=[], limit=1)
    assert result['results'][0]['document_id'] == target_id
    assert result['results'][0]['status'] == 'held'
    assert result['results'][0]['value_issues'] == expected
    assert db.scalar(select(func.count()).select_from(Event)) == 0


def test_mixed_quarter_batch_keeps_complete_peers_and_target_order(db):
    from test_direct_13f_publication import document
    prior, current = pair()
    ids = [stage(db, prior), stage(db, current)]
    for serial in range(3, 503):
        stage(db, document(quarter=2 if serial % 2 else 3, serial=serial))
    result = batch.publish_13f_batch(db, identifier_documents=[], limit=2)
    assert [r['document_id'] for r in result['results']] == ids
    assert result['comparison_documents'] == 502
    assert result['comparison_group_counts'] == {'2026-06-30':251, '2026-09-30':251}
    assert result['feed_events'] > 0
    assert all(len(json.loads(r.report_json)['evidence']['comparisons']) == 251
               for r in db.scalars(select(DirectFeedPublication)))


@pytest.mark.parametrize('bound', ['inventory', 'source', 'summary', 'missing'])
def test_incomplete_peer_inventory_stops_before_any_publication(db, monkeypatch, bound):
    from test_direct_13f_publication import document
    for serial in range(1, 4):
        stage(db, document(serial=serial))
    if bound == 'inventory': monkeypatch.setattr(batch, 'MAX_SCAN_DOCUMENTS', 2)
    if bound == 'source': monkeypatch.setattr(batch, 'MAX_SOURCE_BYTES', 1)
    if bound == 'summary': monkeypatch.setattr('app.services.direct_13f_evidence.MAX_STREAM_SUMMARY_BYTES', 1)
    if bound == 'missing':
        db.scalar(select(DirectFeedRevision)).source_bytes = None
        db.commit()
    monkeypatch.setattr(batch, 'publish_13f_document', lambda *a, **k: pytest.fail('Partial evidence published'))
    with pytest.raises(ValueError):
        batch.publish_13f_batch(db, identifier_documents=[], limit=1)
    db.rollback()
    assert db.scalar(select(func.count()).select_from(DirectFeedPublication)) == 0
    assert db.scalar(select(func.count()).select_from(Event)) == 0


def test_chunked_source_fetch_preserves_each_original(db, monkeypatch):
    from test_direct_13f_publication import document
    sources = [document(serial=n) for n in range(1, 8)]
    for item in sources: stage(db, item)
    monkeypatch.setattr(batch, 'FETCH_DOCUMENTS', 2)
    monkeypatch.setattr(batch, 'FETCH_BYTES', len(sources[0]['raw']) + 1)
    result = batch.staged_comparisons(db, byte_budget=100_000_000, report_periods={'2026-09-30'})
    assert [(d['raw'], d['content_hash']) for d in result] == [(d['raw'],d['content_hash']) for d in reversed(sources)]


def test_separate_quarter_budgets_keep_complete_inputs_and_global_scan_bound(db, monkeypatch):
    prior, current = pair()
    stage(db, prior); stage(db, current)
    # Both individual groups fit; their union is not one prepared evidence object.
    budget = max(len(prior['raw']),len(current['raw']))
    groups = batch.staged_comparison_groups(db, byte_budget=budget,
        report_periods={'2026-06-30','2026-09-30'})
    assert {p:[d['content_hash'] for d in g] for p,g in groups.items()} == {
        '2026-06-30':[prior['content_hash']], '2026-09-30':[current['content_hash']]}
    with pytest.raises(ValueError, match='Combined comparison cohort exceeds evidence budget'):
        batch.staged_comparisons(db, byte_budget=budget, report_periods=set(groups))
    monkeypatch.setattr(batch, 'MAX_SCAN_BYTES', budget)
    with pytest.raises(ValueError, match='Complete staged source scan exceeds byte bounds'):
        batch.staged_comparison_groups(db, byte_budget=budget, report_periods=set(groups))


def test_persistent_hold_cannot_starve_later_ready_retry(db):
    from app.services.direct_feed_worker import DirectFeedPublication
    from test_direct_13f_publication import document
    blocked = stage(db, document(serial=9))
    row = db.get(DirectFeedDocument, blocked)
    row.metadata_json = json.dumps({**json.loads(row.metadata_json), 'filing_date':'2099-01-01'})
    db.commit()
    prior, current = pair()
    ready = stage(db, current)
    first = batch.publish_13f_batch(db, identifier_documents=[], limit=2)
    assert [r['status'] for r in first['results']] == ['held','waiting']
    stage(db, prior)
    assert batch.publish_13f_batch(db, identifier_documents=[], limit=1)['processed'] == 1
    held_receipt = db.scalar(select(DirectFeedPublication).where(DirectFeedPublication.document_id==blocked))
    held_before=(held_receipt.updated_at,held_receipt.report_json)
    one=batch.publish_13f_batch(db,identifier_documents=[],limit=1,retry_waiting=True)
    two=batch.publish_13f_batch(db,identifier_documents=[],limit=1,retry_waiting=True)
    assert one['results'][0]['document_id']==blocked
    assert two['results'][0]['document_id']==ready
    assert two['results'][0]['derived_state']=='published' and two['feed_events']>0
    count=db.scalar(select(func.count()).select_from(Event))
    three=batch.publish_13f_batch(db,identifier_documents=[],limit=1,retry_waiting=True)
    assert three['results'][0]['document_id']==blocked and three['feed_events']==0
    assert db.scalar(select(func.count()).select_from(Event))==count
    db.refresh(held_receipt)
    assert (held_receipt.updated_at,held_receipt.report_json)==held_before


def test_retry_cursor_rotates_within_bound_and_wraps_without_duplicates(db):
    from datetime import datetime,timezone
    from app.models import InsightsSnapshot
    from app.services.direct_feed_worker import DirectFeedPublication
    from test_direct_13f_publication import document
    ids=[]
    for serial in range(20,25):
        source=document(serial=serial);document_id=stage(db,source);ids.append(document_id)
        db.add(DirectFeedPublication(document_id=document_id,source_hash=source['content_hash'],
            metadata_hash='fixture',source_generation=1,publish_since='2026-10-01',status='held',
            report_json='{}',updated_at=datetime.now(timezone.utc)))
        db.commit()
    query=select(DirectFeedDocument.id).join(DirectFeedPublication,
        DirectFeedPublication.document_id==DirectFeedDocument.id).where(DirectFeedPublication.status=='held')
    position=None;seen=[]
    for expected in [ids[:2],ids[2:4],[ids[4],ids[0]]]:
        selected=batch._retry_ids(db,query,2,position)
        assert selected==expected and len(set(selected))==len(selected)
        seen.extend(selected);position=selected[-1]
    assert set(seen)==set(ids)
    assert db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY) is None


def test_retry_cursor_compare_and_set_cannot_rewind_newer_batch(db):
    from app.models import InsightsSnapshot
    assert batch._save_retry_position(db,1,None,10)
    old=db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).payload_json
    assert not batch._save_retry_position(db,1,None,5)
    assert batch._save_retry_position(db,1,old,20)
    assert not batch._save_retry_position(db,1,old,10)
    current=db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY)
    stamp=current.fetched_at
    assert json.loads(current.payload_json)['last_document_id']==20
    assert not batch._save_retry_position(db,1,current.payload_json,20)
    assert db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).fetched_at==stamp


def test_retry_cursor_cannot_cross_source_generation_or_pause(db):
    from app.models import InsightsSnapshot
    from app.services.feed_source_control import select_feed_source,FeedSourceMismatch
    from test_direct_13f_publication import SINCE
    assert batch._save_retry_position(db,1,None,10)
    old=db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).payload_json
    select_feed_source(db,feed='sec_13f',provider='sec_edgar',publish_since=SINCE,
        expected_generation=1,reason='New selected generation');db.commit()
    assert batch._retry_position(db,2)==(None,old)
    db.rollback()
    with pytest.raises(FeedSourceMismatch,match='generation'):
        batch._save_retry_position(db,1,old,20)
    assert batch._save_retry_position(db,2,old,20)
    latest=db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).payload_json
    select_feed_source(db,feed='sec_13f',provider='paused',publish_since=SINCE,
        expected_generation=2,reason='Pause fixture');db.commit()
    with pytest.raises(FeedSourceMismatch):batch._save_retry_position(db,2,latest,30)
    assert db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).payload_json==latest


@pytest.mark.parametrize('state', [[],{'version':1,'generation':1,'last_document_id':True},
    {'version':1,'generation':1,'last_document_id':0},
    {'version':1,'generation':False,'last_document_id':4}])
def test_invalid_retry_rotation_state_fails_before_publication(db,state):
    from datetime import datetime,timezone
    from app.models import InsightsSnapshot
    db.add(InsightsSnapshot(kind=batch.RETRY_POSITION_KEY,source='sec_edgar',
        fetched_at=datetime.now(timezone.utc),payload_json=json.dumps(state)));db.commit()
    with pytest.raises(ValueError,match='retry position'):
        batch.publish_13f_batch(db,identifier_documents=[],retry_waiting=True)
    db.rollback()
    assert db.scalar(select(func.count()).select_from(Event))==0


def test_combined_batch_publishes_new_prior_before_retry_without_duplicates(db, monkeypatch):
    prior, current = pair()
    current_id = stage(db, current)
    assert batch.publish_13f_batch(db, identifier_documents=[])['results'][0]['status'] == 'waiting'
    prior_id = stage(db, prior)
    scans = []
    original = batch._staged_sources
    def counted(*args, **kwargs):
        scans.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(batch, '_staged_sources', counted)
    result = batch.publish_13f_batch(db, identifier_documents=[], limit=2, include_waiting=True)
    assert [r['document_id'] for r in result['results']] == [prior_id, current_id]
    assert result['results'][1]['derived_state'] == 'published' and result['feed_events'] > 0
    assert len(scans) == 1
    count = db.scalar(select(func.count()).select_from(Event))
    repeat = batch.publish_13f_batch(db, identifier_documents=[], limit=2, include_waiting=True)
    assert repeat['processed'] == 0
    assert len(scans) == 1 and db.scalar(select(func.count()).select_from(Event)) == count


@pytest.mark.parametrize('combined', [False, True])
def test_first_visits_publish_prior_first_even_when_acquired_last(db, combined):
    from test_direct_13f_preparation import warm
    from app.services.direct_13f_preparation import ensure_prepared_13f_schema
    ensure_prepared_13f_schema(db.bind)
    prior, current = pair()
    current_id = stage(db, current)
    prior_id = stage(db, prior)
    warm(db)
    result = batch.publish_13f_batch(db, identifier_documents=[], limit=2, include_waiting=combined, use_prepared_peers=True)
    assert [r['document_id'] for r in result['results']] == [prior_id, current_id]
    assert result['results'][1]['derived_state'] == 'published'
    assert result['feed_events'] > 0


def test_combined_batch_rotates_holds_while_new_filings_keep_arriving(db):
    from test_direct_13f_publication import document
    held = []
    for serial in range(10, 13):
        document_id = stage(db, document(serial=serial))
        row = db.get(DirectFeedDocument, document_id)
        row.metadata_json = json.dumps({**json.loads(row.metadata_json), 'filing_date':'2099-01-01'})
        db.commit()
        held.append(document_id)
    assert all(r['status'] == 'held' for r in batch.publish_13f_batch(db, identifier_documents=[])['results'])
    for serial, expected in zip(range(30, 33), held):
        new_id = stage(db, document(serial=serial, quarter=2))
        result = batch.publish_13f_batch(db, identifier_documents=[], limit=2, include_waiting=True)
        assert [r['document_id'] for r in result['results']] == [new_id, expected]
        assert result['feed_events'] == 0


@pytest.mark.parametrize('new_count,retry_count,limit', [(5,0,4),(0,5,4),(1,5,4),(5,1,4),(5,5,5)])
def test_combined_batch_fills_spare_capacity_and_preserves_retry_order(db, new_count, retry_count, limit):
    from test_direct_13f_publication import document
    from app.models import InsightsSnapshot
    retries=[]
    for serial in range(10,10+retry_count):
        document_id=stage(db,document(serial=serial))
        row=db.get(DirectFeedDocument,document_id)
        row.metadata_json=json.dumps({**json.loads(row.metadata_json),'filing_date':'2099-01-01'})
        db.commit(); retries.append(document_id)
    batch.publish_13f_batch(db,identifier_documents=[])
    new=[stage(db,document(serial=serial,quarter=2)) for serial in range(40,40+new_count)]
    result=batch.publish_13f_batch(db,identifier_documents=[],limit=limit,include_waiting=True)
    selected=[r['document_id'] for r in result['results']]
    retry_slots=min(retry_count,max(limit//2,limit-new_count))
    assert selected == new[:limit-retry_slots]+retries[:retry_slots]
    assert len(selected)==min(limit,new_count+retry_count) and len(set(selected))==len(selected)
    cursor=db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY)
    if retry_slots:
        assert json.loads(cursor.payload_json)['last_document_id']==retries[retry_slots-1]
    else:
        assert cursor is None


@pytest.mark.parametrize('kwargs', [{'limit':1,'include_waiting':True}, {'retry_waiting':True,'include_waiting':True}])
def test_combined_invalid_limits_fail_before_reading_database(kwargs):
    with pytest.raises(ValueError, match='Combined publication'):
        batch.publish_13f_batch(None,identifier_documents=[],**kwargs)


def test_disabled_publisher_imports_no_application_or_database_modules():
    import os, subprocess, sys
    script = "import runpy,sys; sys.argv=['publisher','--include-waiting']; runpy.run_module('app.jobs.publish_direct_13fs',run_name='__main__'); assert not any(n == 'sqlalchemy' or n.startswith('app.services.') or n == 'app.db' for n in sys.modules)"
    result = subprocess.run([sys.executable,'-c',script],env={**os.environ,'DIRECT_13F_PUBLICATION_ENABLED':'false'},capture_output=True,text=True,timeout=30)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status']=='disabled'


@pytest.mark.parametrize('argv', [['--include-waiting','--retry-waiting'], ['--include-waiting','--limit','1']])
def test_combined_cli_rejects_ambiguous_or_starving_configuration(monkeypatch, argv):
    from app.jobs import publish_direct_13fs as job
    monkeypatch.setenv('DIRECT_13F_PUBLICATION_ENABLED','true')
    monkeypatch.setattr('sys.argv',['publisher',*argv])
    monkeypatch.setattr('app.db.SessionLocal',lambda:pytest.fail('Opened database before argument validation'))
    with pytest.raises(SystemExit) as exc:
        job.main()
    assert exc.value.code==2


def test_enabled_cli_forwards_combined_mode_and_preserves_partial_exit(monkeypatch, capsys):
    from types import SimpleNamespace
    from contextlib import nullcontext
    from app.jobs import publish_direct_13fs as job
    monkeypatch.setenv('DIRECT_13F_PUBLICATION_ENABLED','true')
    monkeypatch.setattr('sys.argv',['publisher','--include-waiting','--limit','20','--identifier-manifest','reviewed.json','--staged-identifiers','--staged-references'])
    session=object();identifiers=[object()];seen=[]
    monkeypatch.setattr('app.background_job_guard.check_background_job_guard',lambda *_:SimpleNamespace(proceed=True))
    monkeypatch.setattr('app.db.SessionLocal',lambda:nullcontext(session))
    monkeypatch.setattr('app.services.direct_13f_identifiers.load_staged_identifiers',lambda db,path:identifiers if db is session and path=='reviewed.json' else pytest.fail('Wrong manifest'))
    def publish(db, **kwargs):
        assert db is session
        seen.append(kwargs)
        return {'status':'partial','processed':20,'email_deliveries':0}
    monkeypatch.setattr(batch,'publish_13f_batch',publish)
    with pytest.raises(SystemExit) as exc:
        job.main()
    assert exc.value.code==1
    assert seen==[dict(identifier_documents=identifiers,limit=20,retry_waiting=False,use_staged_references=True,include_waiting=True)]
    assert json.loads(capsys.readouterr().out)['status']=='partial'



def test_reference_scope_over_5000_loads_complete_evidence_in_bounded_queries(db):
    from sqlalchemy import event
    from app.services.institutional_reference import capture_reference, stage_reference, load_reference_batch
    from test_institutional_reference import Client, payload, NOW, PERIOD
    scopes={(f'{n:09d}',PERIOD) for n in range(5501)}
    expected=[]
    for n in (0,5500):
        doc=capture_reference(Client(payload()),cusip=f'{n:09d}',report_period=PERIOD,observed_at=NOW)
        stage_reference(db,doc);db.commit();expected.append(doc)
    statements=[]
    def record(connection,cursor,statement,parameters,context,executemany):
        statements.append((statement,parameters))
    event.listen(db.bind,'before_cursor_execute',record)
    try:
        assert load_reference_batch(db,scopes)==expected
    finally:
        event.remove(db.bind,'before_cursor_execute',record)
    assert len(statements)==2
    assert all(len(parameters)<=5001 for _,parameters in statements)


@pytest.mark.parametrize('bound',['scope','bytes','late_tamper'])
def test_chunked_reference_bounds_and_integrity_apply_across_all_chunks(db,monkeypatch,bound):
    from app.services import institutional_reference as reference
    from test_institutional_reference import Client,payload,NOW,PERIOD
    docs=[]
    for n in (0,1):
        doc=reference.capture_reference(Client(payload()),cusip=f'{n:09d}',report_period=PERIOD,observed_at=NOW)
        reference.stage_reference(db,doc);db.commit();docs.append(doc)
    monkeypatch.setattr(reference,'REFERENCE_QUERY_SCOPES',1)
    if bound=='scope':monkeypatch.setattr(reference,'MAX_REFERENCE_SCOPES',1)
    if bound=='bytes':
        from app.services.direct_feed_store import dumps
        monkeypatch.setattr(reference,'MAX_REFERENCE_BYTES',len(dumps(docs[0]).encode())+1)
    if bound=='late_tamper':
        row=db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.source_key=='000000001:'+PERIOD))
        saved=db.scalar(select(DirectFeedRevision).where(DirectFeedRevision.document_id==row.id))
        saved.source_bytes+=b'changed';db.commit()
    with pytest.raises(ValueError):
        reference.load_reference_batch(db,{(f'{n:09d}',PERIOD) for n in (0,1)})
    assert db.scalar(select(func.count()).select_from(Event))==0



def _padded_source(serial, size=10000):
    from test_direct_13f_publication import document
    doc=document(serial=serial,quarter=2)
    assert len(doc['raw']) < size
    doc['raw'] += b'\n' * (size-len(doc['raw']))
    doc['content_hash']=hashlib.sha256(doc['raw']).hexdigest()
    return doc


def test_target_byte_budget_defers_whole_filings_until_next_batch(db,monkeypatch):
    ids=[stage(db,_padded_source(n)) for n in range(10,14)]
    monkeypatch.setattr(batch,'MAX_TARGET_BYTES',20000)
    first=batch.publish_13f_batch(db,identifier_documents=[],limit=4)
    second=batch.publish_13f_batch(db,identifier_documents=[],limit=4)
    assert [r['document_id'] for r in first['results']]==ids[:2]
    assert [r['document_id'] for r in second['results']]==ids[2:]
    assert first['comparison_documents']==second['comparison_documents']==4
    assert batch.publish_13f_batch(db,identifier_documents=[],limit=4)['processed']==0
    assert db.scalar(select(func.count()).select_from(DirectFeedPublication))==4


def test_byte_limited_combined_batch_preserves_both_queues_and_retry_cursor(db,monkeypatch):
    from app.models import InsightsSnapshot
    retries=[]
    for n in range(10,13):
        document_id=stage(db,_padded_source(n));retries.append(document_id)
        row=db.get(DirectFeedDocument,document_id)
        row.metadata_json=json.dumps({**json.loads(row.metadata_json),'filing_date':'2099-01-01'});db.commit()
    batch.publish_13f_batch(db,identifier_documents=[])
    new=[stage(db,_padded_source(n)) for n in range(20,23)]
    monkeypatch.setattr(batch,'MAX_TARGET_BYTES',20000)
    for new_id,retry_id in zip(new,retries):
        result=batch.publish_13f_batch(db,identifier_documents=[],limit=6,include_waiting=True)
        assert [r['document_id'] for r in result['results']]==[new_id,retry_id]
        assert result['comparison_documents']==6
        assert json.loads(db.get(InsightsSnapshot,batch.RETRY_POSITION_KEY).payload_json)['last_document_id']==retry_id
    assert db.scalar(select(func.count()).select_from(Event))==0


def test_target_byte_budget_does_not_skip_large_next_retry_to_fit_smaller_one(db,monkeypatch):
    ids=[stage(db,_padded_source(10,10000)),stage(db,_padded_source(11,15000)),stage(db,_padded_source(12,5000))]
    monkeypatch.setattr(batch,'MAX_TARGET_BYTES',20000)
    assert batch._bound_target_work(db,ids,ids)==([ids[0]],[ids[0]])
    assert batch._bound_target_work(db,ids[1:],ids[1:])==(ids[1:],ids[1:])


def test_target_byte_budget_reuses_spare_bytes_without_losing_group_order(db,monkeypatch):
    new=[stage(db,_padded_source(n,15000)) for n in range(10,13)]
    retry=[stage(db,_padded_source(20,5000))]
    monkeypatch.setattr(batch,'MAX_TARGET_BYTES',40000)
    assert batch._bound_target_work(db,new+retry,retry)==(new[:2]+retry,retry)


@pytest.mark.parametrize('defect',['missing','oversized','impossible_budget'])
def test_invalid_target_original_or_budget_fails_before_publication(db,monkeypatch,defect):
    document_id=stage(db,_padded_source(10))
    if defect=='missing':
        row=db.scalar(select(DirectFeedRevision).where(DirectFeedRevision.document_id==document_id));row.source_bytes=None;db.commit()
    elif defect=='oversized':monkeypatch.setattr(batch,'MAX_SOURCE_BYTES',9999)
    else:monkeypatch.setattr(batch,'MAX_TARGET_BYTES',9999)
    monkeypatch.setattr(batch,'publish_13f_document',lambda *a,**k:pytest.fail('Invalid target was published'))
    with pytest.raises(ValueError):batch.publish_13f_batch(db,identifier_documents=[])
    assert db.scalar(select(func.count()).select_from(DirectFeedPublication))==0
