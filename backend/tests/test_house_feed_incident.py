from datetime import date
import json

from sqlalchemy import select

from app.models import Member
from app.services import direct_congress_worker as worker
from app.services.direct_feed_store import DirectFeedDocument, discover, record_document
from test_house_common_stock_classification import db, MANIFEST, original
from test_house_reviewed_member_name import DIRECTORY, FIXTURES, META


def test_bad_house_documents_do_not_stop_real_later_filing(db):
    conflict = next(case for case in MANIFEST['cases'] if case['document_id']==11451)
    bad_raw, text, parsed = original(conflict)
    doc = discover(db,'house_ptr',conflict['metadata'])
    record_document(db,doc,bad_raw,text,parsed)
    identity=worker.resolve_direct_member(conflict['metadata'],'house',DIRECTORY)['member']
    stored=Member(**{key:identity[key] for key in ('bioguide_id','first_name','last_name','party','state')},chamber='senate')
    db.add(stored)

    malformed = DirectFeedDocument(feed='house_ptr',source_key='isolated-malformed',source_url=META['url'],
        metadata_json=json.dumps({**META,'member_name':['invalid']}),status='parsed')
    db.add(malformed)
    db.commit()

    valid=discover(db,'house_ptr',META)
    raw=(FIXTURES/'house_allen_2026_10_14.pdf').read_bytes()
    text, parsed, reasons=worker.parse_document('house_ptr',raw,META)
    assert not reasons
    record_document(db,valid,raw,text,parsed)
    db.commit()
    result=worker.publish_batch(db,feed='house_ptr',directory=DIRECTORY)
    rows={row['document_id']:row for row in result['results']}
    assert rows[doc.id]['code']=='member_identity_conflict'
    assert rows[doc.id]['identity']['bioguide_id']=='H001082'
    assert rows[malformed.id]['code']=='unverified_staged_document'
    assert rows[valid.id]['inserted_events']==2
    assert db.get(Member,stored.id).chamber=='senate'
    receipt=db.scalar(select(worker.DirectFeedPublication).where(worker.DirectFeedPublication.document_id==doc.id))
    assert receipt.status=='held' and json.loads(receipt.report_json)['identity']['stored_chamber']=='senate'
    assert worker.publish_batch(db,feed='house_ptr',directory=DIRECTORY,retry_held=True)['inserted_events']==0


def test_truncated_original_is_held_before_projection(db):
    raw=b'%PDF-1.4\ninvalid truncated PDF'
    doc=discover(db,'house_ptr',META)
    record_document(db,doc,raw,'',{})
    db.commit()
    row=worker.publish_document(db,doc.id,directory=DIRECTORY)
    assert row['code']=='source_parse_failed'
    assert row['email_deliveries']==0


def test_exact_house_backfill_target_cannot_select_other_documents(db):
    raw=(FIXTURES/'house_allen_2026_10_14.pdf').read_bytes()
    text,parsed,reasons=worker.parse_document('house_ptr',raw,META)
    assert not reasons
    target=discover(db,'house_ptr',META)
    record_document(db,target,raw,text,parsed)
    untouched=DirectFeedDocument(feed='house_ptr',source_key='unselected',source_url=META['url'],
        metadata_json='{}',status='parsed')
    db.add(untouched)
    db.commit()
    result=worker.publish_batch(db,feed='house_ptr',directory=DIRECTORY,document_ids=[target.id])
    assert result['inserted_events']==2 and result['unselected_document_ids']==[]
    assert [row['document_id'] for row in result['results']]==[target.id]
    repeat=worker.publish_batch(db,feed='house_ptr',directory=DIRECTORY,document_ids=[target.id])
    assert repeat['inserted_events']==0 and repeat['unselected_document_ids']==[target.id]
