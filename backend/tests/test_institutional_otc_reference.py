from copy import deepcopy
from datetime import datetime,timezone
import hashlib,json
from pathlib import Path
import pytest
from sqlalchemy import create_engine,select
from sqlalchemy.orm import Session
from app.db import Base
from app.services import institutional_reference as ref
from app.services.direct_feed_store import DirectFeedDocument
from test_institutional_reference import Client,payload,CUSIP,PERIOD,NOW
from test_direct_13f_worker import db

def otc(value=None,stamp=NOW):
    value=deepcopy(value or payload());value['results'][0].update(market='otc',primary_exchange='OTC Link')
    return ref.capture_reference(Client(value),cusip=CUSIP,report_period=PERIOD,observed_at=stamp,market='otc')

def test_complete_captured_dated_otc_sources_match_independent_share_classes():
    data=json.loads((Path(__file__).parent/'fixtures/otc_reference/sources.json').read_text())
    assert len(data)==10
    for row in data:
        doc=row['document'];q=doc['query']
        assert hashlib.sha256(json.dumps(doc['response'],sort_keys=True,separators=(',',':')).encode()).hexdigest()==doc['response_sha256']
        result=ref.reference_identity(doc,cusip=q['cusip'],report_period=q['date'],observed_by=doc['observed_at'])
        assert result['status']=='verified' and result['market']=='otc'
        assert result['share_class_figi']==row['openfigi']['shareClassFIGI']
        assert result['symbol']==row['openfigi']['ticker']
        assert result['source_availability_basis']=='reference_observed_at'

@pytest.mark.parametrize('field,value',[('type','PFD'),('type','WARRANT'),('type','UNIT'),('type','FUND'),('share_class_figi',None),('share_class_figi','BAD'),('locale','global'),('currency_name','eur'),('active',False)])
def test_otc_does_not_relax_class_currency_or_identifier_checks(field,value):
    p=payload();p['results'][0][field]=value
    result=ref.reference_identity(otc(p),cusip=CUSIP,report_period=PERIOD,observed_by=NOW)
    assert result['reason']=='unsupported_reference_security'

def test_query_market_and_original_response_must_agree():
    doc=ref.capture_reference(Client(payload()),cusip=CUSIP,report_period=PERIOD,observed_at=NOW,market='otc')
    assert ref.reference_identity(doc,cusip=CUSIP,report_period=PERIOD,observed_by=NOW)['status']=='held'
    with pytest.raises(ValueError):ref.reference_query(CUSIP,PERIOD,market='crypto')
    doc=otc();doc['query']['market']='stocks'
    with pytest.raises(ValueError):ref.reference_identity(doc,cusip=CUSIP,report_period=PERIOD,observed_by=NOW)

def test_separate_staging_repeat_batch_and_future_stock_retry():
    engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(engine)
    empty=ref.capture_reference(Client({'status':'OK','results':[]}),cusip=CUSIP,report_period=PERIOD,observed_at=NOW)
    later='2026-10-10T06:25:00+00:00'
    with Session(engine) as db:
        ref.stage_reference(db,empty);db.commit()
        assert ref.next_reference_market(db,cusip=CUSIP,report_period=PERIOD,observed_by=later)=='otc';db.rollback()
        original=db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.feed==ref.FEED))
        before=(original.content_hash,original.parsed_json,original.checked_at);db.rollback()
        candidate=otc(stamp=later);ref.stage_reference(db,candidate);db.commit()
        assert ref.load_reference(db,cusip=CUSIP,report_period=PERIOD)==empty
        assert ref.load_reference(db,cusip=CUSIP,report_period=PERIOD,market='otc')==candidate
        assert len(ref.load_reference_batch(db,[(CUSIP,PERIOD)]))==2;db.rollback()
        ref.stage_reference(db,candidate);db.commit()
        db.refresh(original);assert (original.content_hash,original.parsed_json,original.checked_at)==before
        assert ref.next_reference_market(db,cusip=CUSIP,report_period=PERIOD,observed_by=later)=='stocks';db.rollback()
        staged=db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.feed==ref.OTC_FEED));staged.feed='massive_reference_wrong';db.commit()
        # The stock row was never replaced by the OTC result.
        assert ref.load_reference(db,cusip=CUSIP,report_period=PERIOD)==empty
    engine.dispose()

def test_actual_batch_reads_otc_and_stock_evidence_without_history_or_delivery_change(db):
    from app.services.direct_13f_batch import publish_13f_batch
    from test_direct_13f_reference_mapping import docs,stage,snapshot
    from app.models import InstitutionalPosition,EmailDelivery,Event
    from sqlalchemy import func
    prior,current=docs();stage(db,prior);stage(db,current)
    first=publish_13f_batch(db,identifier_documents=[])
    assert all(r['status']=='waiting' for r in first['results'])
    before={p.id:(p.filing_id,p.cusip,p.shares,p.value_usd,p.filing_date) for p in db.scalars(select(InstitutionalPosition))}
    db.commit()
    for period in ('2026-06-30','2026-09-30'):
        empty=ref.capture_reference(Client({'status':'OK','results':[]}),cusip='000361108',report_period=period,observed_at=NOW)
        value=payload();value['results'][0].update(market='otc',ticker='NEW')
        candidate=ref.capture_reference(Client(value),cusip='000361108',report_period=period,observed_at=NOW,market='otc')
        ref.stage_reference(db,empty);db.commit();ref.stage_reference(db,candidate);db.commit()
    result=publish_13f_batch(db,identifier_documents=[],retry_waiting=True,use_staged_references=True)
    assert result['reference_documents']==4 and result['feed_events']>0
    assert sum(r.get('enriched_positions',0) for r in result['results'])==2
    assert {p.id:(p.filing_id,p.cusip,p.shares,p.value_usd,p.filing_date) for p in db.scalars(select(InstitutionalPosition))}==before
    for event in db.scalars(select(Event)):
        evidence=json.loads(event.payload_json)['identifier_reference_evidence']
        assert all(e['market']=='otc' for e in evidence)
    saved=snapshot(db)
    assert publish_13f_batch(db,identifier_documents=[],retry_waiting=True,use_staged_references=True)['processed']==0
    assert snapshot(db)==saved and db.scalar(select(func.count()).select_from(EmailDelivery))==0
