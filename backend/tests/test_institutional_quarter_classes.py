from copy import deepcopy
from datetime import datetime,timezone
from pathlib import Path
import base64,gzip,hashlib,json
import pytest
from app.services import institutional_reference as ref,institutional_quarter_classes as classes
from test_direct_13f_worker import db

NOW='2026-12-01T05:00:00+00:00'


def originals():
    rows=json.loads(gzip.decompress((Path(__file__).parent/'fixtures/quarter_classes/references.json.gz').read_bytes()))['sources']
    result={}
    for row in rows:
        raw=base64.b64decode(row['raw_base64'])
        assert hashlib.sha256(raw).hexdigest()==row['content_hash']
        result[row['key']]=json.loads(raw)
    assert len(result)==667
    return result


def identity(document,now=NOW):
    return ref.reference_identity(document,cusip=document['query']['cusip'],report_period=document['query']['date'],observed_by=now)


def test_complete_retained_scope_recovers_only_442_dated_issuer_and_class_matches():
    rows=originals();recovered=[];old=[];held=[]
    for key,doc in rows.items():
        before=deepcopy(doc);result=identity(doc)
        assert doc==before
        if result.get('identity_basis')=='dated_reference_and_sec_quarter_class':
            recovered.append(key)
            proof,=result['reviewed_identity_evidence']
            assert proof['cusip']==doc['query']['cusip'] and proof['report_period']==doc['query']['date']
            assert proof['symbol']==result['symbol'] and proof['cik']==doc['response']['results'][0]['cik'].zfill(10)
            assert proof['security_description'] in classes.ORDINARY
            assert result['observed_at']>=proof['observed_at']
            assert result['source_availability_basis']=='latest_reference_or_class_observation'
            assert result['share_class_figi'] is None
            # No historical acceptance before the independent class observation.
            assert identity(doc,'2026-12-01T04:39:00+00:00')['status']=='held'
        elif result['status']=='verified':old.append(key)
        else:held.append(key)
    assert (len(recovered),len(old),len(held))==(442,4,221)
    for key in ('00123Q807:2026-06-30','02079K404:2026-06-30','02079K404:2026-09-30'):
        assert key in held  # AGNCO/GOOGM preferred shares never become common.


@pytest.mark.parametrize('field,value',[
    ('ticker','WRONG'),('cik','1'),('primary_exchange','OTC Link'),('type','PFD'),
    ('type','ETF'),('currency_name','eur'),('active',False),('locale','global'),
    ('share_class_figi','BAD'),('composite_figi','BAD'),
])
def test_class_evidence_does_not_override_listing_or_issuer_conflicts(field,value):
    doc=originals()['G00350119:2026-09-30'];doc['response']['results'][0][field]=value
    doc['response_sha256']=ref._digest(doc['response'])
    assert identity(doc)['status']=='held'


def test_no_future_quarter_or_current_directory_only_admission():
    assert classes.ordinary_class('G00350119','2026-12-31',symbol='LOBO',cik='0001831868',exchange='XNAS',observed_by=datetime.now(timezone.utc)) is None
    assert identity(originals()['78409V112:2026-06-30'])['status']=='held'


def test_original_list_integrity_is_required(tmp_path,monkeypatch):
    filename=classes.LISTS['2026-09-30'][0]
    (tmp_path/(filename+'.gz')).write_bytes(gzip.compress(b'not the SEC original'))
    monkeypatch.setattr(classes,'ROOT',tmp_path)
    classes._entries.cache_clear()
    try:
        with pytest.raises(ValueError,match='checksum'):classes._entries('2026-09-30')
    finally:classes._entries.cache_clear()


def test_actual_publication_keeps_positions_and_dates_and_does_not_send(db):
    from sqlalchemy import select,func
    from app.models import InstitutionalPosition,Event,EmailDelivery
    from test_direct_13f_reference_mapping import run,snapshot
    from test_direct_13f_publication import document
    cusip='G00350119';sources=originals()
    refs=[sources[cusip+':2026-06-30'],sources[cusip+':2026-09-30']]
    prior=document(quarter=2,serial=2,rows=[(cusip,10_000_000,100_000_000,'')])
    current=document(rows=[(cusip,30_000_000,300_000_000,'')])
    run(db,prior);run(db,current)
    before={p.id:(p.filing_id,p.cusip,p.shares,p.value_usd,p.filing_date) for p in db.scalars(select(InstitutionalPosition))}
    assert run(db,prior,refs)['enriched_positions']==1
    result=run(db,current,refs)
    assert result['status']=='published' and result['enriched_positions']==1
    assert {p.id:(p.filing_id,p.cusip,p.shares,p.value_usd,p.filing_date) for p in db.scalars(select(InstitutionalPosition))}==before
    assert {p.normalized_symbol for p in db.scalars(select(InstitutionalPosition).where(InstitutionalPosition.cusip==cusip))}=={'LOBO'}
    # This fixture has no market eligibility for LOBO: resolving identity must
    # not bypass the independent event/publication eligibility checks.
    assert list(db.scalars(select(Event)))==[]
    saved=snapshot(db)
    assert run(db,current,refs)['feed_events']==0
    assert snapshot(db)==saved and db.scalar(select(func.count()).select_from(EmailDelivery))==0
