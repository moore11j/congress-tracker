from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from xml.etree import ElementTree

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from app.clients.direct_sources import DirectSourceClient, DirectSourceError
from app.db import Base
from app.models import EmailDelivery, Event, InsiderTransactionNormalized
from app.services import direct_feed_collection as collect, direct_feed_worker as worker, sec_current_form4
from app.services.direct_feed_store import DirectFeedDocument, discover
from app.services.feed_source_control import select_feed_source

FIXTURES=Path(__file__).with_name('fixtures')/'sec_current_dec7'
NOW=datetime.fromisoformat('2026-12-07T21:59:00-05:00')
CAPTURED=datetime.fromisoformat('2026-12-08T00:54:00-05:00')
ACCESSION='0001628280-26-077798'


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)


def test_official_current_accessions_are_deduplicated_and_url_bound():
    raw=(FIXTURES/'current-form4.atom').read_bytes()
    rows,receipt=sec_current_form4.current_observation(raw,CAPTURED)
    assert len(rows)==len({row['key'] for row in rows})==47
    navan=next(row for row in rows if row['key']==ACCESSION)
    assert navan['cik']=='0001639723' and navan['filing_date']=='2026-12-07'
    assert sec_current_form4.eligible(navan,NOW)
    assert receipt['current_day_accessions']==0 and receipt['coverage_verified'] is False
    with pytest.raises(DirectSourceError,match='future'):
        sec_current_form4.parse_current_filings(raw,NOW)
    with pytest.raises(DirectSourceError,match='URL'):
        sec_current_form4.parse_current_filings(raw.replace(b'https://www.sec.gov/Archives/',b'https://example.test/Archives/'),CAPTURED)


def test_same_day_navan_original_publishes_only_on_qualified_route(monkeypatch):
    monkeypatch.setattr(worker,'datetime',Clock)
    monkeypatch.setattr(collect,'datetime',Clock)
    monkeypatch.delenv('DIRECT_SEC_FORM4_INTRADAY_ENABLED',raising=False)
    engine=create_engine('sqlite:///:memory:')
    Base.metadata.create_all(engine)
    # Preserve the original fixture independently. Narrow and re-time only the
    # Atom wrapper for a retrospective same-day queue replay of the real original.
    element=ElementTree.fromstring((FIXTURES/'current-form4.atom').read_bytes())
    ns=sec_current_form4.NS
    element.find(ns+'updated').text=NOW.isoformat()
    for entry in element.findall(ns+'entry'):
        if ACCESSION not in entry.findtext(ns+'id','') or not entry.findtext(ns+'title','').endswith('(Issuer)'):
            element.remove(entry)
    atom=ElementTree.tostring(element)
    original=(FIXTURES/'navan-077798.txt').read_bytes()
    assert sha256(original).hexdigest()=='dba1f278c9117e55ee9c1b5ee8b96e5c49b29417e2b50199baf3c90a71d0d900'

    class Client:
        def get(self,url):
            if url==sec_current_form4.URL:
                return atom
            assert url.endswith(ACCESSION+'.txt'),url
            return original

    with Session(engine,autoflush=False) as db:
        select_feed_source(db,feed='sec_form4',provider='sec_edgar',publish_since=date(2026,12,1),
                           expected_generation=0,reason='isolated current filings replay')
        db.commit()
        older=discover(db,'sec_form4',dict(key='old-pending',url='https://www.sec.gov/old.txt',
                            cik='10',name='Older fixture',form='4',filing_date='2026-12-06'))
        db.commit()
        # The prior calendar-day range is valid; this Sunday has no nightly index.
        kwargs=dict(sources=('sec_form4',),start=date(2026,12,6),end=date(2026,12,6),sec_intraday=True,limit=1)
        first=collect.collect_direct_feeds(db,Client(),**kwargs)
        assert first['discovered']['sec_form4']==1 and first['processed']==1 and not first['errors']
        assert first['sec_current_discovery']['current_day_accessions']==1
        doc=db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.source_key==ACCESSION))
        assert doc.status=='parsed' and older.status=='pending'
        metadata=next(row for row in sec_current_form4.parse_current_filings(atom,NOW) if row['key']==ACCESSION)
        _,parsed,reasons=collect.parse_document('sec_form4',original,metadata)
        assert not reasons
        assert worker.publish_batch(db)['processed']==0
        older.status='parsed'
        db.commit()
        original_metadata=doc.metadata_json
        nightly={key:value for key,value in metadata.items() if key not in
                 ('discovery_route','discovered_feed_sha256','disseminated_at')}
        assert collect._store_form4_discovery(db,nightly) is False
        assert doc.metadata_json==original_metadata
        monkeypatch.setenv('DIRECT_SEC_FORM4_INTRADAY_ENABLED','true')
        result=worker.publish_batch(db,limit=1)
        assert result['status']=='ok' and result['processed']==1
        assert result['inserted_events']==len(parsed['transactions'])>0
        assert db.scalar(select(func.count()).select_from(InsiderTransactionNormalized))==len(parsed['transactions'])
        events=list(db.scalars(select(Event).order_by(Event.id)))
        assert any(row.trade_type=='sale' for row in events)
        assert worker.publish_document(db,doc.id)['status']=='existing'
        assert len(list(db.scalars(select(Event))))==len(events)
        assert db.scalar(select(func.count()).select_from(EmailDelivery))==0


def test_terminal_sec_retry_after_stops_same_host_requests(monkeypatch):
    class Response:
        status_code=429
        headers={'Retry-After':'7200'}

        def close(self):
            pass

    class Transport:
        headers={}
        calls=0

        def get(self,*args,**kwargs):
            self.calls+=1
            return Response()

    transport=Transport()
    client=DirectSourceClient(session=transport)
    monkeypatch.setattr('app.clients.direct_sources.time.sleep',lambda _:None)
    with pytest.raises(DirectSourceError,match='cooldown'):
        client.get(sec_current_form4.URL)
    assert client.sec_retry_after_until is not None
    with pytest.raises(DirectSourceError,match='cooldown'):
        client.get('https://data.sec.gov/submissions/CIK0000000001.json')
    assert transport.calls==1
