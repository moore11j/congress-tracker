from contextlib import nullcontext
from datetime import datetime, timedelta, timezone, date
import json
from types import SimpleNamespace
import pytest
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import sessionmaker
from app.db import Base
from app.models import InsightsSnapshot, InstitutionalPosition, InstitutionalFiling, Event, EmailDelivery
from app.clients.massive_stocks import MassiveStocksError
from app.services.direct_feed_store import DirectFeedDocument, DirectFeedRevision
from app.services.institutional_reference import capture_reference, FEED
from app.jobs import warm_institutional_reference as job
from test_institutional_reference import payload


@pytest.fixture
def setup(monkeypatch):
    engine=create_engine('sqlite:///:memory:');Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine);clock=[datetime(2026,10,10,6,tzinfo=timezone.utc)];calls=[]
    monkeypatch.setattr(job,'SessionLocal',factory)
    monkeypatch.setattr(job,'_now',lambda:clock[0])
    monkeypatch.setattr(job,'collector_lock',lambda:nullcontext(True))
    monkeypatch.setattr(job,'check_background_job_guard',lambda *a:SimpleNamespace(proceed=True))
    monkeypatch.setenv('INSTITUTIONAL_REFERENCE_WARMING_ENABLED','1')
    monkeypatch.setenv('DIRECT_FEEDS_MODE','shadow')
    monkeypatch.setenv('DIRECT_13F_PUBLICATION_ENABLED','false')
    monkeypatch.setattr('requests.sessions.Session.request',lambda *a,**k:pytest.fail('Unexpected network'))
    class Client:
        def get(self,path,params):
            calls.append(params.copy());return payload()
    monkeypatch.setattr(job,'MassiveStocksClient',Client)
    monkeypatch.setattr(job,'capture_reference',lambda client,**kw:capture_reference(client,**kw,observed_at=clock[0].isoformat()))
    yield factory,clock,calls
    engine.dispose()


def seed(factory,*,key='current',period='2026-09-30',filed='2026-10-08',cusips=('000361105','000361106','000361107'),status='parsed'):
    with factory() as db:
        db.add(DirectFeedDocument(feed='sec_13f',source_key=key,source_url='https://www.sec.gov/fixture',status=status,
            metadata_json='{}',parsed_json=json.dumps({'metadata':{'report_period':period,'filing_date':filed},
            'positions':[{'cusip':c,'shareType':'SH','putCall':''} for c in cusips]})))
        db.commit()


def test_bounded_real_staging_repeats_without_public_records_or_duplicate_requests(setup):
    factory,clock,calls=setup;seed(factory)
    first=job.run()
    assert first['status']=='ok' and first['completed_scopes']==2 and len(calls)==2
    assert first['public_writes']==first['price_requests']==first['emails']==0
    assert job.run()['status']=='cooldown' and len(calls)==2
    clock[0]+=timedelta(minutes=1)
    second=job.run();assert second['completed_scopes']==1 and len(calls)==3
    clock[0]+=timedelta(minutes=1)
    assert job.run()['completed_scopes']==0 and len(calls)==3
    with factory() as db:
        assert db.scalar(select(func.count()).select_from(DirectFeedDocument).where(DirectFeedDocument.feed==FEED))==3
        assert db.scalar(select(func.count()).select_from(DirectFeedRevision))==3
        assert db.scalar(select(func.count()).select_from(Event))==0
        assert db.scalar(select(func.count()).select_from(EmailDelivery))==0
        state=json.loads(db.get(InsightsSnapshot,job.KEY).payload_json)
        assert state['universe_prepared_at']=='2026-10-10T06:00:00+00:00'


def test_scope_respects_historical_identifier_availability_and_source_status(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000361105','000361106'))
    seed(factory,key='old',period='2025-12-31',filed='2026-02-08',cusips=('000361108',))
    seed(factory,key='held',cusips=('000361109',),status='quarantined')
    with factory() as db:
        for cusip,filed in [('000361105',date(2026,9,1)),('000361106',date(2026,10,9))]:
            filing=InstitutionalFiling(cik='0000000001',accession_number='mapping-'+cusip,report_year=2026,report_quarter=2,filing_date=filed)
            db.add(filing);db.flush()
            db.add(InstitutionalPosition(filing_id=filing.id,cik='0000000001',cusip=cusip,normalized_symbol='AAA',symbol='AAA',
                report_year=2026,report_quarter=2,filing_date=filed,shares=1,value_usd=1))
        db.commit()
    result=job.run()
    assert [r['cusip'] for r in result['results']]==['000361106']
    assert len(calls)==1


def test_foreign_singleton_is_not_a_completed_us_reference_scope(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('F92124100',))
    seed(factory,key='prior',period='2026-06-30',filed='2026-08-08',cusips=('F92124100',))
    with factory() as db:
        db.add(InstitutionalPosition(filing_id=999,cik='0000000999',cusip='F92124100',
            normalized_symbol='TOTB.DE',symbol='TOTB.DE',shares=1,value_usd=1,
            report_year=2025,report_quarter=4,filing_date=date(2026,2,1)))
        db.commit()
        plan=job.plan_scopes(db,clock[0],{})
    assert {(r['cusip'],r['report_period']) for r in plan['scopes']}=={
        ('F92124100','2026-06-30'),('F92124100','2026-09-30')}
    assert calls==[]


def test_quota_refusal_stops_batch_and_has_persistent_recovery_cooldown(setup,monkeypatch):
    factory,clock,calls=setup;seed(factory)
    client=job.MassiveStocksClient()
    def denied(path,params):calls.append(params);raise MassiveStocksError('provider_429')
    monkeypatch.setattr(client,'get',denied)
    original=job.MassiveStocksClient;monkeypatch.setattr(job,'MassiveStocksClient',lambda:client)
    result=job.run();assert result['status']=='partial' and len(calls)==1
    assert job.exit_code(result) == 1
    clock[0]+=timedelta(minutes=1)
    assert job.run()['status']=='cooldown' and len(calls)==1
    clock[0]+=timedelta(minutes=5)
    monkeypatch.setattr(job,'MassiveStocksClient',original)
    assert job.run()['completed_scopes']==2 and len(calls)==3


def test_disabled_pressure_or_busy_job_does_not_plan_or_fetch(setup,monkeypatch):
    factory,clock,calls=setup
    monkeypatch.setattr(job,'SessionLocal',lambda:pytest.fail('Database should not open'))
    monkeypatch.setenv('INSTITUTIONAL_REFERENCE_WARMING_ENABLED','0')
    assert job.run()['status']=='disabled'
    monkeypatch.setenv('INSTITUTIONAL_REFERENCE_WARMING_ENABLED','1')
    monkeypatch.setattr(job,'collector_lock',lambda:nullcontext(False))
    assert job.run()['status']=='busy'
    monkeypatch.setattr(job,'check_background_job_guard',lambda *a:SimpleNamespace(proceed=False,to_dict=lambda:{'reason':'pressure'}))
    assert job.run()=={'status':'held','reason':'pressure'}
    assert calls==[]


def test_new_sources_wait_for_bounded_plan_refresh_and_truncation_is_explicit(setup,monkeypatch):
    factory,clock,calls=setup;seed(factory,cusips=('000361105',))
    assert job.run()['completed_scopes']==1
    seed(factory,key='new',cusips=('000361106',))
    clock[0]+=timedelta(minutes=1)
    assert job.run()['completed_scopes']==0
    clock[0]+=timedelta(minutes=15)
    assert job.run()['completed_scopes']==1
    monkeypatch.setattr(job,'MAX_DOCUMENTS',1)
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],{})
        assert plan['universe_truncated'] is True


def test_verified_identities_leave_queue_on_refresh_so_bounded_scope_can_advance(setup,monkeypatch):
    factory,clock,calls=setup
    seed(factory,cusips=('000361105','000361106','000361107'))
    monkeypatch.setattr(job,'MAX_SCOPES',1)
    assert job.run()['completed_scopes']==1
    clock[0]+=timedelta(minutes=16)
    assert job.run()['completed_scopes']==1
    clock[0]+=timedelta(minutes=16)
    assert job.run()['completed_scopes']==1
    assert {r['cusip'] for r in calls}=={'000361105','000361106','000361107'}
    clock[0]+=timedelta(minutes=16)
    result=job.run()
    assert result['pending_scopes']==0 and result['completed_scopes']==0
    assert result['universe_truncated'] is False


def test_large_current_backlog_cannot_starve_prior_quarter_and_repeat_advances(setup):
    factory,clock,calls=setup
    seed(factory,cusips=tuple(f'{n:09d}' for n in range(1,101)))
    seed(factory,key='prior',period='2026-06-30',filed='2026-08-08',cusips=('000000201','000000202'))
    # Repeated holdings prioritize the widely held identity within its quarter.
    seed(factory,key='current-peer',cusips=('000000001',))
    first=job.run()
    assert [(r['cusip'],r['report_period']) for r in first['results']]==[
        ('000000001','2026-09-30'),('000000202','2026-06-30')]
    assert first['completed_scopes']==2 and first['pending_scopes']==102
    clock[0]+=timedelta(minutes=1)
    second=job.run()
    assert [(r['cusip'],r['report_period']) for r in second['results']]==[
        ('000000100','2026-09-30'),('000000201','2026-06-30')]
    assert len(calls)==4 and len({(r['cusip'],r['date']) for r in calls})==4
    clock[0]+=timedelta(minutes=1)
    third=job.run()
    assert third['completed_scopes']==2
    assert {r['report_period'] for r in third['results']}=={'2026-09-30'}
    assert all(r['public_writes']==r['price_requests']==r['emails']==0 for r in [first,second,third])


def test_daily_deferred_prior_does_not_waste_current_quarter_capacity(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000000101','000000102','000000103'))
    seed(factory,key='prior',period='2026-06-30',filed='2026-08-08',cusips=('000000201',))
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],{'000000201:2026-06-30':clock[0].isoformat()})
    assert len(plan['scopes'])==2 and plan['deferred_scopes']==1
    assert {r['report_period'] for r in plan['scopes']}=={'2026-09-30'}
    assert calls==[]


@pytest.mark.parametrize('first_period',['2026-06-30','2026-09-30'])
def test_scope_cap_cannot_exclude_the_other_quarter(setup,monkeypatch,first_period):
    factory,clock,calls=setup
    other='2026-09-30' if first_period=='2026-06-30' else '2026-06-30'
    # The newest source is visited first and alone exceeds the whole scope cap.
    seed(factory,key='older',period=other,cusips=('000000901','000000902'))
    seed(factory,key='newest',period=first_period,cusips=tuple(f'{n:09d}' for n in range(1,9)))
    monkeypatch.setattr(job,'MAX_SCOPES',4)
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],{})
    assert plan['universe_size']==4 and plan['universe_truncated']
    assert {r['report_period'] for r in plan['scopes']}=={first_period,other}
    assert sum(k.endswith(first_period) for k in plan['universe']['weights'])==2
    assert sum(k.endswith(other) for k in plan['universe']['weights'])==2
    assert calls==[]


def test_changed_bounded_plan_preserves_daily_attempts_outside_its_window(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000000101',))
    stamp=clock[0].isoformat()
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],{'000000999:2026-06-30':stamp})
    assert plan['attempted_at']=={'000000999:2026-06-30':stamp}
    seed(factory,key='new',period='2026-06-30',cusips=('000000999',))
    with factory() as db:
        later=job.plan_scopes(db,clock[0]+timedelta(minutes=16),plan['attempted_at'])
        expired=job.plan_scopes(db,clock[0]+timedelta(days=1),plan['attempted_at'])
    assert all(r['cusip']!='000000999' for r in later['scopes'])
    assert any(r['cusip']=='000000999' for r in expired['scopes'])
    assert expired['attempted_at']=={'000000999:2026-06-30':stamp} and calls==[]


def test_legacy_cached_plan_refreshes_without_changing_retry_budget(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000000101',))
    seed(factory,key='prior',period='2026-06-30',cusips=('000000201',))
    with factory() as db:
        db.add(InsightsSnapshot(kind=job.KEY,source=FEED,fetched_at=clock[0],payload_json=json.dumps({
            'universe_prepared_at':clock[0].isoformat(),
            'attempted_at':{'000000101:2026-09-30':clock[0].isoformat()},
            'universe':{'weights':{'000000999:2026-06-30':20},'periods':['2026-06-30','2026-09-30'],
                        'universe_truncated':True,'held_documents':0}})))
        db.commit()
    receipt=job.run()
    assert receipt['completed_scopes']==1 and receipt['deferred_scopes']==1
    assert [r['cusip'] for r in calls]==['000000201']
    with factory() as db:
        state=json.loads(db.get(InsightsSnapshot,job.KEY).payload_json)
    assert state['universe']['version']==job.PLAN_VERSION
    assert '000000101:2026-09-30' in state['attempted_at']


def test_small_quarter_does_not_waste_the_shared_scope_budget(setup,monkeypatch):
    factory,clock,calls=setup
    seed(factory,cusips=tuple(f'{n:09d}' for n in range(1,9)))
    seed(factory,key='prior',period='2026-06-30',cusips=('000000901',))
    monkeypatch.setattr(job,'MAX_SCOPES',4)
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],{})
    assert plan['universe_size']==4
    assert sum(k.endswith('2026-09-30') for k in plan['universe']['weights'])==3
    assert sum(k.endswith('2026-06-30') for k in plan['universe']['weights'])==1
    assert calls==[]


def test_bounded_source_scan_rotates_to_older_filings_then_new_arrivals(setup, monkeypatch):
    factory, clock, calls = setup
    monkeypatch.setattr(job, 'MAX_DOCUMENTS', 2)
    seed(factory, key='old-only', cusips=('000361101',))
    seed(factory, key='newer-a', cusips=('000361102',))
    seed(factory, key='newer-b', cusips=('000361102',))
    first = job.run()
    assert first['completed_scopes'] == 1
    assert [r['cusip'] for r in calls] == ['000361102']
    clock[0] += timedelta(minutes=16)
    second = job.run()
    assert second['completed_scopes'] == 1
    assert [r['cusip'] for r in calls] == ['000361102', '000361101']
    seed(factory, key='arrived-during-scan', cusips=('000361103',))
    clock[0] += timedelta(minutes=16)
    third = job.run()
    assert third['completed_scopes'] == 1
    assert [r['cusip'] for r in calls] == ['000361102', '000361101', '000361103']
    assert all(r['public_writes'] == r['price_requests'] == r['emails'] == 0
               for r in (first, second, third))


def test_source_rotation_keeps_cached_window_then_wraps_a_deleted_tail(setup, monkeypatch):
    factory, clock, calls = setup
    monkeypatch.setattr(job, 'MAX_DOCUMENTS', 1)
    seed(factory, key='old', cusips=('000361101',))
    seed(factory, key='new', cusips=('000361102',))
    job.run()
    with factory() as db:
        state = json.loads(db.get(InsightsSnapshot, job.KEY).payload_json)
        cursor = state['universe']['source_scan_next_before_id']
        assert cursor is not None and state['universe']['source_scan_documents'] == 1
        old = db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.source_key == 'old'))
        db.delete(old); db.commit()
    clock[0] += timedelta(minutes=1)
    assert job.run()['completed_scopes'] == 0
    with factory() as db:
        assert json.loads(db.get(InsightsSnapshot, job.KEY).payload_json)['universe']['source_scan_next_before_id'] == cursor
    clock[0] += timedelta(minutes=16)
    assert job.run()['completed_scopes'] == 0
    with factory() as db:
        assert json.loads(db.get(InsightsSnapshot, job.KEY).payload_json)['universe']['source_scan_next_before_id'] is None
    seed(factory, key='later', cusips=('000361103',))
    clock[0] += timedelta(minutes=16)
    assert job.run()['completed_scopes'] == 1
    assert [r['cusip'] for r in calls] == ['000361102', '000361103']


@pytest.mark.parametrize('cursor', [True, -1, 0, '100'])
def test_invalid_source_cursor_restarts_bounded_scan(setup, cursor):
    factory, clock, calls = setup
    seed(factory, cusips=('000361101',))
    with factory() as db:
        plan = job.plan_scopes(db, clock[0], {}, source_scan_before_id=cursor)
    assert plan['scopes'][0]['cusip'] == '000361101' and calls == []

def test_older_symbol_conflict_still_requests_dated_reference(setup):
    factory, clock, calls = setup
    seed(factory, cusips=('55826T102',))
    with factory() as db:
        for year, quarter, symbol, filed in [
            (2022, 2, 'MSGE', date(2026, 6, 12)),
            (2026, 2, 'SPHR', date(2026, 8, 14)),
        ]:
            filing = InstitutionalFiling(cik='0000000999', accession_number='history-'+symbol,
                report_year=year, report_quarter=quarter, filing_date=filed)
            db.add(filing); db.flush()
            db.add(InstitutionalPosition(filing_id=filing.id, cik=filing.cik, cusip='55826T102',
                normalized_symbol=symbol, symbol=symbol, shares=1, value_usd=1,
                report_year=year, report_quarter=quarter, filing_date=filed))
        db.commit()
        plan = job.plan_scopes(db, clock[0], {})
    assert [row['cusip'] for row in plan['scopes']] == ['55826T102']
    assert calls == []


def test_reference_backed_positions_do_not_suppress_another_period_reference(setup):
    factory, clock, calls = setup
    seed(factory, cusips=('000361105',))
    with factory() as db:
        filing = InstitutionalFiling(cik='0000000999', accession_number='reference-derived',
            report_year=2026, report_quarter=2, filing_date=date(2026, 8, 14),
            raw_metadata_json=json.dumps({'_walnut_direct_13f': {'reference_evidence': [{'cusip':'000361105'}]}}))
        db.add(filing); db.flush()
        db.add(InstitutionalPosition(filing_id=filing.id, cik=filing.cik, cusip='000361105',
            normalized_symbol='AAA', symbol='AAA', shares=1, value_usd=1,
            report_year=2026, report_quarter=2, filing_date=filing.filing_date))
        db.commit()
        plan = job.plan_scopes(db, clock[0], {})
    assert [row['cusip'] for row in plan['scopes']] == ['000361105']
    assert calls == []


def test_independent_older_mapping_can_avoid_redundant_reference(setup):
    factory, clock, calls = setup
    seed(factory, cusips=('000361105',))
    with factory() as db:
        filing = InstitutionalFiling(cik='0000000999', accession_number='independent-old',
            report_year=2025, report_quarter=4, filing_date=date(2026, 2, 14))
        db.add(filing); db.flush()
        db.add(InstitutionalPosition(filing_id=filing.id, cik=filing.cik, cusip='000361105',
            normalized_symbol='AAA', symbol='AAA', shares=1, value_usd=1,
            report_year=2025, report_quarter=4, filing_date=filing.filing_date))
        db.commit()
        plan = job.plan_scopes(db, clock[0], {})
    assert plan['scopes'] == [] and calls == []


def test_expired_failed_scopes_do_not_precede_unattempted_scopes(setup):
    factory, clock, calls = setup
    for period in ('2026-06-30', '2026-09-30'):
        seed(factory, key=period, period=period, cusips=('000000101','000000102','000000103'))
        seed(factory, key=period+'-popular', period=period, cusips=('000000103',))
    stamp=(clock[0]-timedelta(days=2)).isoformat()
    attempts={f'000000103:{period}':stamp for period in ('2026-06-30','2026-09-30')}
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],attempts)
        cached=job.plan_scopes(db,clock[0],attempts,plan['universe'])
    assert [r['cusip'] for r in plan['scopes']]==['000000102','000000102']
    assert cached['scopes']==plan['scopes'] and plan['attempted_at']==attempts
    assert calls==[]


def test_unavailable_backlog_advances_across_daily_retry_boundaries(setup, monkeypatch):
    factory,clock,calls=setup
    for period in ('2026-06-30','2026-09-30'):
        seed(factory,key=period,period=period,cusips=tuple(f'{i:09d}' for i in range(1,5)))
    class UnavailableClient:
        def get(self,path,params):
            calls.append(params.copy())
            return {'status':'OK','results':[]}
    monkeypatch.setattr(job,'MassiveStocksClient',UnavailableClient)
    receipts=[]
    for _ in range(4):
        receipts.append(job.run())
        clock[0]+=timedelta(days=1)
    assert len(calls)==8 and len({(r['cusip'],r['date']) for r in calls})==8
    assert all(r['completed_scopes']==2 for r in receipts)
    job.run()
    assert calls[8:]==[{**q, 'market':'otc'} for q in calls[:2]]
    with factory() as db:
        state=json.loads(db.get(InsightsSnapshot,job.KEY).payload_json)
        assert len(state['attempted_at'])==8
        assert db.scalar(select(func.count()).select_from(Event))==0
        assert db.scalar(select(func.count()).select_from(EmailDelivery))==0


def test_expired_retry_history_survives_window_rotation_but_not_quarter_rollover(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000000101',))
    old=(clock[0]-timedelta(days=3)).isoformat()
    attempts={'000000999:2026-06-30':old,'000000777:2026-03-31':old,'bad:2026-09-30':old}
    with factory() as db:
        plan=job.plan_scopes(db,clock[0],attempts)
    assert plan['attempted_at']=={'000000999:2026-06-30':old}
    assert calls==[]



def test_verified_scope_retry_history_is_removed_after_plan_refresh(setup):
    factory,clock,calls=setup
    seed(factory,cusips=('000361105',))
    assert job.run()['completed_scopes']==1
    clock[0]+=timedelta(days=1)
    assert job.run()['completed_scopes']==0
    with factory() as db:
        state=json.loads(db.get(InsightsSnapshot,job.KEY).payload_json)
        assert state['attempted_at']=={}
    assert len(calls)==1


def test_mapping_dates_keeps_orphans_null_metadata_aliases_and_earliest_dates():
    from sqlalchemy.dialects import postgresql
    sql = str(job._mapping_dates().compile(dialect=postgresql.dialect()))
    assert 'AS MATERIALIZED' in sql and 'NOT (EXISTS' in sql
    engine = create_engine('sqlite://')
    with engine.begin() as db:
        db.exec_driver_sql('CREATE TABLE institutional_filings (id INTEGER PRIMARY KEY, raw_metadata_json TEXT)')
        db.exec_driver_sql('CREATE TABLE institutional_positions (filing_id INTEGER, cusip TEXT, normalized_symbol TEXT, filing_date DATE)')
        db.exec_driver_sql('INSERT INTO institutional_filings VALUES (?, ?)',
                           [(1, None), (2, '{"reference_evidence":[]}'), (3, '{}'), (4, '{"reference_evidence_extra":1}')])
        db.exec_driver_sql('INSERT INTO institutional_positions VALUES (?, ?, ?, ?)', [
            (1, 'a', 'AA', '2026-02-04'), (2, 'a', 'AA', '2025-01-01'),
            (3, 'a', 'AA', '2026-03-01'), (4, 'a', 'BB', '2026-04-01'),
            (99, 'b', 'CC', '2026-05-01'), (None, 'c', 'DD', '2026-06-01'),
            (3, None, 'EE', '2026-05-01'), (1, 'd', None, '2026-05-01'),
            (2, 'x', 'XX', '2026-01-01'), (1, 'z', 'ZZ', None)])
        assert sorted(db.execute(job._mapping_dates()).all()) == [
            ('a', 'AA', date(2026, 2, 4)), ('a', 'BB', date(2026, 4, 1)),
            ('b', 'CC', date(2026, 5, 1)), ('c', 'DD', date(2026, 6, 1)), ('z', 'ZZ', None)]


def test_double_market_miss_preserves_evidence_and_delays_next_retry(setup, monkeypatch):
    factory, clock, calls = setup
    seed(factory, cusips=('000361105',))
    def no_match(self, path, params):
        calls.append(params['market'])
        return {'status':'OK','results':[]}
    monkeypatch.setattr(job.MassiveStocksClient, 'get', no_match)
    assert job.run()['source_holds'] == 0
    clock[0] += timedelta(days=1, minutes=1)
    assert job.run()['source_holds'] == 1
    assert calls == ['stocks', 'otc']
    clock[0] += timedelta(days=2)
    receipt = job.run()
    assert receipt['status'] == 'partial' and receipt['completed_scopes'] == 0
    assert receipt['source_holds'] == 1 and len(calls) == 2
    assert job.exit_code(receipt) == 0
    clock[0] += timedelta(days=6)
    assert job.run()['completed_scopes'] == 1 and len(calls) == 3
    with factory() as db:
        assert db.scalar(select(func.count()).select_from(Event)) == 0
        assert db.scalar(select(func.count()).select_from(DirectFeedRevision)) == 2


def test_staging_failure_stays_nonzero(setup, monkeypatch):
    factory, clock, calls = setup
    seed(factory)
    def fail(*args, **kwargs):
        raise ValueError('staging failed')
    monkeypatch.setattr(job, 'stage_reference', fail)
    result = job.run()
    assert result['execution_errors'] == 2 and job.exit_code(result) == 1
