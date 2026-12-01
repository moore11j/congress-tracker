from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import pytest
from app.services import prepared_free_fundamentals as reader
from app.services import free_fundamentals, finnhub_metrics
from app.clients.massive_stocks import MassiveStocksClient

NOW = datetime(2026, 11, 30, 20, tzinfo=timezone.utc)
IDENTITY = dict(symbol='ABC', name='Example', exchange='NYSE', cik='0000000001')


def independent_inputs():
    prepared = dict(symbol='ABC', source='sec_edgar', observed_at=(NOW-timedelta(hours=2)).isoformat(),
        status='unavailable', reason='unsupported_current_financial_coverage',
        values={'roe': 999, 'net_debt_to_ebitda': 999}, period_date='2026-09-30',
        source_evidence=dict(cik=IDENTITY['cik'],
            company_url='https://data.sec.gov/submissions/CIK0000000001.json', company_sha256='a'*64))
    metrics=dict(symbol='ABC', source='finnhub', version=finnhub_metrics.VERSION, status='partial',
        observed_at=(NOW-timedelta(hours=3)).isoformat(),
        values={'revenue_growth': 12, 'roe': 15, 'ev_to_ebitda': 4},
        fields={field: {'period_date': '2026-09-30'} for field in ('revenue_growth','roe','ev_to_ebitda')})
    return prepared, metrics


def test_independent_metrics_restore_assessment_without_rejected_sec_values():
    from app.models import FundamentalsCache
    from app.services.fundamentals_cache import fundamentals_summary_from_cache_row
    prepared, metrics=independent_inputs()
    before=deepcopy(prepared)
    result=reader.project('ABC',prepared,IDENTITY,metrics,now=NOW)
    assert result['roe']==15 and result['ev_to_ebitda']==4
    assert 'net_debt_to_ebitda' not in result and result['period_date'] is None
    assert result['fetched_at']==NOW-timedelta(hours=3)
    proof=json.loads(result['source_evidence_json'])
    assert proof['independent_metrics']=='independent_fundamental_metrics_v1'
    assert proof['financial_status']=='unavailable'
    assert prepared==before
    summary=fundamentals_summary_from_cache_row(FundamentalsCache(**result),now=NOW)
    assert summary['data_quality']['available']
    assert 'SEC financial values are unavailable' in summary['context']['source_note']


@pytest.mark.parametrize('field,value', [('cik','0000000002'),('company_url','https://example.com/company'),('company_sha256','bad')])
def test_independent_metrics_reject_changed_company_proof(field,value):
    prepared,metrics=independent_inputs();prepared['source_evidence'][field]=value
    with pytest.raises(ValueError,match='independent issuer identity'):
        reader.project('ABC',prepared,IDENTITY,metrics,now=NOW)


def test_independent_metrics_require_company_proof_and_current_vendor_observation():
    prepared,metrics=independent_inputs()
    missing=deepcopy(prepared);missing.pop('source_evidence')
    assert 'roe' not in reader.project('ABC',missing,IDENTITY,metrics,now=NOW)
    metrics['observed_at']=(NOW-timedelta(days=2)).isoformat()
    with pytest.raises(ValueError,match='Stale supplemental'):
        reader.project('ABC',prepared,IDENTITY,metrics,now=NOW)


@pytest.mark.parametrize('requested', ['BRK.B', 'BRK/B', 'BRK-B'])
def test_source_alias_keeps_requested_cache_identity(monkeypatch, requested):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from app.models import FundamentalsCache
    from app.services.fundamentals_cache import upsert_fundamentals_cache, cached_fundamentals_by_symbol
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):return NOW
    monkeypatch.setattr(reader, 'datetime', Clock)
    prepared = {**preparation(), 'symbol': 'BRK-B'}
    def cached(symbol, now):
        assert symbol == 'BRK-B'
        return prepared
    def identity(symbol, now):
        assert symbol == 'BRK-B'
        return {**IDENTITY, 'symbol': 'BRK-B'}
    def market(values, *, now):
        assert values['symbol'] == requested
        return values
    monkeypatch.setattr(reader.preparation, '_cached', cached)
    monkeypatch.setattr(reader, '_identity', identity)
    monkeypatch.setattr(reader.finnhub_metrics, 'cached', lambda *a: None)
    monkeypatch.setattr(reader, 'add_market', market)
    values = reader.fetch_fundamentals(requested)
    engine = create_engine('sqlite:///:memory:')
    FundamentalsCache.__table__.create(engine)
    with Session(engine) as db:
        assert upsert_fundamentals_cache(db, values)
        db.commit()
        row = cached_fundamentals_by_symbol(db, [requested], provider='free_direct')[requested]
        assert row.symbol == requested and row.roe == prepared['values']['roe']
        assert json.loads(row.source_evidence_json)['cik'] == IDENTITY['cik']
    engine.dispose()


def preparation():
    return dict(symbol='ABC', source='sec_edgar', observed_at=(NOW-timedelta(hours=2)).isoformat(),
                status='partial', period_date='2026-09-30',
                values=dict(revenue_growth=12, roe=15, operating_margin_expansion=2, free_cash_flow=10),
                calculation_evidence=dict(cik='0000000001', methodology='sec_fundamentals_v1',
                    current={'revenue': {'value': 200}}, prior={}, instant={}, calculations={}, limitations=[]))


def test_retained_metrics_and_source_time_are_preserved():
    prepared = preparation();before = deepcopy(prepared)
    result = reader.project('ABC', prepared, IDENTITY, None, now=NOW)
    assert all(result[k] == v for k,v in prepared['values'].items())
    assert result['fetched_at'].isoformat() == prepared['observed_at']
    assert result['provider'] == 'free_direct' and prepared == before
    from app.services.fundamentals_cache import fundamentals_summary_from_cache_row
    summary = fundamentals_summary_from_cache_row(SimpleNamespace(**result), now=NOW)
    assert summary['data_quality']['available']
    assert 'net_debt_to_ebitda' in summary['data_quality']['missing_fields']


@pytest.mark.parametrize('prepared,identity', [(None, IDENTITY), (None, None),
    ({**preparation(), 'status':'unavailable','reason':'financial_discovery_held'}, IDENTITY),
    (preparation(), None)])
def test_unavailable_fields_never_inherit_legacy_or_partial_values(prepared, identity):
    result = reader.project('ABC', prepared, identity, None, now=NOW)
    assert not set(reader.preparation.METRICS) & result.keys()
    assert result['period_date'] is None
    assert json.loads(result['source_evidence_json'])['financial_status'] == 'unavailable'


@pytest.mark.parametrize('mutation', ['cik','future','nan','extra','old'])
def test_unqualified_source_inputs_fail_closed(mutation):
    prepared = preparation()
    if mutation == 'cik':prepared['calculation_evidence']['cik']='0000000002'
    if mutation == 'future':prepared['period_date']='2027-12-31'
    if mutation == 'nan':prepared['values']['roe']=float('nan')
    if mutation == 'extra':prepared['values']['market_cap']=100
    if mutation == 'old':prepared['observed_at']=(NOW-timedelta(days=2)).isoformat()
    with pytest.raises((AssertionError,ValueError)):
        reader.project('ABC', prepared, IDENTITY, None, now=NOW)


def test_existing_combiner_and_oldest_used_observation(monkeypatch):
    prepared=preparation()
    metrics=dict(symbol='ABC',source='finnhub',version=finnhub_metrics.VERSION,status='partial',
        observed_at=(NOW-timedelta(hours=3)).isoformat(), values={'ev_to_ebitda':4},
        fields={'ev_to_ebitda':{'period_date':'2026-09-30'}})
    monkeypatch.setattr('app.services.finnhub_metric_identity.verify_combination',lambda *a:None)
    result=reader.project('ABC',prepared,IDENTITY,metrics,now=NOW)
    assert result['ev_to_ebitda']==4
    assert result['fetched_at']==NOW-timedelta(hours=3)
    assert result['roe']==prepared['values']['roe']


@pytest.mark.parametrize('currency', ['USD','EUR'])
def test_market_provenance_and_currency_separation(monkeypatch,currency):
    monkeypatch.setenv('STOCK_PRICE_PROVIDER','massive')
    monkeypatch.setattr(reader,'_cached_market',lambda *a:None)
    calls=[]
    def details(self,symbol):
        calls.append('reference');return dict(ticker=symbol,cik='1',market_cap=1000)
    def bars(self,*args):
        calls.append('bars')
        return [dict(t=(NOW-timedelta(days=i)).replace(hour=14).timestamp()*1000,c=10,v=100+i) for i in range(1,21)]
    monkeypatch.setattr(MassiveStocksClient,'details',details)
    monkeypatch.setattr(MassiveStocksClient,'bars',bars)
    p=preparation();p['calculation_evidence']['reporting_currency']=currency
    values=reader.project('ABC',p,IDENTITY,None,now=NOW)
    result=reader.add_market(values,now=NOW)
    assert calls==['reference','bars']
    assert result['market_cap']==1000 and result['avg_volume']==110.5
    assert result['price']==10
    assert result.get('price_to_sales')==(5 if currency=='USD' else None)
    assert result.get('fcf_yield')==(1 if currency=='USD' else None)
    evidence=json.loads(result['source_evidence_json'])
    assert evidence['market']['provider']=='massive' and evidence['daily_market']['adjusted']


def test_market_issuer_mismatch_preserves_financials_without_market_values(monkeypatch):
    monkeypatch.setenv('STOCK_PRICE_PROVIDER','massive')
    monkeypatch.setattr(reader,'_cached_market',lambda *a:None)
    monkeypatch.setattr(MassiveStocksClient,'details',lambda *a:dict(ticker='ABC',cik='2',market_cap=1000))
    monkeypatch.setattr(MassiveStocksClient,'bars',lambda *a:pytest.fail('Mismatch must stop market lookup'))
    values=reader.project('ABC',preparation(),IDENTITY,None,now=NOW)
    result=reader.add_market(values,now=NOW)
    assert result['roe']==15 and 'market_cap' not in result
    assert json.loads(result['source_evidence_json'])['market_error']=='reference_cik_mismatch'


def test_reader_reuses_preparations_and_dispatch_is_opt_in(monkeypatch):
    monkeypatch.setattr(reader.preparation,'_cached',lambda *a:None)
    monkeypatch.setattr(reader,'_identity',lambda *a:None)
    monkeypatch.setattr(finnhub_metrics,'cached',lambda *a:None)
    monkeypatch.setattr(reader,'add_market',lambda values,**kw:values)
    monkeypatch.setattr(free_fundamentals.sec_fundamentals,'fetch_fundamentals',lambda *a:pytest.fail('No SEC recollection'))
    monkeypatch.setenv('FUNDAMENTALS_PREPARED_READER_ENABLED','1')
    result=free_fundamentals.fetch_fundamentals('ABC')
    assert result['provider']=='free_direct'
    assert json.loads(result['source_evidence_json'])['financial_status']=='unavailable'
