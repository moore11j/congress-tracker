"""Read qualified financial preparations; acquire market data independently.

Missing preparations remain explicit gaps. This reader does not fetch SEC
filings, rewrite historical snapshots, or fall back to FMP.
"""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
import json
import re
from math import isfinite
from zoneinfo import ZoneInfo

from sqlalchemy import select
from app.db import SessionLocal
from app.models import FundamentalsCache, InsightsSnapshot
from app.services import sec_directory, sec_fundamentals_preparation as preparation, finnhub_metrics
from app.utils.symbols import normalize_symbol

VERSION = 'prepared_free_fundamentals_v1'


def _independent_identity(prepared, identity):
    """Reuse the preparer's verified company source, never its rejected amounts."""
    if not identity or not prepared or prepared.get('status') != 'unavailable':
        return None
    proof = prepared.get('source_evidence') or {}
    cik = identity['cik']
    expected_url = f'https://data.sec.gov/submissions/CIK{cik}.json'
    if not proof:
        return None
    if (proof.get('cik') != cik or proof.get('company_url') != expected_url
            or not re.fullmatch(r'[a-f0-9]{64}', str(proof.get('company_sha256', '')))):
        raise ValueError('Unverified prepared independent issuer identity')
    return {'url': expected_url, 'sha256': proof['company_sha256']}


def _identity(symbol, now):
    with SessionLocal() as db:
        row = db.get(InsightsSnapshot, 'sec-directory:exchange:v1')
        if row is None or row.source != 'sec_edgar':
            return None
        stamp = row.fetched_at.replace(tzinfo=row.fetched_at.tzinfo or timezone.utc)
        if not timedelta(0) <= now-stamp < sec_directory.TTL:
            return None
        payload = json.loads(row.payload_json)
        if payload.get('source_url') != sec_directory.URL or payload.get('source') != 'sec_edgar':
            return None
        return payload.get('data', {}).get(symbol)


def _number(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if isfinite(number) else None


def project(symbol, prepared, identity, metrics, *, now):
    """Use the existing formula outputs and combination policy unchanged."""
    from app.services.free_fundamentals import combine
    evidence = {'methodology': 'free_fundamentals_v1', 'prepared_reader': VERSION,
                'financial_status': 'unavailable', 'financial_error': 'preparation_missing_or_stale',
                'current': {}, 'prior': {}, 'instant': {}, 'calculations': {},
                'limitations': ['Unsupported financial fields are unavailable.']}
    values = dict(symbol=symbol, provider='sec_edgar', fetched_at=now, period_date=None,
                  status='ok', error=None)
    if identity:
        assert identity['symbol'] == symbol
        values.update(company_name=identity['name'], exchange=identity.get('exchange'))
        evidence['cik'] = identity['cik']
    if prepared:
        assert prepared['symbol'] == symbol and prepared['source'] == 'sec_edgar'
        observed = datetime.fromisoformat(prepared['observed_at'])
        assert observed.tzinfo is not None and timedelta(0) <= now-observed < preparation.TTL
        values['fetched_at'] = observed
        evidence['financial_error'] = prepared.get('reason', 'unqualified_preparation')
        if prepared.get('status') == 'partial' and identity:
            proof = prepared['calculation_evidence']
            if str(proof.get('cik', '')).zfill(10) != identity['cik']:
                raise ValueError('Prepared financial issuer mismatch')
            if set(prepared['values']) - set(preparation.METRICS):
                raise ValueError('Unreviewed prepared financial field')
            if any(value is not None and _number(value) is None for value in prepared['values'].values()):
                raise ValueError('Invalid prepared financial number')
            period = date.fromisoformat(prepared['period_date'])
            if period > now.date():
                raise ValueError('Future financial period')
            evidence = deepcopy(proof)
            evidence.update(prepared_reader=VERSION, preparation_observed_at=prepared['observed_at'])
            values.update(deepcopy(prepared['values']), period_date=period)
    independent_company = _independent_identity(prepared, identity)
    if independent_company:
        from app.services.independent_fundamentals import VERSION as independent_version
        evidence.update(independent_metrics=independent_version, company=independent_company,
                        identity_observed_at=prepared['observed_at'])
        evidence['limitations'] = ['SEC identity verified; no SEC financial amounts or periods admitted.']
    values['source_evidence_json'] = json.dumps(evidence, sort_keys=True)
    # The existing independent-metrics contract admits provider observations
    # after SEC company verification, without claiming SEC financial coverage.
    if (values['period_date'] is not None or independent_company) and metrics and metrics.get('status') in {'partial', 'ok'}:
        try:
            values = combine(values, metrics)
        except ValueError as exc:
            evidence['supplement_error'] = str(exc)
        else:
            evidence = json.loads(values['source_evidence_json'])
            if evidence.get('supplement', {}).get('used_fields'):
                stamp = datetime.fromisoformat(metrics['observed_at'])
                if stamp.tzinfo is None or not timedelta(0) <= now-stamp < finnhub_metrics.TTL:
                    raise ValueError('Stale supplemental preparation')
                values['fetched_at'] = min(values['fetched_at'], stamp)
    values['provider'] = 'free_direct'
    values['source_evidence_json'] = json.dumps(evidence, sort_keys=True)
    return values


def _cached_market(symbol, now):
    with SessionLocal() as db:
        row = db.scalar(select(FundamentalsCache).where(
            FundamentalsCache.provider == 'free_direct', FundamentalsCache.symbol == symbol))
        if row is None:
            return None
        evidence = json.loads(row.source_evidence_json or '{}')
        market = evidence.get('market', {})
        try:
            observed = datetime.fromisoformat(market.get('observed_at', ''))
        except ValueError:
            return None
        if (market.get('provider') != 'massive' or observed.tzinfo is None
                or not timedelta(0) <= now-observed < timedelta(hours=24)):
            return None
        return deepcopy(market), deepcopy(evidence.get('daily_market'))


def add_market(values, *, now):
    from app.clients.massive_stocks import MassiveStocksClient, MassiveStocksError, selected, provider_symbol
    if not selected():
        return values
    evidence = json.loads(values['source_evidence_json'])
    symbol = values['symbol']
    try:
        cached = _cached_market(symbol, now)
        if cached is not None:
            market, daily = cached
            details = market['reference']
        else:
            client = MassiveStocksClient()
            details = client.details(symbol)
            market = dict(provider='massive', observed_at=now.isoformat(),
                          basis='current reference, not historical point-in-time', reference=details)
            daily = None
        if details.get('ticker') != provider_symbol(symbol):
            raise MassiveStocksError('reference_symbol_mismatch')
        if evidence.get('cik') and str(details.get('cik', '')).zfill(10) != evidence['cik']:
            raise MassiveStocksError('reference_cik_mismatch')
        cap = _number(details.get('market_cap'))
        if cap is not None and cap > 0:
            values['market_cap'] = cap
            evidence['market'] = market
            if evidence.get('reporting_currency', 'USD') == 'USD':
                revenue = (evidence.get('current') or {}).get('revenue') or {}
                if _number(revenue.get('value')) is not None and revenue['value'] > 0 and values.get('price_to_sales') is None:
                    values['price_to_sales'] = cap / revenue['value']
                    evidence['calculations']['price_to_sales'] = 'current Massive market cap / TTM revenue'
                if values.get('free_cash_flow') is not None and values.get('fcf_yield') is None:
                    values['fcf_yield'] = values['free_cash_flow'] / cap * 100
                    evidence['calculations']['fcf_yield'] = 'TTM free cash flow / current Massive market cap * 100'
        end = now.date()-timedelta(days=1)
        if daily is None:
            client = MassiveStocksClient()
            rows = client.bars(symbol, str(end-timedelta(days=60)), str(end))
            bars = {}
            for row in rows:
                day = datetime.fromtimestamp(float(row['t'])/1000, timezone.utc).astimezone(ZoneInfo('America/New_York')).date()
                close, volume = _number(row.get('c')), _number(row.get('v'))
                if end-timedelta(days=60) <= day <= end and close is not None and close > 0:
                    if day in bars and bars[day] != {'close': close, 'volume': volume}:
                        raise MassiveStocksError('conflicting_daily_bar')
                    bars[day] = {'close': close, 'volume': volume}
            ordered = sorted(bars)
            if ordered:
                daily = dict(provider='massive', adjusted=True, as_of=str(ordered[-1]),
                             bars={str(day): bars[day] for day in ordered[-20:]})
        if daily and daily.get('provider') == 'massive' and daily.get('adjusted') is True:
            asof = date.fromisoformat(daily['as_of'])
            if timedelta(0) <= end-asof <= timedelta(days=4):
                bars = daily['bars'];last = bars[str(asof)]
                values['price'], values['volume'] = last['close'], last['volume']
                volumes = [bar['volume'] for bar in bars.values()]
                if len(volumes) == 20 and all(_number(v) is not None and v >= 0 for v in volumes):
                    values['avg_volume'] = sum(volumes)/20
                evidence['daily_market'] = daily
    except MassiveStocksError as exc:
        evidence['market_error'] = str(exc)
    values['source_evidence_json'] = json.dumps(evidence, sort_keys=True)
    return values


def fetch_fundamentals(symbol, *, include_market=True):
    now = datetime.now(timezone.utc)
    requested_symbol = normalize_symbol(symbol)
    symbol = sec_directory._symbol_key(symbol)
    if not symbol:
        raise ValueError('Invalid symbol')
    values = project(symbol, preparation._cached(symbol, now), _identity(symbol, now),
                     finnhub_metrics.cached(symbol, now), now=now)
    # Source caches use SEC's explicit share-class key. Product caches and
    # consumers retain the normalized symbol that was actually requested.
    values['symbol'] = requested_symbol
    return add_market(values, now=now) if include_market else values
