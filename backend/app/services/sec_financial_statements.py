"""Partial historical US GAAP financial panels from SEC entity-wide facts.

Reported periods and aligned YTD differences only; no forecasts, invented EPS,
sector-specific extension mapping, or market-data requests.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from contextlib import contextmanager
import hashlib
import json
import os
import re
from zoneinfo import ZoneInfo

from app.clients.direct_sources import DirectSourceClient, DirectSourceError
from app.db import SessionLocal
from app.models import InsightsSnapshot
from app.services import sec_fundamentals as facts
from app.services.sec_directory import _symbol_key
from app.utils.symbols import normalize_symbol

HISTORY_HOLD_POLICY = 'sec_statement_history_hold_v1'


def selected():
    return os.getenv('FINANCIAL_STATEMENTS_PROVIDER', 'fmp').strip().lower() == 'sec_edgar'


def period_value(records, start, end):
    """A filed conflicting direct fact cannot be bypassed with a derivation."""
    if (start, end) in records:
        fact = records[start, end]
        return {'value': fact['value'], 'method': 'reported', 'inputs': [fact]} if fact else None
    candidates = []
    for (year_start, ytd_end), total in records.items():
        if not total or ytd_end != end or not year_start or year_start >= start:
            continue
        prior = records.get((year_start, start-timedelta(days=1)))
        from app.services.sec_reporting_scope import compatible
        if prior and prior['tag'] == total['tag'] and (end-year_start).days < 380 and compatible([total, prior]):
            candidates.append({'value': total['value']-prior['value'], 'method': 'aligned_ytd_difference', 'inputs': [total, prior]})
    return candidates[0] if len(candidates) == 1 else None


def project(facts_raw, company_raw, *, symbol, cik, observed_at, history_raw=None, filing_supplement=None):
    from app.services.ticker_financials import _unavailable, _subsection
    if observed_at.tzinfo is None:
        raise ValueError('Observation timestamp must be aware')
    data, company = json.loads(facts_raw), json.loads(company_raw)
    cik = str(cik).zfill(10)
    if any(str(obj.get('cik', '')).zfill(10) != cik for obj in (data, company)) or not company.get('name'):
        raise DirectSourceError('financial_company_identity_mismatch')
    matches = [s for s in company.get('tickers', []) if _symbol_key(s) == _symbol_key(symbol)]
    if len(matches) != 1:
        raise DirectSourceError('financial_symbol_identity_mismatch')
    if symbol == 'CNQ' and filing_supplement:
        # The reviewed CAD ratio bundle is not inline statement evidence.
        # Preserve its typed hold under the ordinary history cache policy.
        from app.services import sec_cnq_financials as cnq
        if cik == cnq.CIK:
            if filing_supplement.get('cnq_error'):
                raise cnq.CnqFinancialError(filing_supplement['cnq_error'])
            if 'cnq_originals' in filing_supplement:
                raise cnq.CnqFinancialError('cnq_statement_history_unverified')
    if (filing_supplement or {}).get('evidence',{}).get('table_reporting'):
        from app.services.sec_tabular_reporting import panel
        return panel(facts_raw,company_raw,symbol=matches[0],cik=cik,observed_at=observed_at,supplement=filing_supplement)
    from app.services import sec_foreign_statements as foreign
    if foreign.profile(symbol, cik):
        return foreign.project(facts_raw,company_raw,symbol=symbol,cik=cik,observed_at=observed_at,supplement=filing_supplement)
    available = observed_at.astimezone(ZoneInfo('America/New_York')).date()-timedelta(days=1)
    from app.services.sec_financial_continuity import record_sets
    from app.services import sec_statement_currency as native
    native_selection=native.authorized(data,company,symbol=matches[0],cik=cik,
        available_by=available,supplement=filing_supplement)
    native_basis=native.reporting_basis(filing_supplement) if native_selection else None
    currency=native_basis['currency'] if native_basis else 'USD'
    metric_tags=native_basis['tags'] if native_basis else facts.TAGS
    metrics={name:(metric_tags[name],currency) for name in facts.TAGS}
    metrics['eps']=(('EarningsPerShareDiluted',),currency+'/shares')
    metrics['statement_assets']=(('Assets',),currency)
    records,continuity=record_sets(data,symbol=matches[0],cik=cik,available_by=available,observed_at=observed_at,history_raw=history_raw,metrics=metrics,instant_metrics={'statement_assets'},filing_supplement=filing_supplement,company=company,preserve_reported_revenue=True)
    eps_records=records.pop('eps')
    standard_foreign=(filing_supplement or {}).get('evidence',{}).get('standard_foreign_reporting')
    if standard_foreign:
        eps_records={}  # Listed ADS versus ordinary-share conversion is unverified.
    asset_records=records.pop('statement_assets')
    from app.services.sec_reporting_policy import reviewed
    reporting_policy = reviewed(symbol, cik)
    annual, quarters, halves = set(), set(), set()
    for (start, end), value in records['revenue'].items():
        if not value or not start:
            continue
        days = (end-start).days+1
        if 350 <= days <= 380:
            annual.add((start, end))
        if 70 <= days <= 110:
            quarters.add((start, end))
        if native_selection and 160 <= days <= 200:
            halves.add((start, end))
    # Fourth quarters may only appear as annual totals less nine-month YTD.
    for start, end in annual:
        for (ytd_start, ytd_end), value in records['revenue'].items():
            # A derived period must use one concept. Otherwise an unusable
            # candidate consumes a chart slot before the row is discarded.
            from app.services.sec_reporting_scope import compatible
            same_basis = value and value['tag'] == records['revenue'][start,end]['tag'] and compatible([value, records['revenue'][start,end]])
            if same_basis and ytd_start == start and 70 <= (end-ytd_end).days <= 110:
                quarters.add((ytd_end+timedelta(days=1), end))
            if native_selection and same_basis and ytd_start == start and 160 <= (end-ytd_end).days <= 200:
                halves.add((ytd_end+timedelta(days=1), end))
    evidence = {}
    def rows(periods, count, kind):
        result = []
        # Multiple fiscal starts for one period end are ambiguous, not two
        # different quarters or years to chart under the same date.
        unique = {end: {start for start, candidate in periods if candidate == end} for _, end in periods}
        periods = {(next(iter(starts)), end) for end, starts in unique.items() if len(starts) == 1}
        for start, end in sorted(periods, key=lambda p: p[1])[-count:]:
            values = {name: period_value(series, start, end) for name, series in records.items() if name not in facts.INSTANT}
            if not values.get('revenue'):
                continue
            value = lambda name: values[name]['value'] if values.get(name) else None
            revenue, income, cash, capex = value('revenue'), value('net_income'), value('operating_cash_flow'), value('capex')
            margin = lambda name: value(name)/revenue*100 if value(name) is not None and revenue > 0 else None
            row = {'period': f'{"Year" if kind == "annual" else "Half-year" if kind == "semiannual" else "Quarter"} ended {end}', 'date': str(end),
                'revenue': revenue, 'netIncome': income,
                'eps': eps_records[start, end]['value'] if eps_records.get((start, end)) else None,
                'grossMargin': margin('gross_profit'),
                'operatingMargin': margin('operating_income'), 'operatingCashFlow': cash,
                'capex': capex, 'freeCashFlow': cash-capex if cash is not None and capex is not None and capex >= 0 else None,
                'source': 'sec_edgar', 'periodStart': str(start), 'currency': currency}
            evidence[f'{kind}:{end}'] = values
            evidence[f'{kind}:{end}']['reportedDilutedEps'] = eps_records.get((start, end))
            result.append(row)
        return result
    annual_rows, quarterly_rows = rows(annual, 6, 'annual'), rows(quarters, 12, 'quarterly')
    semiannual_rows = rows(halves, 12, 'semiannual') if native_selection and not quarterly_rows else []
    payload = _unavailable(symbol, message='SEC reported USD financials with partial coverage. Diluted EPS is shown only when directly reported. Analyst forecasts and valuation inputs are unavailable.', reason='partial_sec_coverage')
    payload.update(source='sec_edgar', companyName=company['name'], annual=annual_rows, quarterly=quarterly_rows,
        updatedAt=observed_at.isoformat(),
        status='partial' if annual_rows or quarterly_rows or semiannual_rows else 'unavailable', unavailable=not bool(annual_rows or quarterly_rows or semiannual_rows),
        sourceEvidence={'methodology': 'sec_statements_v1', 'availableBy': str(available), 'periods': evidence,
            'factsSha256': hashlib.sha256(facts_raw).hexdigest(), 'companySha256': hashlib.sha256(company_raw).hexdigest(),
            'factsUrl': f'https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json',
            'availabilityBasis': 'Current view uses latest filed facts available after completed New York filing day; not a historical tradable snapshot.'})
    from app.services import sec_reporting_scope as scope
    if symbol == 'ADSE':
        from app.services.sec_native_annual_history import VERSION as annual_version
        payload['sourceEvidence']['nativeAnnualHistoryVersion'] = annual_version
    if cik == scope.CIK:
        payload['preparationVersion'] = scope.VERSION
        reporting_scope = scope.policy(cik, available)
        if reporting_scope is not None:
            payload['sourceEvidence']['reportingScope'] = reporting_scope
    if reporting_policy:
        payload['preparationVersion'] = reporting_policy['version']
        payload['sourceEvidence']['reviewedReportingPolicy'] = reporting_policy
        payload['reportingCurrency'] = 'USD'
        payload['reportingBasis'] = ('Reported consolidated USD US GAAP financials from reviewed 20-F and quarterly 6-K filings. '
            'Free cash flow subtracts property and equipment purchases only, excluding separately reported intangible purchases and financing payments. '
            'Diluted EPS is reported per ordinary share without an inferred ADS conversion. Analyst estimates remain unavailable.')
        payload['message'] = payload['reportingBasis']
    if native_selection:
        payload['semiannual']=semiannual_rows
        payload['sourceEvidence']['nativeReporting']=native_selection
        payload['reportingCurrency']=currency
        payload['reportingBasis']=f'Reported {currency} {native_basis["namespace"]} statements from matched SEC financial filings. Net income and equity refer to parent holders. Per-share values and analyst estimates remain unavailable.'
        payload['message']=payload['reportingBasis']
        payload['preparationVersion']=native.REPORTING_POLICY
    if standard_foreign:
        payload['sourceEvidence']['standardForeignReporting']=standard_foreign
        payload['reportingCurrency']='USD'
        payload['reportingBasis']='Reported entity-wide USD US GAAP statements from matched SEC financial filings. Per-share values are unavailable without a verified listed-share basis. Analyst estimates remain unavailable.'
        payload['message']=payload['reportingBasis']
    from app.services.sec_bank_revenue import basis
    revenue_basis = basis(records)
    if revenue_basis:
        payload['sourceEvidence']['revenueBasis'] = revenue_basis
        payload['revenueBasis'] = revenue_basis
        payload['message'] = 'Bank revenue equals net interest income before credit-loss provisions plus non-interest income. Other financial coverage is partial.'
    if continuity is not None:
        payload['sourceEvidence']['financialContinuity']=continuity
        from app.services.sec_reverse_acquisition import VERSION as reverse_version
        if continuity.get('methodology') == reverse_version:
            payload['reportingBasis'] = ('Reported USD financial history follows AvalonBay as accounting predecessor. '
                'Pre-merger Equity Residential history is excluded. Per-share values and capital expenditure remain unavailable.')
            payload['message'] = payload['reportingBasis']
    if filing_supplement is not None:
        payload['sourceEvidence']['inlineFilingSupplement']=filing_supplement['evidence']
    if annual_rows or quarterly_rows or semiannual_rows:
        payload['sections']['income'] = 'partial'
        payload['subsections']['income'] = _subsection(status='limited', reason_code='partial_sec_coverage', data={'annual': annual_rows, 'quarterly': quarterly_rows, **({'semiannual':semiannual_rows} if native_selection else {})})
    if any(row['operatingCashFlow'] is not None for row in annual_rows+quarterly_rows+semiannual_rows):
        payload['sections']['cashFlow'] = 'partial'
        payload['subsections']['cash_flow'] = _subsection(status='limited', reason_code='partial_sec_coverage', data={'annual': annual_rows, 'quarterly': quarterly_rows, **({'semiannual':semiannual_rows} if native_selection else {})})
    try:
        current = facts.project_fundamentals(facts_raw, company_raw, symbol=matches[0], cik=cik, observed_at=observed_at, history_raw=history_raw,filing_supplement=filing_supplement)
    except facts.SecFundamentalsCoverageError:
        current = {}
    if current:
        source = json.loads(current['source_evidence_json'])
        def ttm(name):
            item = source['current'].get(name)
            return item['value'] if item else None
        payload['summary'].update(revenueTtm=ttm('revenue'), netIncomeTtm=ttm('net_income'),
            operatingCashFlowTtm=ttm('operating_cash_flow'), freeCashFlowTtm=(source.get('native_cash_flow',{}).get('current') if native_selection and currency != 'USD' else current.get('free_cash_flow')),
            grossMargin=current.get('gross_margin'), operatingMargin=current.get('operating_margin'), currentRatio=current.get('current_ratio'))
        from app.services.sec_asset_turnover import derive
        turnover = derive(source, asset_records)
        payload['sourceEvidence']['assetTurnover'] = turnover
        if turnover['status'] == 'available':
            payload['summary'].update(assetRatio=turnover['value'], assetRatioBasis=turnover['basis'])
            payload['health'].update(assetRatio=turnover['value'], assetRatioBasis=turnover['basis'])
        payload['health']['currentRatio'] = current.get('current_ratio')
        if current.get('current_ratio') is not None or turnover['status'] == 'available':
            payload['sections']['health'] = 'partial'
            payload['subsections']['health'] = _subsection(status='limited', reason_code='partial_sec_coverage', data=payload['health'])
    return payload


def cached_payload(db, symbol, *, now=None):
    """Read a current selected-source panel in the caller's transaction."""
    row = db.get(InsightsSnapshot, f'sec-financials:{symbol}:v1')
    return cached_row_payload(row, symbol, now=now)


def cached_row_payload(row, symbol, *, now=None):
    """Validate a preloaded row using the same public-reader freshness rules."""
    now = now or datetime.now(timezone.utc)
    if row is None or row.source != 'sec_edgar':
        return None
    stamp = row.fetched_at.replace(tzinfo=timezone.utc) if row.fetched_at.tzinfo is None else row.fetched_at
    if not timedelta(0) <= now-stamp < timedelta(hours=24):
        return None
    try:
        payload = json.loads(row.payload_json)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get('source') != 'sec_edgar' or payload.get('symbol') != symbol:
        return None
    if payload.get('reason')=='financial_discovery_pending' and now-stamp>=timedelta(minutes=20):
        return None
    from app.services.sec_tagged_foreign import CURRENCY_POLICY, cached_currency_valid
    evidence = payload.get('sourceEvidence') or {}
    if not isinstance(evidence, dict):
        return None
    if symbol == 'ADSE' and payload.get('status') != 'unavailable':
        from app.services.sec_native_annual_history import VERSION as annual_version
        if evidence.get('nativeAnnualHistoryVersion') != annual_version:
            return None
    from app.services import sec_reporting_scope as scope
    if (symbol in scope.SYMBOLS or evidence.get('factsUrl') == f'https://data.sec.gov/api/xbrl/companyfacts/CIK{scope.CIK}.json') and payload.get('status') != 'unavailable':
        if payload.get('preparationVersion') != scope.VERSION:
            return None
        try:
            expected = scope.policy(scope.CIK, date.fromisoformat(evidence['availableBy']))
        except (KeyError, TypeError, ValueError):
            return None
        if evidence.get('reportingScope') != expected:
            return None
    if payload.get('reason') == 'unverified_financial_history':
        hold = evidence.get('coverageHold')
        if (payload.get('status') != 'unavailable' or not isinstance(hold, dict)
                or hold.get('policy') != HISTORY_HOLD_POLICY
                or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}', str(hold.get('code') or ''))):
            return None
    if evidence.get('methodology') == 'sec_tabular_reporting_v1' and 'tableReporting' not in evidence:
        return None
    if 'tableReporting' in evidence:
        from app.services.sec_tabular_reporting import cached_valid
        if (not cached_valid(evidence['tableReporting'], symbol=symbol) or payload.get('reportingCurrency') != evidence['tableReporting'].get('currency')
                or payload.get('preparationVersion') != evidence['tableReporting'].get('methodology')):
            return None
    generic = evidence.get('standardForeignReporting')
    proof = evidence.get('inlineFilingSupplement') or {}
    from app.services.sec_native_annual_history import cached_valid as annual_valid
    if not annual_valid({'inline_filing_supplement': proof, 'current': evidence.get('periods', {})}):
        return None
    if 'standardForeignReporting' in evidence:
        if (not isinstance(generic, dict) or generic.get('currency_policy') != CURRENCY_POLICY
                or not isinstance(proof, dict) or proof.get('standard_foreign_reporting') != generic):
            return None
    if not cached_currency_valid({'inline_filing_supplement': proof}):
        return None
    from app.services.sec_reverse_acquisition import CIK as reverse_cik, cache_requires_review, cached_valid as reverse_valid
    if (symbol == 'VMRK' and cache_requires_review(reverse_cik, evidence.get('availableBy'))
            and payload.get('reason') != 'unverified_financial_history'):
        if not reverse_valid({'financial_continuity': evidence.get('financialContinuity'),
                              'inline_filing_supplement': proof}):
            return None
    if 'nativeReporting' in evidence:
        from app.services.sec_statement_currency import REPORTING_POLICY
        if (evidence['nativeReporting'] != proof.get('native_reporting')
                or payload.get('reportingCurrency') != proof.get('currency')
                or payload.get('preparationVersion') != REPORTING_POLICY):
            return None
    elif isinstance(proof,dict) and 'native_reporting' in proof:
        return None
    from app.services.sec_reporting_policy import PROFILES, VERSION as reporting_version
    if symbol in PROFILES and payload.get('preparationVersion') != reporting_version:
        return None
    from app.services import sec_foreign_statements as foreign
    if symbol in foreign.PROFILES and payload.get('preparationVersion') != foreign.VERSION:
        return None
    from app.services.sec_bank_revenue import REVIEWED_SYMBOL, REVIEWED_VERSION
    if symbol == REVIEWED_SYMBOL and payload.get('preparationVersion') != REVIEWED_VERSION:
        return None
    if symbol in {'FITB', 'RF', 'EWBC'} and payload.get('preparationVersion') != 'sec_bank_contract_recovery_v1':
        return None
    if symbol == 'PROV' and payload.get('preparationVersion') != 'sec_statements_prov_bank_v1':
        return None
    if symbol == 'NEE' and payload.get('preparationVersion') != 'sec_statements_nee_inline_v1':
        return None
    if symbol == 'XOM' and payload.get('preparationVersion') != 'sec_statements_xom_continuity_v1':
        return None
    return payload


@contextmanager
def _refresh_lock(bind, key):
    if bind.dialect.name != 'postgresql':
        yield True
        return
    from sqlalchemy import text
    with bind.connect() as guard:
        if not guard.scalar(text('SELECT pg_try_advisory_lock(hashtext(:key))'), {'key': key}):
            yield False
            return
        guard.detach()
        guard.commit()
        try:
            yield True
        finally:
            guard.execute(text('SELECT pg_advisory_unlock(hashtext(:key))'), {'key': key})
            guard.commit()


def prepared(symbol):
    from app.request_priority import get_request_context
    from app.services.ticker_financials import _warming
    from app.services.data_enrichment_queue import enqueue_data_enrichment_job
    from app.services.sec_directory import directory
    now = datetime.now(timezone.utc)
    key = f'sec-financials:{symbol}:v1'
    route = str((get_request_context() or {}).get('path') or '')
    public = route.startswith('/api/') and not route.startswith('/api/admin/')
    with SessionLocal() as db:
        payload = cached_payload(db, symbol, now=now)
        bind = db.get_bind()
    if payload is not None:
        return payload
    if public:
        enqueue_data_enrichment_job(job_type='ticker_financials', symbol=symbol, source='page_load', priority=45, reason='sec_financials_refresh')
        return _warming(symbol, reason='replacement_cache_miss')
    with _refresh_lock(bind, key) as acquired:
        if not acquired:
            return _warming(symbol, reason='refresh_in_progress')
        with SessionLocal() as db:
            payload = cached_payload(db, symbol, now=now)
        if payload is not None:
            return payload
        item = directory().get(_symbol_key(symbol))
        if not item:
            from app.services.ticker_financials import _unavailable
            payload = _unavailable(symbol, message='SEC financial statements are unavailable for this security.',
                                   reason='symbol_absent_from_sec_directory')
            payload.update(source='sec_edgar', updatedAt=now.isoformat())
        else:
            cik = item['cik']
            client = DirectSourceClient()
            company = client.get(f'https://data.sec.gov/submissions/CIK{cik}.json')
            facts_url = f'https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json'
            try:
                raw = client.get(facts_url)
            except DirectSourceError as exc:
                if str(exc) != f'Source HTTP 404: {facts_url}':
                    raise
                from app.services.ticker_financials import _unavailable
                payload = _unavailable(symbol, message='SEC company facts are unavailable for this security.',
                                       reason='sec_company_facts_not_found')
                payload.update(source='sec_edgar', updatedAt=now.isoformat(),
                               sourceEvidence={'factsUrl': facts_url, 'responseStatus': 404})
            else:
                from app.services.sec_financial_continuity import fetch_history
                history=fetch_history(symbol,cik,client=client,observed_at=now)
                from app.services.sec_inline_financials import acquire
                from app.services import sec_foreign_statements as foreign
                from app.services.sec_tagged_foreign import TaggedCurrencyError
                from app.services.sec_statement_currency import StatementCurrencyError
                from app.services.sec_tabular_reporting import TabularReportingError
                from app.services.sec_financial_continuity import ContinuityError
                try:
                    if foreign.profile(symbol,cik):
                        filing=foreign.acquire(raw,company,symbol=symbol,cik=cik,observed_at=now,client=client)
                    else:
                        filing=acquire(raw,company,symbol=symbol,cik=cik,observed_at=now,client=client)
                    payload = project(raw, company, symbol=symbol, cik=cik, observed_at=now, history_raw=history,filing_supplement=filing)
                except (TaggedCurrencyError, StatementCurrencyError, TabularReportingError) as exc:
                    from app.services.ticker_financials import _unavailable
                    if isinstance(exc,TabularReportingError) and str(exc) in {'financial_discovery_pending','financial_discovery_held'}:
                        reason=str(exc)
                        message='Financial filings are still being verified.'
                    elif isinstance(exc, TabularReportingError):
                        message = 'Financial statements require verification of their accounting basis, reporting currency or source period.'
                        reason = 'unqualified_html_statement'
                    else:
                        message = 'Financial statements require verification of their reporting currency.'
                        reason = 'unreviewed_foreign_statement_currency'
                    payload = _unavailable(symbol, message=message, reason=reason)
                    if reason=='financial_discovery_pending':payload['status']='warming'
                    payload.update(source='sec_edgar', updatedAt=now.isoformat(),
                                   sourceEvidence={'factsUrl': facts_url, 'factsSha256': hashlib.sha256(raw).hexdigest(),
                                                   'companySha256': hashlib.sha256(company).hexdigest()})
                except (facts.SecFundamentalsCoverageError, ContinuityError) as exc:
                    # A known history/continuity hold is a data result. Cache it
                    # under the normal 24-hour source cadence instead of leaving
                    # an expired panel in an exception/requeue loop. Unexpected
                    # programming errors and transport failures still propagate.
                    from app.services.ticker_financials import _unavailable
                    code = str(exc)
                    if not re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}', code):
                        code = type(exc).__name__
                    payload = _unavailable(symbol,
                        message='Financial history needs verification against the latest filing.',
                        reason='unverified_financial_history')
                    payload.update(source='sec_edgar', updatedAt=now.isoformat(),
                        sourceEvidence={'factsUrl': facts_url, 'factsSha256': hashlib.sha256(raw).hexdigest(),
                            'companySha256': hashlib.sha256(company).hexdigest(),
                            'coverageHold': {'policy': HISTORY_HOLD_POLICY, 'code': code,
                                             'errorType': type(exc).__name__}})
        from app.services.sec_reporting_policy import PROFILES, VERSION as reporting_version
        if symbol in PROFILES:
            payload['preparationVersion'] = reporting_version
        from app.services import sec_foreign_statements as foreign
        if symbol in foreign.PROFILES:
            payload['preparationVersion']=foreign.VERSION
        from app.services.sec_bank_revenue import REVIEWED_SYMBOL, REVIEWED_VERSION
        if symbol == REVIEWED_SYMBOL:
            payload['preparationVersion'] = REVIEWED_VERSION
        if symbol in {'FITB', 'RF', 'EWBC'}:
            payload['preparationVersion']='sec_bank_contract_recovery_v1'
        if symbol == 'PROV':
            payload['preparationVersion']='sec_statements_prov_bank_v1'
        if symbol == 'NEE':
            payload['preparationVersion']='sec_statements_nee_inline_v1'
        if symbol == 'XOM':
            payload['preparationVersion']='sec_statements_xom_continuity_v1'
        # Source I/O completes before acquiring a write connection.
        with SessionLocal() as db:
            row = db.get(InsightsSnapshot, key)
            if row is None:
                row = InsightsSnapshot(kind=key, source='sec_edgar', fetched_at=now, payload_json='{}')
                db.add(row)
            row.source, row.fetched_at, row.payload_json = 'sec_edgar', now, json.dumps(payload, sort_keys=True)
            db.commit()
        return payload
