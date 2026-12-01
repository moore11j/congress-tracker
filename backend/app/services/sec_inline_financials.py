"""Bounded standard-fact recovery for reviewed SEC accounting bases."""
from copy import deepcopy
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import math
import re
from zoneinfo import ZoneInfo
from lxml import html
from app.services.sec_fundamentals import SecFundamentalsError

VERSION = 'sec_inline_standard_facts_v1'
FORMS = {'10-Q', '10-K', '10-Q/A', '10-K/A'}
MAX_INLINE_BYTES = 20_000_000
LEGACY_TRR = 'http://www.xbrl.org/inlineXBRL/transformation/2015-02-26'
TRR = {'http://www.xbrl.org/inlineXBRL/transformation/2020-02-12',
       'http://www.xbrl.org/inlineXBRL/transformation/2022-02-16'}


class InlineFactsError(SecFundamentalsError):
    pass


def nodes(root, local):
    return [n for n in root.iter() if isinstance(n.tag, str) and n.tag.lower() == ('ix:' if local == 'nonfraction' else 'xbrli:')+local]


def _nil_fact(node):
    """Resolve XML Schema-instance nil by namespace, including prefix aliases."""
    flags = []
    for key, value in node.attrib.items():
        if not key.endswith(':nil'):
            continue
        prefix = key.split(':', 1)[0]
        namespace = None
        ancestor = node
        while ancestor is not None:
            namespace = ancestor.get('xmlns:'+prefix)
            if namespace is not None:
                break
            ancestor = ancestor.getparent()
        if namespace != 'http://www.w3.org/2001/XMLSchema-instance':
            raise InlineFactsError('unsupported_nil_namespace')
        if value not in {'true', 'false', '1', '0'}:
            raise InlineFactsError('invalid_nil_boolean')
        flags.append(value in {'true', '1'})
    if len(flags) > 1:
        raise InlineFactsError('ambiguous_nil_attribute')
    nil = bool(flags and flags[0])
    if nil and (node.text_content().strip() or len(node) or node.get('continuedat')):
        raise InlineFactsError('nil_fact_has_content')
    return nil


def _number(node, tree):
    value = node.text_content().strip()
    transform = node.get('format')
    if transform:
        prefix, _, local = transform.partition(':')
        namespace = tree.get('xmlns:'+prefix)
        if namespace == LEGACY_TRR and local == 'numdotdecimal':
            # TRR 3 dot-decimal uses commas or spaces as grouping separators.
            if not re.fullmatch(r'(?:[0-9]+|[0-9]{1,3}(?:[, \u00a0][0-9]{3})+)(?:\.[0-9]+)?', value):
                raise InlineFactsError('unsupported_numeric_format')
            value = value.replace(' ', '').replace('\u00a0', '')
            local = 'num-dot-decimal'
        elif namespace not in TRR:
            raise InlineFactsError('unsupported_numeric_namespace')
    else:
        local = None
    if node.get('continuedat') or _nil_fact(node) or node.get('sign') not in {None, '-'}:
        raise InlineFactsError('unsupported_numeric_fact')
    if local == 'fixed-zero':
        value = '0'  # Explicit reported transformation, not inferred missing data.
    elif local == 'num-dot-decimal':
        if not re.fullmatch(r'(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?', value):
            raise InlineFactsError('unsupported_numeric_format')
        value = value.replace(',', '')
    # An untransformed decimal may omit its integer part (for example .56).
    # Keep sign, scale, bounds and transformed-number validation unchanged.
    elif local is not None or not re.fullmatch(r'(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)', value):
        raise InlineFactsError('unsupported_numeric_format')
    scale = node.get('scale', '0')
    if not re.fullmatch(r'-?[0-9]', scale):
        raise InlineFactsError('unsupported_numeric_scale')
    try:
        result = float(Decimal(value) * Decimal(10)**int(scale))
    except (InvalidOperation, ValueError, OverflowError) as exc:
        raise InlineFactsError('invalid_numeric_fact') from exc
    if not math.isfinite(result) or abs(result) > 1e16:
        raise InlineFactsError('numeric_fact_out_of_bounds')
    return -result if node.get('sign') == '-' else result



def _consistent_precision(previous, previous_decimals, value, decimals, *, allow_overlap=False):
    """Select the finer reported fact when declared precision is consistent.

    Core facts follow EDGAR XBRL Guide 9.10: closed intervals must overlap.
    Auxiliary reconciliation retains its existing containment requirement.
    Unknown precision and unequal values at equal precision remain held.
    """
    def precision(raw):
        if raw == 'INF':
            return 100
        if not isinstance(raw, str) or not re.fullmatch(r'-?[0-9]{1,2}', raw):
            return None
        number = int(raw)
        return number if -20 <= number <= 20 else None
    old, new = precision(previous_decimals), precision(decimals)
    if old is None or new is None or old == new:
        return None
    fine, fine_precision, coarse, coarse_precision = (
        (value, new, previous, old) if new > old else (previous, old, value, new))
    with localcontext() as context:
        context.prec = 64
        fine, coarse = Decimal(str(fine)), Decimal(str(coarse))
        fine_error = Decimal(0) if fine_precision == 100 else Decimal(10)**(-fine_precision)/2
        coarse_error = Decimal(0) if coarse_precision == 100 else Decimal(10)**(-coarse_precision)/2
        fine_low, fine_high = fine-fine_error, fine+fine_error
        coarse_low, coarse_high = coarse-coarse_error, coarse+coarse_error
        consistent = (max(fine_low, coarse_low) <= min(fine_high, coarse_high)
                      if allow_overlap else fine_low >= coarse_low and fine_high <= coarse_high)
        if consistent:
            return new > old
    return None


def parse(raw, *, cik, accession, filed, report_date, form, url, basis=None, cover_raw=None, cover_url=None, document_set=False):
    from app.services.sec_fundamentals import TAGS
    namespace = basis['namespace'] if basis else 'us-gaap'
    currency = basis['currency'] if basis else 'USD'
    tags = basis['tags'] if basis else TAGS
    if namespace not in {'us-gaap', 'ifrs-full'} or not re.fullmatch(r'[A-Z]{3}', currency):
        raise InlineFactsError('unsupported_accounting_basis')
    if not raw or len(raw) > MAX_INLINE_BYTES:
        raise InlineFactsError('filing_size')
    source_sha256 = hashlib.sha256(raw).hexdigest()
    document_set_evidence = None
    if document_set:
        from app.services.sec_document_sets import combined_tree
        tree, document_set_evidence = combined_tree(raw, cover_raw, url=url, cover_url=cover_url,
            cik=cik, accession=accession, form=form)
    else:
        tree = html.fromstring(raw)
    namespace_pattern = r'https?://fasb\.org/us-gaap/[0-9]{4}' if namespace == 'us-gaap' else r'https?://xbrl\.ifrs\.org/taxonomy/[0-9]{4}-[0-9]{2}-[0-9]{2}/ifrs-full'
    if (not re.fullmatch(namespace_pattern, tree.get('xmlns:'+namespace, ''))
            or not re.fullmatch(r'https?://xbrl.sec.gov/dei/[0-9]{4}', tree.get('xmlns:dei', ''))
            or tree.get('xmlns:ix') != 'http://www.xbrl.org/2013/inlineXBRL'
            or tree.get('xmlns:xbrli') != 'http://www.xbrl.org/2003/instance'
            or tree.get('xmlns:iso4217') != 'http://www.xbrl.org/2003/iso4217'):
        raise InlineFactsError('filing_namespaces')
    # Additional aliases (for example a local xlink prefix) do not alter the
    # fixed root prefixes used by this reader. Rebinding any root prefix does.
    # Transforms still require an explicitly trusted root namespace.
    # Index the few document-wide node kinds during the required namespace
    # walk. Keep document order and the same case-insensitive matching as
    # nodes(), without repeatedly materializing every HTML element in Python.
    document_nodes = {tag: [] for tag in (
        'xbrli:context', 'xbrli:unit', 'ix:nonnumeric', 'ix:nonfraction')}
    for n in tree.iter():
        if any(value != tree.get(name) for name, value in n.attrib.items()
               if name.startswith('xmlns:') and name in tree.attrib):
            raise InlineFactsError('namespace_redefinition')
        if isinstance(n.tag, str) and n.tag.lower() in document_nodes:
            document_nodes[n.tag.lower()].append(n)
    cik = str(cik).zfill(10)
    contexts = {}
    for n in document_nodes['xbrli:context']:
        key = n.get('id')
        if not key or key in contexts:
            raise InlineFactsError('duplicate_context')
        contexts[key] = None
        if nodes(n, 'segment') or nodes(n, 'scenario'):
            continue
        ids = nodes(n, 'identifier')
        if len(ids) != 1 or ids[0].get('scheme') != 'http://www.sec.gov/CIK' or ids[0].text_content().strip().zfill(10) != cik:
            continue
        starts, ends, instants = nodes(n, 'startdate'), nodes(n, 'enddate'), nodes(n, 'instant')
        if len(instants) == 1 and not starts and not ends:
            period = (None, date.fromisoformat(instants[0].text_content()))
        elif len(starts) == len(ends) == 1 and not instants:
            period = (date.fromisoformat(starts[0].text_content()), date.fromisoformat(ends[0].text_content()))
            if not 1 <= (period[1]-period[0]).days+1 <= 380:
                continue
        else:
            continue
        if str(period[1]) <= report_date:
            contexts[key] = period
    identity, forms, dates = set(), set(), set()
    for n in document_nodes['ix:nonnumeric']:
        if n.tag != 'ix:nonnumeric' or contexts.get(n.get('contextref')) is None:
            continue
        name = n.get('name')
        if name == 'dei:EntityCentralIndexKey':
            identity.add(n.text_content().strip().zfill(10))
        if name == 'dei:DocumentType':
            forms.add(n.text_content().strip())
        if name == 'dei:DocumentPeriodEndDate':
            value = ' '.join(n.text_content().split())
            transform = n.get('format')
            if transform:
                prefix, _, local = transform.partition(':')
                date_namespace = tree.get('xmlns:'+prefix)
                if date_namespace == LEGACY_TRR and local == 'datemonthdayyearen':
                    local = 'date-monthname-day-year-en'
                elif date_namespace not in TRR:
                    raise InlineFactsError('unsupported_report_date')
                if local == 'date-monthname-day-year-en':
                    # English month-name transform accepts nonnumeric separators,
                    # including a space without a comma (XBRL TRR4/5).
                    match = re.fullmatch(r'(January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[^0-9]+([0-9]{1,2})[^0-9]+([0-9]{4}|[0-9]{1,2})', value, re.IGNORECASE)
                    if match is None:
                        raise InlineFactsError('unsupported_report_date')
                    month, day, year = match.groups()
                    months = ('jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec')
                    try:
                        value = str(date(int(year)+(2000 if len(year)<4 else 0), months.index(month[:3].lower())+1, int(day)))
                    except ValueError as exc:
                        raise InlineFactsError('unsupported_report_date') from exc
                elif local == 'date-month-day-year':
                    # XBRL TRR 4/5: numeric M/D/Y, nonnumeric separators,
                    # and one/two-digit years in the 2000s (not strptime's pivot).
                    match = re.fullmatch(r'([0-9]{1,2})[^0-9]+([0-9]{1,2})[^0-9]+([0-9]{1,2}|[0-9]{4})', value)
                    if match is None:
                        raise InlineFactsError('unsupported_report_date')
                    month, day, year = match.groups()
                    try:
                        value = str(date(int(year) + (2000 if len(year) < 4 else 0), int(month), int(day)))
                    except ValueError as exc:
                        raise InlineFactsError('unsupported_report_date') from exc
                else:
                    raise InlineFactsError('unsupported_report_date')
            try:
                dates.add(str(date.fromisoformat(value)))
            except ValueError as exc:
                raise InlineFactsError('unsupported_report_date') from exc
    cover_evidence = document_set_evidence
    if not document_set and (cover_raw is not None or cover_url is not None):
        if cik == '0001306965':
            from app.services.sec_shell_financials import form_proof
        else:
            from app.services.sec_nvs_financials import form_proof
        if namespace != 'ifrs-full' or currency != 'USD':
            raise InlineFactsError('unsupported_cover_basis')
        cover_evidence = form_proof(cover_raw, cover_url, url=url, cik=cik, form=form,
            report_date=report_date, contexts=contexts)
        if not forms:
            forms = {form}
    if identity != {cik} or forms != {form} or dates != {report_date}:
        raise InlineFactsError('filing_identity')
    units = {}; unit_ids = set(); monetary_units = {}
    for n in document_nodes['xbrli:unit']:
        key = n.get('id')
        if not key or key in unit_ids:
            raise InlineFactsError('duplicate_unit')
        unit_ids.add(key)
        measures = [x.text_content().strip() for x in nodes(n, 'measure')]
        if len(measures) == 1 and re.fullmatch(r'iso4217:[A-Z]{3}', measures[0]) and not nodes(n, 'divide'):
            monetary_units[key] = measures[0].split(':')[1]
        if measures == ['iso4217:'+currency] and not nodes(n, 'divide'):
            units[key] = currency
        elif measures == ['iso4217:'+currency, 'xbrli:shares'] and len(nodes(n, 'divide')) == 1 and len(nodes(n, 'unitnumerator')) == len(nodes(n, 'unitdenominator')) == 1:
            numerator = nodes(n, 'unitnumerator')[0]
            denominator = nodes(n, 'unitdenominator')[0]
            if ([m.text_content().strip() for m in nodes(numerator, 'measure')] == ['iso4217:'+currency]
                    and [m.text_content().strip() for m in nodes(denominator, 'measure')] == ['xbrli:shares']):
                units[key] = currency+'/shares'
    wanted = {tag for concepts in tags.values() for tag in concepts} | ({'EarningsPerShareDiluted'} if basis is None else set())
    auxiliary = set()
    if basis is None:
        from app.services.sec_leverage import TAGS as leverage_tags
        from app.services.sec_parent_income import TAGS as parent_income_tags
        from app.services.sec_common_income import TAGS as common_income_tags
        auxiliary = {tag for concepts in {**leverage_tags, **parent_income_tags, **common_income_tags}.values() for tag in concepts} - wanted
        from app.services.sec_depreciation_components import CIK as da_cik, TAGS as da_tags
        if cik == da_cik:
            auxiliary |= {tag for concepts in da_tags.values() for tag in concepts} - wanted
        from app.services.sec_operating_components import CIK as operating_cik, TAGS as operating_tags
        if cik == operating_cik:
            auxiliary |= {tag for concepts in operating_tags.values() for tag in concepts} - wanted
        from app.services.sec_parent_equity import PROFILES, tags_for
        for equity_symbol, profile in PROFILES.items():
            if cik == profile[0]:
                auxiliary |= {t for ts in tags_for(equity_symbol, cik).values() for t in ts} - wanted
        wanted |= auxiliary
    # Alternate entity-wide monetary columns may be convenience translations.
    # Observe current standard balance and duration facts before filtering USD.
    # This is an ambiguity guard, not inference of a presentation currency.
    currency_groups = {}
    currency_balance = {'Assets','StockholdersEquity','AssetsCurrent','LiabilitiesCurrent',
        'Equity','EquityAttributableToOwnersOfParent','CurrentAssets','CurrentLiabilities'}
    currency_duration = {'Revenues','RevenuesNetOfInterestExpense','RevenueFromContractWithCustomerExcludingAssessedTax',
        'RevenueFromContractWithCustomerIncludingAssessedTax','SalesRevenueNet',
        'RegulatedAndUnregulatedOperatingRevenue','NetIncomeLoss','OperatingIncomeLoss',
        'NetCashProvidedByUsedInOperatingActivities','Revenue','RevenueFromContractsWithCustomers',
        'ProfitLoss','ProfitLossAttributableToOwnersOfParent','ProfitLossFromOperatingActivities',
        'CashFlowsFromUsedInOperatingActivities'}
    for n in document_nodes['ix:nonfraction']:
        name = n.get('name', '')
        if not name.startswith(namespace+':'):
            continue
        tag = name.split(':', 1)[1]
        period = contexts.get(n.get('contextref'))
        monetary = monetary_units.get(n.get('unitref'))
        if not monetary or period is None or str(period[1]) != report_date or tag not in currency_balance | currency_duration:
            continue
        try:
            if _nil_fact(n):
                continue
        except InlineFactsError:
            if tag not in auxiliary:
                raise
            # The numeric pass isolates malformed optional facts. Still retain
            # their declared currency here: an optional fact error must not
            # make a multi-currency statement look unambiguously USD.
        # Currency ambiguity does not depend on the numeric transform.
        # Reviewed currency readers keep their existing fact validation.
        group = currency_groups.setdefault(monetary, set())
        if period[0] is None and tag in currency_balance:
            group.add('balance')
        elif period[0] is not None and tag in currency_duration:
            group.add('duration')
    currency_observation = {'methodology':'entity_wide_statement_currencies_v1',
        'current_statement_currencies':sorted(k for k,v in currency_groups.items() if v)}
    records = {}; provenance = {}; precisions = {}; rounded_duplicates = []; auxiliary_holds = {}; nil_keys = set()
    core_observations = {}; core_rounded_duplicates = []; core_overlap_used = False
    for n in document_nodes['ix:nonfraction']:
        name = n.get('name', '')
        if not name.startswith(namespace+':') or name.split(':', 1)[1] not in wanted:
            continue
        tag = name.split(':', 1)[1]
        period, unit = contexts.get(n.get('contextref')), units.get(n.get('unitref'))
        if period is None or unit != (currency+'/shares' if tag == 'EarningsPerShareDiluted' else currency):
            continue
        start, end = period
        key = (tag, unit, str(start) if start else None, str(end))
        if key in auxiliary_holds:
            continue
        try:
            if _nil_fact(n):
                if key in records:
                    raise InlineFactsError('conflicting_nil_and_numeric_fact')
                nil_keys.add(key)
                continue
            if key in nil_keys:
                raise InlineFactsError('conflicting_nil_and_numeric_fact')
            value = _number(n, tree)
        except InlineFactsError as exc:
            if tag not in auxiliary:
                raise
            auxiliary_holds[key] = str(exc)
            records.pop(key, None); provenance.pop(key, None); precisions.pop(key, None)
            continue
        if tag not in auxiliary:
            # Validate every distinct precision, not only the currently selected
            # fine fact. Otherwise an intervening precise value can mask two
            # conflicting coarse values, making acceptance depend on row order.
            observations = core_observations.setdefault(key, {})
            for old_decimals, old_value in observations.items():
                if old_value != value:
                    if _consistent_precision(old_value, old_decimals, value, n.get('decimals'), allow_overlap=True) is None:
                        raise InlineFactsError('conflicting_reported_facts')
                    if _consistent_precision(old_value, old_decimals, value, n.get('decimals')) is None:
                        core_overlap_used = True
            observations[n.get('decimals')] = value
        fact = {'end': str(end), 'val': value, 'filed': filed, 'form': form, 'accn': accession}
        if start:
            fact['start'] = str(start)
        if key in records and records[key]['val'] != value:
            preference = _consistent_precision(records[key]['val'], precisions[key], value, n.get('decimals'), allow_overlap=tag not in auxiliary)
            if preference is None:
                if tag not in auxiliary:
                    raise InlineFactsError('conflicting_reported_facts')
                auxiliary_holds[key] = 'conflicting_reported_facts'
                records.pop(key, None); provenance.pop(key, None); precisions.pop(key, None)
                continue
            duplicate_evidence = rounded_duplicates if tag in auxiliary else core_rounded_duplicates
            duplicate_evidence.append({'tag':tag, 'unit':unit, 'start':key[2], 'end':key[3],
                'values':[records[key]['val'], value], 'decimals':[precisions[key], n.get('decimals')],
                'selected_value':value if preference else records[key]['val']})
            if not preference:
                continue
        elif key in records and records[key]['val'] == value:
            # Keep the existing finer provenance when equal-value duplicates
            # have known unequal precision; missing decimals grant no preference.
            preference = _consistent_precision(value, precisions[key], value, n.get('decimals'), allow_overlap=tag not in auxiliary)
            if preference is False:
                continue
        records[key] = fact
        precisions[key] = n.get('decimals')
        provenance[key] = {'source_kind':'sec_inline_xbrl', 'source_url':url,
            'source_sha256':source_sha256, 'source_cik':cik,
            'context_id':n.get('contextref'), 'fact_id':n.get('id')}
        if tag in {'DebtAndCapitalLeaseObligations','DebtCurrent','LongTermDebtAndCapitalLeaseObligations'}:
            provenance[key]['reported_precision'] = {'decimals':n.get('decimals'), 'value':value}
    comparative_zeros = []
    if namespace == 'us-gaap' and currency == 'USD' and form in {'6-K', '6-K/A'} and report_date.endswith('-06-30'):
        from app.services import sec_primary_revenue_zero as zero
        year = int(report_date[:4])
        prior_key = (zero.REVENUE, 'USD', f'{year-1}-01-01', f'{year-1}-06-30')
        current_key = (zero.REVENUE, 'USD', f'{year}-01-01', report_date)
        if current_key in records and prior_key not in records and prior_key not in nil_keys:
            comparative_zeros = zero.qualify(tree, contexts=contexts, units=units, report_date=report_date)
            if len(comparative_zeros) > 1:
                raise InlineFactsError('ambiguous_primary_revenue_zero')
            for proof in comparative_zeros:
                key = (proof['tag'], proof['unit'], proof['start'], proof['end'])
                if key in records or key in nil_keys:
                    raise InlineFactsError('conflicting_primary_revenue_zero')
                records[key] = {'start':proof['start'], 'end':proof['end'], 'val':0,
                                'filed':filed, 'form':form, 'accn':accession}
                provenance[key] = {'source_kind':'sec_primary_statement_zero', 'source_url':url,
                    'source_sha256':source_sha256, 'source_cik':cik, 'zero_reconciliation':proof}
    revenue_available = any(k[0] in tags['revenue'] and k[2] is not None and k[3] == report_date for k in records)
    if not revenue_available:
        from app.services.sec_nonrevenue_financials import VERSION as partial_version
        if (namespace != 'us-gaap' or currency != 'USD'
                or form not in {'10-K', '10-Q', '10-K/A', '10-Q/A'}
                or not any(k[3] == report_date for k in records)):
            raise InlineFactsError('latest_reported_revenue_unavailable')
    gaap = {}
    for (tag, unit, start, end), fact in records.items():
        gaap.setdefault(tag, {'units':{}})['units'].setdefault(unit, []).append(fact)
    return {'facts':gaap, 'provenance':provenance, 'evidence':{'methodology':VERSION,
        'cik':cik, 'accession':accession, 'filed':filed, 'report_date':report_date, 'form':form,
        'url':url, 'sha256':source_sha256, 'reported_facts':len(records),
        'namespace':namespace, 'currency':currency, 'currency_observation':currency_observation,
        **({'primary_comparative_revenue_zeros':comparative_zeros} if comparative_zeros else {}),
        **({'nil_facts':[{'tag':k[0], 'unit':k[1], 'start':k[2], 'end':k[3]}
            for k in sorted(nil_keys, key=repr)]} if nil_keys else {}),
        **({'revenue_status':'unavailable', 'partial_financial_policy':partial_version} if not revenue_available else {}),
        **({'cover_evidence':cover_evidence} if cover_evidence else {}),
        **({'auxiliary_rounded_duplicates':rounded_duplicates} if rounded_duplicates else {}),
        **({'core_rounded_duplicates':{'methodology':('edgar_consistent_duplicates_v2' if core_overlap_used else 'contained_reported_precision_v1'), 'comparisons':core_rounded_duplicates}} if core_rounded_duplicates else {}),
        **({'auxiliary_holds':[{'tag':k[0], 'unit':k[1], 'start':k[2], 'end':k[3], 'reason':v}
            for k,v in sorted(auxiliary_holds.items(), key=lambda item: repr(item[0]))]} if auxiliary_holds else {})}}


def acquire(facts_raw, company_raw, *, symbol, cik, observed_at, client, include_debt_precision=False):
    from app.services import sec_reverse_acquisition as reverse
    available = observed_at.astimezone(ZoneInfo('America/New_York')).date()-timedelta(days=1)
    if reverse.applies(cik, available):
        try:
            return reverse.acquire(facts_raw, company_raw, symbol=symbol, cik=cik,
                                   observed_at=observed_at, client=client)
        except ValueError as exc:
            # A failed accounting bridge must never fall back to legal-CIK facts.
            return {'reverse_acquisition_error': str(exc),
                    'evidence': {'methodology': reverse.VERSION, 'cik': str(cik).zfill(10)}}
    # Share originals with optional historical recovery; the entire acquisition
    # retains the existing six-document bound and never refetches an original.
    originals = {}
    class RetainedClient:
        issuer_document_urls = getattr(client, 'issuer_document_urls', frozenset())
        def get(self, url):
            if url not in originals:
                if len(originals) >= 6:
                    raise InlineFactsError('financial_acquisition_source_bound')
                originals[url] = client.get(url)
            return originals[url]
    retained = RetainedClient()
    import os
    result=None
    if os.getenv('SEC_FINANCIAL_DISCOVERY_READ_ENABLED','0')=='1':
        from app.services.sec_financial_discovery_reader import prepared_choice
        available=observed_at.astimezone(ZoneInfo('America/New_York')).date()-timedelta(days=1)
        result=prepared_choice(company_raw,facts_raw,symbol=symbol,cik=cik,available_by=available,
            observed_at=observed_at,client=retained)
    if result is None:
        result = _acquire(facts_raw, company_raw, symbol=symbol, cik=cik, observed_at=observed_at,
                          client=retained, include_debt_precision=include_debt_precision)
    from app.services import sec_operating_history
    available = observed_at.astimezone(ZoneInfo('America/New_York')).date()-timedelta(days=1)
    try:
        history = sec_operating_history.acquire(json.loads(facts_raw), json.loads(company_raw),
            cik=str(cik).zfill(10), available_by=available, client=retained)
    except ValueError:
        # Optional historical proof cannot replace an independently valid source.
        # Transport errors are not swallowed and retain the collector cooldown.
        history = None
    if history is not None:
        if result is None:
            result = {'operating_history_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':history['evidence']['methodology']}}
        result['operating_history'] = history
        result['evidence']['operating_statement_history'] = history['evidence']
    from app.services import sec_primary_income
    try:
        income = sec_primary_income.acquire(json.loads(facts_raw), json.loads(company_raw),
            symbol=symbol, cik=str(cik).zfill(10), available_by=available, client=retained)
    except ValueError:
        income = None
    if income is not None:
        if result is None:
            result = {'primary_income_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':sec_primary_income.VERSION}}
        result['primary_income'] = income
        result['evidence']['primary_consolidated_income'] = income['evidence']
    from app.services import sec_revenue_periods
    try:
        periods = sec_revenue_periods.acquire(json.loads(facts_raw), json.loads(company_raw),
            cik=str(cik).zfill(10), available_by=available, client=retained)
    except ValueError:
        periods = None
    if periods is not None:
        if result is None:
            result = {'revenue_periods_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':sec_revenue_periods.VERSION}}
        result['revenue_periods'] = periods
        result['evidence']['reconciled_revenue_periods'] = periods['evidence']
    from app.services import sec_common_equity
    from app.services import sec_domestic_revenue_zeros
    try:
        zeros = sec_domestic_revenue_zeros.acquire(json.loads(facts_raw), json.loads(company_raw),
            cik=str(cik).zfill(10), available_by=available, client=retained)
    except ValueError:
        zeros = None
    if zeros is not None:
        if result is None:
            result = {'domestic_revenue_zeros_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':sec_domestic_revenue_zeros.VERSION}}
        result['domestic_revenue_zeros'] = zeros
        result['evidence']['domestic_revenue_zeros'] = zeros['evidence']
    equity = None
    equity_payload = json.loads(facts_raw)
    if (not (result or {}).get('evidence', {}).get('native_reporting')
        and all(tag in equity_payload.get('facts', {}).get('us-gaap', {}) for tag in sec_common_equity.TAGS.values())):
        try:
            effective = merge(equity_payload, result, available_by=available)
            equity = sec_common_equity.acquire(effective, json.loads(company_raw),
                cik=str(cik).zfill(10), available_by=available, client=retained)
        except ValueError:
            equity = None
    if equity is not None:
        if result is None:
            result = {'common_equity_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':sec_common_equity.VERSION}}
        result['common_equity'] = equity
        result['evidence']['common_equity_reconciliation'] = equity['evidence']
    from app.services import sec_primary_equity
    try:
        primary_equity = sec_primary_equity.acquire(json.loads(facts_raw), json.loads(company_raw),
            cik=str(cik).zfill(10), available_by=available, client=retained)
    except ValueError:
        primary_equity = None
    if primary_equity is not None:
        if result is None:
            result = {'primary_equity_only':True, 'evidence':{'cik':str(cik).zfill(10), 'methodology':sec_primary_equity.VERSION}}
        result['primary_equity'] = primary_equity
        result['evidence']['primary_equity'] = primary_equity['evidence']
    return result


def _acquire(facts_raw, company_raw, *, symbol, cik, observed_at, client, include_debt_precision=False):
    if symbol == 'SPCX':
        from app.services import sec_registration_history as registration
        try:
            return registration.acquire(facts_raw, company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except registration.RegistrationHistoryError as exc:
            return {'registration_error':str(exc)}
    if symbol == 'UL':
        from app.services import sec_ul_financials as ul
        try:
            return ul.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except ul.UnileverFinancialError as exc:
            return {'ul_error':str(exc)}
    if symbol == 'ASML':
        from app.services import sec_asml_financials as asml
        try:
            return asml.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except asml.AsmlFinancialError as exc:
            return {'asml_documents': {}, 'asml_error': str(exc)}
    if symbol == 'CNQ':
        from app.services import sec_cnq_financials as cnq
        try:
            return cnq.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except cnq.CnqFinancialError as exc:
            return {'cnq_error': str(exc)}
    if symbol == 'BABA':
        from app.services import sec_baba_financials as baba
        try:
            return baba.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except baba.BabaFinancialError as exc:
            return {'baba_error': str(exc)}
    if symbol == 'NVO':
        from app.services import sec_nvo_financials as nvo
        try:
            return nvo.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except nvo.NvoFinancialError as exc:
            return {'nvo_error': str(exc)}
    if symbol == 'SAP':
        from app.services import sec_sap_financials as sap
        try:
            return sap.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except sap.SapFinancialError as exc:
            return {'sap_error': str(exc)}
    if symbol == 'MGA':
        from app.services import sec_mga_financials as mga
        try:
            return mga.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except mga.MgaFinancialError as exc:
            return {'mga_error': str(exc)}
    if symbol == 'TSM':
        from app.services import sec_tsm_financials as tsm
        try:
            return tsm.acquire(company_raw, symbol=symbol, cik=cik, observed_at=observed_at, client=client)
        except tsm.TsmFinancialError as exc:
            return {'tsm_documents': {}, 'tsm_error': str(exc)}
    from app.services import sec_fundamentals as sec
    from app.utils.symbols import canonical_symbol
    if observed_at.tzinfo is None:
        raise InlineFactsError('naive_observation')
    payload, company = json.loads(facts_raw), json.loads(company_raw)
    cik = str(cik).zfill(10)
    if (any(str(x.get('cik','')).zfill(10) != cik for x in (payload, company))
            or [canonical_symbol(s) for s in company.get('tickers',[])].count(canonical_symbol(symbol)) != 1):
        raise InlineFactsError('company_identity')
    available = observed_at.astimezone(ZoneInfo('America/New_York')).date()-timedelta(days=1)
    from app.services.sec_reporting_policy import forms_for, periodic_document
    from app.services.sec_tagged_foreign import acquire as acquire_standard_foreign, TaggedCurrencyError
    # Both foreign readers share the same bounded originals. A native-currency
    # retry must not fetch every cover and exhibit again.
    originals = {}
    class RetainedClient:
        def get(self, url):
            if url not in originals:
                if len(originals) >= 6:
                    raise InlineFactsError('foreign_acquisition_source_bound')
                originals[url] = client.get(url)
            return originals[url]
    retained = RetainedClient()
    currency_hold = None
    try:
        standard_foreign = acquire_standard_foreign(payload, company, symbol=symbol, cik=cik, available_by=available, client=retained, company_raw=company_raw)
    except TaggedCurrencyError as exc:
        standard_foreign = None
        currency_hold = exc
    if standard_foreign is not None:
        return standard_foreign
    from app.services import sec_statement_currency as native
    native_statement = native.acquire(payload,company_raw,symbol=symbol,cik=cik,available_by=available,client=retained)
    if native_statement is not None:
        return native_statement
    if currency_hold is not None:
        raise currency_hold
    from app.services.sec_tabular_reporting import acquire as acquire_tables
    table_statement = acquire_tables(company_raw,symbol=symbol,cik=cik,available_by=available,client=retained)
    if table_statement is not None:
        return table_statement
    forms = forms_for(symbol, cik)
    from app.services.sec_currency_ratios import basis as currency_basis
    native_basis = currency_basis(symbol, cik)
    tags = native_basis['tags'] if native_basis else sec.TAGS
    currency = native_basis['currency'] if native_basis else 'USD'
    ends = [end for name, concepts in tags.items() for (_,end),value in
            sec._records(payload,name,available,forms=forms,concepts=concepts,unit=currency, namespace=native_basis['namespace'] if native_basis else 'us-gaap').items() if value]
    if not ends:
        return None  # Unsupported taxonomy/currency requires a separate adapter.
    latest_fact = max(ends)
    # An updated balance-sheet fact does not prove that the revenue history
    # has arrived. Recover the same report when its trailing revenue is still
    # incomplete, while retaining the no-request path for complete histories.
    revenue_records = sec._records(payload, 'revenue', available, forms=forms,
        concepts=tags['revenue'], unit=currency, namespace=native_basis['namespace'] if native_basis else 'us-gaap')
    if native_basis is None:
        from app.services.sec_bank_revenue import apply as bank_revenue
        revenue_records = bank_revenue({'revenue': revenue_records}, payload, company,
            available_by=available)['revenue']
    latest_revenue_filed = max((sec._day(p['filed']) for (start, end), p in revenue_records.items()
        if p and end == latest_fact), default=None)
    recent = company.get('filings',{}).get('recent',{})
    keys = ['accessionNumber','form','filingDate','reportDate','primaryDocument']
    arrays = [recent.get(k,[]) for k in keys]
    if len({len(a) for a in arrays}) != 1:
        raise InlineFactsError('filing_directory_shape')
    candidates = []
    for accession, form, filed, report, filename in zip(*arrays):
        end, filing = sec._day(report), sec._day(filed)
        if (end and filing and end <= filing <= available
                and (latest_fact < end or (latest_fact == end and (sec._ttm(revenue_records, end) is None
                    or (symbol in {'NVS', 'VALE', 'SHEL'} and latest_revenue_filed is not None and filing > latest_revenue_filed))))
                and periodic_document(symbol, cik, form, report, filename)):
            candidates.append((str(end),str(filing),accession,form,filename))
    if not candidates:
        if native_basis is not None or not include_debt_precision:
            return None
        from app.services.sec_debt_precision import acquire as debt_precision
        precision = debt_precision(payload,company=company,available_by=available,end=latest_fact,
                                   forms=forms,cik=cik,client=client)
        if precision is not None:
            return precision
        from app.services.sec_lease_debt_evidence import acquire as disjoint_leases
        return disjoint_leases(payload,company=company,available_by=available,end=latest_fact,
                               forms=forms,cik=cik,client=client)
    latest = max((r[0],r[1]) for r in candidates)
    candidates = {r for r in candidates if r[:2] == latest}
    if len(candidates) != 1:
        raise InlineFactsError('ambiguous_latest_filing')
    report, filed, accession, form, filename = next(iter(candidates))
    if (not re.fullmatch(r'[0-9]{10}-[0-9]{2}-[0-9]{6}',accession)
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,180}\.html?',filename)):
        raise InlineFactsError('filing_directory_identity')
    url=f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace("-", "")}/{filename}'
    if symbol in {'NVS', 'SHEL'} and form in {'6-K', '6-K/A'}:
        if symbol == 'SHEL':
            from app.services.sec_shell_financials import exhibit_url
        else:
            from app.services.sec_nvs_financials import exhibit_url
        cover = client.get(url)
        exhibit = exhibit_url(cover, url, cik=cik)
        return parse(client.get(exhibit), cik=cik, accession=accession, filed=filed, report_date=report,
            form=form, url=exhibit, basis=native_basis, cover_raw=cover, cover_url=url)
    if native_basis is None and form in {'10-K','10-K/A','10-Q','10-Q/A'}:
        from app.services.sec_document_sets import acquire_domestic
        result=acquire_domestic(company_raw,symbol=symbol,available_by=available,client=retained,
            cover=retained.get(url),metadata={'cik':str(cik).zfill(10),'accession':accession,
                'filed':filed,'report_date':report,'form':form,'cover_url':url})
    else:
        result = parse(retained.get(url),cik=cik,accession=accession,filed=filed,report_date=report,form=form,url=url,basis=native_basis)
    from app.services.sec_revenue_concept_parity import PROFILES as reviewed_revenue_profiles
    if native_basis is None and form in FORMS and symbol not in reviewed_revenue_profiles:
        from app.services import sec_revenue_series
        from app.clients.direct_sources import DirectSourceError
        try:
            if any(p.get('tag') in {sec_revenue_series.TOTAL,sec_revenue_series.CONTRACT}
                   for p in result['evidence'].get('nil_facts', [])):
                raise ValueError('revenue_series_nil_revenue')
            selection = sec_revenue_series.acquire(payload,company,cik=cik,available_by=available,
                client=retained, originals={url:result})
            if selection is not None:
                result['evidence']['revenue_series_selection'] = selection
        except (ValueError, DirectSourceError) as exc:
            # Keep independently valid inline metrics; a failed total-revenue
            # proof never authorizes the alternate series or a partial splice.
            result['evidence']['revenue_series_hold'] = type(exc).__name__+':'+str(exc)
    if native_basis is None and form in FORMS:
        from app.services import sec_rental_revenue
        from app.clients.direct_sources import DirectSourceError
        try:
            selection = sec_rental_revenue.acquire(payload, company, cik=cik, available_by=available,
                client=retained, originals={url: result})
            if selection is not None:
                result['evidence']['rental_revenue_selection'] = selection
        except (ValueError, DirectSourceError) as exc:
            result['evidence']['rental_revenue_hold'] = type(exc).__name__+':'+str(exc)
    if native_basis is None and form in FORMS:
        from app.services import sec_collaboration_revenue
        from app.clients.direct_sources import DirectSourceError
        try:
            selection = sec_collaboration_revenue.acquire(payload, company, cik=cik, available_by=available,
                client=retained, originals={url: result})
            if selection is not None:
                result['evidence']['collaboration_revenue_selection'] = selection
        except (ValueError, DirectSourceError) as exc:
            result['evidence']['collaboration_revenue_hold'] = type(exc).__name__+':'+str(exc)
    return result


def merge(payload, supplement, *, available_by):
    if supplement is None or supplement.get('debt_precision_only') or supplement.get('operating_history_only') or supplement.get('primary_income_only') or supplement.get('revenue_periods_only') or supplement.get('common_equity_only') or supplement.get('domestic_revenue_zeros_only') or supplement.get('primary_equity_only'):
        return payload
    from app.services.sec_primary_revenue_zero import validate as validate_zeros
    try:
        validate_zeros(supplement)
    except ValueError as exc:
        raise InlineFactsError(str(exc)) from exc
    evidence = supplement['evidence']
    if str(payload.get('cik','')).zfill(10) != evidence['cik'] or evidence['filed'] > str(available_by):
        raise InlineFactsError('supplement_identity_or_availability')
    merged = deepcopy(payload)
    gaap = merged.setdefault('facts',{}).setdefault(evidence.get('namespace', 'us-gaap'),{})
    # A later explicit nil withdraws an older value for that exact concept and
    # period. It must not be resurrected from companyfacts during the merge.
    for missing in evidence.get('nil_facts', []):
        units = gaap.get(missing['tag'], {}).get('units', {})
        rows = units.get(missing['unit'], [])
        retained = []
        for row in rows:
            same = row.get('start') == missing['start'] and row.get('end') == missing['end']
            if same and row.get('accn') == evidence['accession'] and row.get('val') is not None:
                raise InlineFactsError('nil_companyfacts_conflict')
            if not same or row.get('filed', '') > evidence['filed']:
                retained.append(row)
        if missing['unit'] in units:
            units[missing['unit']] = retained
    for tag, content in supplement['facts'].items():
        for unit, facts in content['units'].items():
            gaap.setdefault(tag,{'units':{}})['units'].setdefault(unit,[]).extend(facts)
    return merged


def annotate(records, supplement, *, metrics=None, expected_cik=None, available_by=None):
    if supplement is None or supplement.get('operating_history_only') or supplement.get('primary_income_only') or supplement.get('revenue_periods_only') or supplement.get('common_equity_only') or supplement.get('domestic_revenue_zeros_only') or supplement.get('primary_equity_only'):
        return records
    from app.services import sec_fundamentals as sec
    if supplement.get('debt_precision_only'):
        evidence = supplement['evidence']
        if (expected_cik is None or evidence.get('cik') != str(expected_cik).zfill(10)
                or available_by is None or sec._day(evidence.get('filed')) is None
                or sec._day(evidence['filed']) > available_by):
            return records
        from app.services.sec_debt_precision import annotate as debt_precision
        debt_precision(records, supplement)
        from app.services.sec_lease_debt_evidence import annotate as disjoint_leases
        return disjoint_leases(records, supplement)
    metrics = metrics or {name:(tags,'USD') for name,tags in sec.TAGS.items()}
    for name, series in records.items():
        # A held optional fact must not fall back to an older companyfacts value
        # for the same period or be resurrected by continuity supplementation.
        tags, unit = metrics.get(name, ((), None))
        for hold in supplement['evidence'].get('auxiliary_holds', []):
            if hold['tag'] not in tags or hold['unit'] != unit:
                continue
            period = (sec._day(hold['start']), sec._day(hold['end']))
            fact = series.get(period)
            if fact is None or fact['filed'] <= supplement['evidence']['filed']:
                series[period] = None
        for missing in supplement['evidence'].get('nil_facts', []):
            if missing['tag'] not in tags or missing['unit'] != unit:
                continue
            period = (sec._day(missing['start']), sec._day(missing['end']))
            fact = series.get(period)
            if fact and fact['tag'] == missing['tag'] and fact['filed'] <= supplement['evidence']['filed']:
                series[period] = None
        for fact in series.values():
            if fact and fact['accession'] == supplement['evidence']['accession']:
                proof=supplement['provenance'].get((fact['tag'],fact['unit'],fact['start'],fact['end']))
                if proof:
                    fact.update({k:v for k,v in proof.items() if k != 'reported_precision'})
    from app.services.sec_debt_precision import annotate as debt_precision
    debt_precision(records, supplement)
    return records
