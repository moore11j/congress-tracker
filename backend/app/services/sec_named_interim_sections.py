"""Named primary interim statements bounded by their explicit notes section.

Only an otherwise empty extraction can use this fallback. Printed column
geometry, accounting declaration, issuer and reporting currency stay mandatory.
"""
import copy
import json
import re
from datetime import date
from decimal import Decimal
from lxml import html

POLICY = 'named_interim_statement_section_v1'
RETRY_REASONS = {'table_reporting_currency_unproved', 'table_current_statement_alignment', 'table_exhibit_ambiguous'}


def reject(reason):
    raise ValueError(reason)


def qualify(raw, company, filed):
    from app.services import sec_tabular_financials as tab
    from app.services.sec_statement_currency import ALIASES
    from app.services.sec_statement_declarations import IFRS
    tree = html.fromstring(raw)
    if tree.xpath('//base'):
        reject('base_element')
    for node in tree.xpath('//script|//style|//template'):
        node.drop_tree()
    nodes = tree.xpath('//*[self::p or self::div or self::table]'
        '[not(ancestor::table)][not(ancestor::blockquote)]'
        '[self::table or (not(.//table) and not(.//p) and not(.//div))]')
    texts = [tab.visible_text(n) for n in nodes]
    name = company['name']
    heading = r'CONDENSED CONSOLIDATED INTERIM FINANCIAL STATEMENTS OF (.{1,140}?)'
    starts = [(i, m[1]) for i, t in enumerate(texts)
              if nodes[i].tag != 'table' and (m := re.fullmatch(heading, t, re.I))]
    ends = [(i, m[1]) for i, t in enumerate(texts)
            if nodes[i].tag != 'table' and (m := re.fullmatch(
                r'NOTES TO ' + heading + r' \(unaudited\)', t, re.I))]
    if len(starts) != 1 or len(ends) != 1:
        reject('section_boundaries')
    start, owner = starts[0]
    end, notes_owner = ends[0]
    if start >= end or any(tab.company_key(v) != tab.company_key(name)
                           for v in (owner, notes_owner)):
        reject('section_owner')
    text = ' '.join(t for n, t in zip(nodes, texts) if n.tag != 'table')
    pattern = (r'These Condensed Consolidated Interim Financial Statements for '
               r'(?P<issuer>.{1,120}?) \("the Company"\) and the subsidiaries it controls '
               r'\(collectively, "[^"]{1,80}"\) have been prepared in accordance with ' + IFRS + r'\b')
    declarations = list(re.finditer(pattern, text, re.I))
    if len(declarations) != 1 or tab.company_key(declarations[0]['issuer']) != tab.company_key(name):
        reject('named_accounting_declaration')
    if re.search(r'\b(?:not|never|if|hypothetical|unlike)\s+(?:\w+\s+){0,6}$',
                 text[max(0, declarations[0].start()-70):declarations[0].start()], re.I):
        reject('negated_accounting_declaration')
    currencies = []
    for block in texts:
        for code, alias in ALIASES.items():
            match = re.match(r'(?P<issuer>.{1,120}?) uses (?:the )?(?:' + alias +
                             r') as its reporting currency\b', block, re.I)
            if match and tab.company_key(match['issuer']) == tab.company_key(name):
                currencies.append(dict(currency=code, declaration=match.group(0)))
    if len({c['currency'] for c in currencies}) != 1:
        reject('named_reporting_currency')
    currency = currencies[0]['currency']
    # The printed bare dollar can only be expanded to an explicit dollar unit.
    if currency not in {'USD', 'CAD', 'AUD', 'HKD', 'SGD'}:
        reject('dollar_reporting_currency')
    tables = tree.xpath('//table')
    result = []
    excluded = []
    caption = None
    known = {
        'Consolidated Income Statement (unaudited)': 'Consolidated Statements of Income',
        'Consolidated Balance Sheet (unaudited)': 'Consolidated Balance Sheet',
        'Consolidated Statement of Cash Flows (unaudited)': 'Consolidated Statement of Cash Flows',
        'Consolidated Statement of Comprehensive Income (unaudited)': None,
        'Consolidated Statement of Changes in Equity (unaudited)': None,
    }
    for index in range(start+1, end):
        node, value = nodes[index], texts[index]
        if node.tag != 'table':
            if value in known:
                caption = value
            elif (not value or re.fullmatch(r'\d{1,3}', value)
                  or re.match(r'^\(\d{1,2}\)', value)
                  or value == 'The accompanying Notes form an integral part of the Condensed Consolidated Interim Financial Statements.'
                  or (caption == 'Consolidated Statement of Changes in Equity (unaudited)'
                      and re.fullmatch(r'(?:Three|Six|Nine|Twelve) months ended [A-Za-z]+ \d{1,2}, 20\d{2}', value))):
                continue
            else:
                reject('section_context')
            continue
        if not value:
            continue
        if caption not in known or node.xpath('.//table'):
            reject('unowned_section_table')
        table_index = tables.index(node)
        if known[caption] is None:
            excluded.append(dict(table=table_index, heading=caption))
            continue
        rows = tab.grid(node)
        scale_headers = [c['text'] for row in rows[:4] for c in row
                         if re.fullmatch(r'\(\$ millions(?: except earnings per share)?\)', c['text'])]
        if len(scale_headers) != 1:
            reject('section_scale')
        context = [name, known[caption], currency + ' in millions']
        parsed = tab.parse_table(node, issuer=name, filed=filed, _section_context=context)
        if not parsed or parsed['holds']:
            reject('section_table_values')
        # Net sales is a component here. Admit the explicitly printed total
        # only after independently reconciling both components in every column.
        if parsed['kind'] == 'income':
            labels = [r[0]['text'] if r else '' for r in rows]
            wanted = ['Net sales', 'Other revenues', 'Net sales and other revenues']
            if any(labels.count(label) != 1 for label in wanted):
                reject('section_revenue_components')
            indices = [labels.index(label) for label in wanted]
            if indices != list(range(indices[0], indices[0]+3)):
                reject('section_revenue_order')
            for column in parsed['columns']:
                amounts = [tab.amount(rows[i], column['column_start'], column['column_end'], 1_000_000) for i in indices]
                if None in amounts or Decimal(str(amounts[0]))+Decimal(str(amounts[1])) != Decimal(str(amounts[2])):
                    reject('section_revenue_reconciliation')
                parsed['observations'].append(dict(metric='revenue', value=amounts[2],
                    label=wanted[2], row=indices[2], **column))
        parsed['heading'] = [texts[start], caption, scale_headers[0]]
        result.append(dict(table=table_index, **parsed))
        caption = None  # Each numeric statement needs its own printed title.
    if {t['kind'] for t in result} != {'income', 'balance', 'cashflow'}:
        reject('section_statement_kinds')
    facts = []
    for table in result:
        for point in table['observations']:
            facts.append({k: point[k] for k in ('metric', 'start', 'end', 'months', 'currency', 'value')} |
                         {'occurrences': [dict(table=table['table'], **point)]})
    identities = [(f['metric'], f['start'], f['end'], f['currency']) for f in facts]
    if len(identities) != len(set(identities)):
        reject('section_duplicate_observations')
    return dict(facts=facts, tables=result, first_table=min(tables.index(n) for n in nodes[start:end] if n.tag == 'table'),
        notes_first_table=min((tables.index(n) for n in nodes[end:] if n.tag == 'table'), default=len(tables)),
        proof=dict(policy=POLICY, issuer=name, section_heading=texts[start], section_end=texts[end],
                   accounting_declaration=declarations[0].group(0), reporting_currency=currencies,
                   excluded_primary_tables=excluded))


def extend(prior, raw, company_raw):
    if prior['facts'] or prior['conflicts']:
        return prior
    try:
        candidate = qualify(raw, json.loads(company_raw), date.fromisoformat(prior['source']['filed']))
    except ValueError:
        return prior
    covered = {t['table'] for t in candidate['tables']} | {t['table'] for t in candidate['proof']['excluded_primary_tables']}
    for hold in prior['holds']:
        if hold['reason'] != 'table_issuer_unproved' or (
                hold['table'] not in covered and hold['table'] < candidate['notes_first_table']):
            return prior
    result = copy.deepcopy(prior)
    result.update(status='prepared', facts=candidate['facts'], tables=candidate['tables'], holds=[])
    result['source']['named_interim_section'] = candidate['proof'] | {
        'excluded_note_holds': [h for h in prior['holds'] if h['table'] >= candidate['notes_first_table']]}
    return result
