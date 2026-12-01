from pathlib import Path
from datetime import date, datetime, timezone
import copy
import gzip
import hashlib
import json
import pytest
from lxml import html
from app.services import sec_tabular_financials as tab
from app.services import sec_tabular_reporting as reporting
from app.services.sec_named_interim_sections import qualify, extend

ROOT = Path(__file__).parent/'fixtures/sec_named_interim_sections'
MANIFEST = json.loads((ROOT/'manifest.json').read_bytes())['originals']
ORIGINALS = {u: gzip.decompress((ROOT/m['file']).read_bytes()) for u,m in MANIFEST.items()}
COMPANY_RAW = next(v for u,v in ORIGINALS.items() if '/submissions/' in u)
FACTS = next(v for u,v in ORIGINALS.items() if '/companyfacts/' in u)
COMPANY = json.loads(COMPANY_RAW)
URL = next(u for u,v in ORIGINALS.items() if '/Archives/' in u and len(v)>500_000)
COVER = next(u for u,v in ORIGINALS.items() if '/Archives/' in u and len(v)<500_000)
RAW = ORIGINALS[URL]
ARGS = dict(source_url=URL, company_raw=COMPANY_RAW, cover_raw=ORIGINALS[COVER],
            cover_url=COVER, symbol='ALC', cik='0001167379', available_by=date(2026,11,30))


def changed(old,new):
    tree=html.fromstring(RAW)
    count=0
    for node in tree.xpath('//*[self::p or self::div or self::td or self::th]'
                           '[not(.//p)][not(.//div)][not(.//table)]'):
        text=tab.visible_text(node)
        if old in text:
            for child in list(node):node.remove(child)
            node.text=text.replace(old,new);count+=1
    assert count
    return html.tostring(tree)


def test_complete_originals_and_all_28_column_bound_values():
    for url,raw in ORIGINALS.items():
        assert len(raw)==MANIFEST[url]['bytes']
        assert hashlib.sha256(raw).hexdigest()==MANIFEST[url]['sha256']
    result=qualify(RAW,COMPANY,date(2026,11,10))
    expected={}
    for start,end,values in [
        ('2026-07-01','2026-09-30',[2737,1622,381,260]),
        ('2025-07-01','2025-09-30',[2614,1458,332,237]),
        ('2026-01-01','2026-09-30',[8266,4822,684,449]),
        ('2025-01-01','2025-09-30',[7683,4229,1047,763])]:
        for metric,value in zip(('revenue','gross_profit','operating_income','consolidated_income'),values):
            expected[metric,start,end]=value*1_000_000
    for end,values in [('2026-09-30',[6974,2794,31368,9634,21734]),
                       ('2025-12-31',[6449,3049,31555,9520,22035])]:
        for metric,value in zip(('current_assets','current_liabilities','total_assets','total_liabilities','total_equity'),values):
            expected[metric,None,end]=value*1_000_000
    expected['operating_cash_flow','2026-01-01','2026-09-30']=1689_000_000
    expected['operating_cash_flow','2025-01-01','2025-09-30']=1613_000_000
    assert {(f['metric'],f['start'],f['end']):f['value'] for f in result['facts']}==expected
    assert {f['currency'] for f in result['facts']}=={'USD'}
    assert not {'parent_income','eps','ebitda','net_debt'} & {f['metric'] for f in result['facts']}


@pytest.mark.parametrize('old,new',[
    ('FINANCIAL STATEMENTS OF ALCON INC.','FINANCIAL STATEMENTS OF OTHER INC.'),
    ('NOTES TO CONDENSED','OTHER NOTES CONDENSED'),
    ('Statements for Alcon Inc.','Statements for Another Inc.'),
    ('Alcon uses the US Dollar as its reporting currency','Alcon uses an unspecified reporting currency'),
    ('Consolidated Balance Sheet (unaudited)','Subsidiary Consolidated Balance Sheet (unaudited)'),
    ('($ millions)','($ thousands)'),
    ('Net sales and other revenues','Adjusted net sales and other revenues'),
    ('2,737','2,738'),
    ('September 30, 2026','December 31, 2026'),
])
def test_identity_currency_scale_total_and_period_mutations_fail(old,new):
    with pytest.raises(ValueError):qualify(changed(old,new),COMPANY,date(2026,11,10))


def test_unknown_intervening_owner_and_quoted_source_fail():
    tree=html.fromstring(RAW)
    title=next(n for n in tree.xpath('//div') if tab.visible_text(n)=='Consolidated Income Statement (unaudited)')
    extra=html.Element('div');extra.text='Other Subsidiary Inc.';title.addnext(extra)
    with pytest.raises(ValueError,match='section_context'):qualify(html.tostring(tree),COMPANY,date(2026,11,10))
    quoted=html.Element('blockquote');quoted.append(html.fromstring(RAW))
    with pytest.raises(ValueError):qualify(html.tostring(quoted),COMPANY,date(2026,11,10))


def test_existing_facts_conflicts_and_unrelated_holds_preserved():
    for prior in ({'facts':[{'metric':'revenue','value':42}]}, {'facts':[],'conflicts':[{}]}):
        assert extend(prior,RAW,COMPANY_RAW) is prior
    prior=dict(facts=[],conflicts=[],holds=[dict(table=8,reason='column_currency_conflict')],source=dict(filed='2026-11-10'))
    assert extend(prior,RAW,COMPANY_RAW) is prior


def test_complete_source_normalization_preserves_parent_income_hold():
    result=reporting.normalize(RAW,**ARGS,basis_facts_raw=FACTS)
    assert result['evidence']['current_period']=='2026-09-30'
    assert result['evidence']['currency']=='USD'
    assert result['evidence']['accounting_basis']=='IFRS'
    assert not result['records']['net_income'] and not result['records']['equity']
    assert len(result['records']['revenue'])==4
    assert result['evidence']['source']['named_interim_section']['excluded_note_holds']


def test_revenue_subtotal_is_not_selected_and_notes_do_not_supply_primary_values():
    result=tab.extract(RAW,**ARGS)
    revenue=[f for f in result['facts'] if f['metric']=='revenue' and f['start']=='2026-07-01']
    assert len(revenue)==1 and revenue[0]['value']==2737_000_000
    assert {t['table'] for t in result['tables']}=={6,8,11}


def test_discovery_to_source_bound_core_uses_interim_report_without_new_sources():
    from app.services import sec_financial_discovery as discovery, sec_financial_discovery_reader as reader
    now=datetime(2026,12,1,4,23,33,tzinfo=timezone.utc)
    kw=dict(symbol='ALC',cik='0001167379',available_by=date(2026,11,29),observed_at=now)
    state=discovery.inspect(COMPANY_RAW,**kw)['state']
    candidate=next(c for c in discovery._inventory(COMPANY_RAW,symbol='ALC',cik=kw['cik'],
                   available_by=kw['available_by']) if c['cover_url']==COVER)
    key=discovery._fingerprint(candidate)
    state['receipts'][key]=discovery._observe(ORIGINALS[COVER],candidate,now)
    used=[]
    class Client:
        def get(self,url):
            used.append(url)
            return ORIGINALS[url]
    result=reader.inspect_candidate(COMPANY_RAW,FACTS,checkpoint=state,
        accession=candidate['accession'],client=Client(),annual_rollover=True,**kw)
    receipt=result['receipt']
    assert receipt['status']=='qualified' and receipt['current_period']=='2026-09-30'
    assert set(used)=={COVER,URL}
    assert reader.validate_receipt(receipt,state['receipts'][key],now=now)==receipt
    core=reporting.core(FACTS,COMPANY_RAW,symbol='ALC',cik=kw['cik'],observed_at=now,supplement=result['supplement'])
    assert core['current_ratio']==6974/2794
    assert not any(core.get(k) is not None for k in ('net_margin','roe','net_debt_to_ebitda'))
    panel=reporting.panel(FACTS,COMPANY_RAW,symbol='ALC',cik=kw['cik'],observed_at=now,supplement=result['supplement'])
    assert [row['revenue'] for row in panel['quarterly']]==[2614_000_000,2737_000_000]
    assert all(row['netIncome'] is None for row in panel['quarterly'])


def test_section_grammar_is_not_keyed_to_alcon():
    raw=changed('Alcon','Example')
    tree=html.fromstring(raw)
    for node in tree.xpath('//*[self::p or self::div][not(.//p)][not(.//div)][not(.//table)]'):
        value=tab.visible_text(node)
        if 'ALCON' in value:
            for child in list(node):node.remove(child)
            node.text=value.replace('ALCON','EXAMPLE')
    result=qualify(html.tostring(tree),{**COMPANY,'name':'EXAMPLE INC'},date(2026,11,10))
    assert len(result['facts'])==28
