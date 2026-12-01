"""Complete current filing preserves issuer scope while admitting .56 EPS."""
from datetime import datetime, timezone
from pathlib import Path
import gzip, hashlib, json, socket
import pytest
from app.services import sec_inline_financials as inline, sec_fundamentals as sec


def test_wmb_complete_original_projects_current_parent_financials(monkeypatch):
    root=Path(__file__).parent/'fixtures/sec_untransformed_decimal'
    manifest=json.loads((root/'sources.json').read_text())
    raw={name:gzip.decompress((root/m['file']).read_bytes()) for name,m in manifest.items()}
    for name,m in manifest.items():
        assert len(raw[name])==m['bytes'] and hashlib.sha256(raw[name]).hexdigest()==m['sha256']
    monkeypatch.setattr(socket.socket,'connect',lambda *a,**k:pytest.fail('Unexpected network'))
    calls=[]
    class Client:
        def get(self,url):
            calls.append(url)
            assert url==manifest['filing']['url']
            return raw['filing']
    now=datetime(2026,12,1,tzinfo=timezone.utc)
    supplement=inline.acquire(raw['facts'],raw['company'],symbol='WMB',cik='0000107263',observed_at=now,client=Client(),include_debt_precision=True)
    assert calls==[manifest['filing']['url']]
    eps=supplement['facts']['EarningsPerShareDiluted']['units']['USD/shares']
    assert {r['val'] for r in eps if r.get('start')=='2026-07-01' and r['end']=='2026-09-30'}=={.56}
    assert all(p['source_cik']=='0000107263' for p in supplement['provenance'].values())
    result=sec.project_fundamentals(raw['facts'],raw['company'],symbol='WMB',cik='0000107263',observed_at=now,filing_supplement=supplement)
    assert result['period_date'].isoformat()=='2026-09-30'
    expected=dict(operating_margin=37.48400511836213,net_margin=25.0,revenue_growth=8.777729447585898,
        operating_margin_expansion=3.1995336090102313,current_ratio=.7483789340502925,roe=22.128623509007895,
        free_cash_flow=-1577000000.0,fcf_margin=-12.611964171465132,fcf_growth=-185.98691384950928)
    assert {k:result[k] for k in expected}==pytest.approx(expected)
