"""Dated SEC 13(f) class evidence for otherwise complete historical references.

These lists establish security class, not a ticker or trading availability.
The caller still needs its independent, date-bound US listing identity.
"""
from datetime import datetime
from functools import lru_cache
import gzip
import hashlib
import json
from pathlib import Path
import re

VERSION = 'sec_quarter_ordinary_class_v1'
ROOT = Path(__file__).resolve().parents[1] / 'data/sec_13f_classes'
LISTS = {
    '2026-06-30': ('13flist2026q2-txt.txt', '42e524a7d6901bdba97d517441452453b3630466f614a6fe9d9b282b200e0849',
                   '2026-12-01T04:39:52.543090+00:00', 25333),
    '2026-09-30': ('13flist2026q3.txt', 'bf6d2cd21d238ba21ebef7a18824e71f40b269fa5961767dc0721513de213179',
                   '2026-12-01T04:39:50.990984+00:00', 25789),
}
# An explicit ordinary/common designation is required. Bare SHS or CL A,
# depositary shares, units, rights, preferred shares and debt remain held.
ORDINARY = frozenset({
    'COM', 'COM NEW', 'COMMON STOCK', 'COMMON SHARES', 'COM SHS',
    'COM CL A', 'COM CL B', 'COM CL C', 'COM SHS CL A', 'CL A COM',
    'ORD', 'ORD NEW', 'ORDINARY SHARE', 'ORDINARY SHARES', 'ORD SHS',
    'ORD SHS NEW', 'USD ORD SHS', 'ORD CL A', 'ORD CL B', 'CL A ORD',
    'CLASS A ORD', 'CLASS A ORD NEW', 'CLASS A ORDINARY', 'ORD CLASS A',
    'ORD SHS CL A', 'ORD SHS CL B', 'ORD SHS CL B NEW', 'ORD SHS CLASS A',
    'CL A ORD SHS', 'CL A ORD SHS NEW', 'CLASS A ORD SHS', 'ORD CL A SHS',
    'ORD SH CL A', 'CL A ORD SH', 'ORD USD CL A', 'USD CL A ORD SHS',
    'ORD SHS CL A USD',
})


@lru_cache(maxsize=2)
def _entries(period):
    filename, digest, _, expected_count = LISTS[period]
    with gzip.open(ROOT/(filename+'.gz'), 'rb') as source:
        raw = source.read(4_000_001)
    if len(raw)>4_000_000 or hashlib.sha256(raw).hexdigest()!=digest:
        raise ValueError('SEC quarter class original checksum mismatch')
    lines=raw.decode('ascii').splitlines()
    if len(lines)!=expected_count or any(len(line)!=80 for line in lines):
        raise ValueError('SEC quarter class record shape changed')
    entries={}
    for line in lines:
        cusip=line[:9]
        if not re.fullmatch(r'[A-Z0-9]{9}',cusip):
            raise ValueError('SEC quarter class identifier malformed')
        # Duplicate identifiers cannot authorize an ambiguous class.
        entries[cusip] = None if cusip in entries else line
    return entries


@lru_cache(maxsize=1)
def _qualified_identities():
    # This generated JSON manifest has a canonical LF encoding on all hosts;
    # the separate downloaded SEC originals retain exact byte hashes.
    raw=(ROOT/'qualified-identities.json').read_text(encoding='utf-8').encode('utf-8')
    if len(raw)>300_000 or hashlib.sha256(raw).hexdigest()!='3adb1ccddbb8e01c55f4ef126417b7e0c205c23321860d699cb0205209d428ed':
        raise ValueError('SEC quarter issuer qualification checksum mismatch')
    return json.loads(raw)


def ordinary_class(cusip, period, *, symbol, cik, exchange, observed_by):
    if period not in LISTS:
        return None
    filename,digest,observed,_=LISTS[period]
    if observed_by.tzinfo is None:
        raise ValueError('SEC quarter class observation requires timezone')
    if datetime.fromisoformat(observed)>observed_by:
        return None
    identities=_qualified_identities()
    issuer=identities['identities'].get(cusip+':'+period)
    if (issuer is None or (symbol,str(cik).zfill(10),exchange)!=(issuer['symbol'],issuer['cik'],issuer['exchange'])
            or datetime.fromisoformat(issuer['sec_directory_observed_at'])>observed_by):
        return None
    line=_entries(period).get(cusip)
    if line is None or line[67:70].strip() not in {'','*A*'}:
        return None
    description=' '.join(line[40:67].split())
    if description not in ORDINARY:
        return None
    return dict(methodology=VERSION,source_url='https://www.sec.gov/files/investment/'+filename,
        source_sha256=digest,observed_at=observed,report_period=period,cusip=cusip,
        issuer_name=line[10:40].strip(),security_description=description,
        list_status=line[67:70].strip(),record_sha256=hashlib.sha256(line.encode('ascii')).hexdigest(),
        symbol=symbol,cik=issuer['cik'],exchange=exchange,
        issuer_directory_url=identities['directory_source_url'],
        issuer_directory_payload_sha256=identities['directory_payload_sha256'],
        issuer_directory_observed_at=issuer['sec_directory_observed_at'])
