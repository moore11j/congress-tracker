"""Attribute previously withheld June 2026 changes. Offline inputs only, all effects in cents."""
import json
import statistics
from collections import Counter
from pathlib import Path
from build import bridge

# Prior units times the factor give post-split units. Never multiply a filed dollar value.
SPLITS = {
    '482480100': 10, '922908736': 6, '922908629': 4, '92204A702': 8, '921910816': 5,
    '921932505': 6, '464287614': 4, '09857L108': 25, '739128106': 3, '146869102': 5,
    '74348A467': 2, '003260106': 10,
}
EVENTS = {'438516106':'Honeywell', '438516205':'Honeywell', '43849R105':'Honeywell',
          '26614N102':'DuPont', '26614N201':'DuPont', '84615Q103':'SpaceX IPO'}


def evidence(rows, e, factor, k):
    a,b=e['medians']
    if not a or not b:
        return None
    # Trustee of record can change while beneficial ownership stays the same.
    # A median alone cannot establish that share units have not changed.
    support = [(x*factor,y) for _,x,v,y,w,_ in rows if min(x,y)>=100
               and close(x,v,a) and close(y,w,b)]
    if len(support)<25 or sum(x==y for x,y in support)<10:
        return None
    central=statistics.median(y/x for x,y in support)
    if not 0.95<=central<=1.05:
        return None
    if factor>1:
        return 'issuer_split'
    independent=e['independent']
    if independent['pairs']<25 or not 0.95<=independent['median']<=1.05:
        return None
    if not all(p.get('support',0)>=20 and p['support']*4>=3*p['votes'] for p in e['peers']):
        return None
    old,new=e['closes']
    if old and new:
        # CRWD's 4:1 distribution was AFTER June 30. Normalize the historical
        # quote series only, retaining identical filed units on both sides.
        quote_factor=4 if k=='22788C105' else 1
        if abs(old*quote_factor-a)<=10000*quote_factor and abs(new*quote_factor-b)<=10000*quote_factor and independent['unchanged']>=3:
            return 'two_closes'
        return None
    # Independent price votes and direct quantity evidence. No inferred split.
    if not all(p.get('support',0)>=50 for p in e['peers']):
        return None
    if independent['unchanged']>=10 and 0.97<=central<=1.03:
        return 'peer_prices'
    return None


def close(n,v,rate):
    return not n or (rate and abs(v*1_000_000-n*rate)<=max(510000,n*rate//100))


def explain(held, observed, base):
    result=Counter();groups={};securities={}
    def add(key, k, c, x,v,y,w,qty=0,price=0):
        signed=(w-v)*100
        for d in (groups.setdefault(key,Counter()),securities.setdefault((key,k),Counter())):
            d['net']+=signed
            d['positive' if signed>=0 else 'negative']+=signed
            d['count']+=1
            d['quantity']+=qty
            d['price']+=price
    for k,rows in sorted(held.items()):
        factor=SPLITS.get(k,1)
        kind=evidence(rows,observed[k],factor,k) if rows[0][-1]=='jump' else None
        first=not any(r[1] for r in rows)
        last=not any(r[3] for r in rows)
        a,b=observed[k]['medians']
        for c,x,v,y,w,gate in rows:
            signed=(w-v)*100
            if gate=='legacy':
                assert k=='438516106'
                qty,price=bridge(x,v,y,w)
                result['original_quantity']+=qty
                result['original_price']+=price
                result['legacy']+=signed
                result['legacy_count']+=1
                result['remove_up' if y>x else 'remove_down' if y<x else 'remove_flat']+=1
            else:
                result['old']+=signed
                result['old_count']+=1
            if k in EVENTS:
                add(EVENTS[k],k,c,x,v,y,w)
                result['boundary']+=signed
            elif gate=='thin' and (first or last):
                # All legs for a thin security were withheld, so absence here is cohort-wide.
                add('first_seen' if first else 'last_seen',k,c,x,v,y,w)
                result['boundary']+=signed
            elif kind and close(x,v,a) and close(y,w,b):
                qty,price=bridge(x*factor,v,y,w)
                assert qty+price==signed
                add(kind,k,c,x,v,y,w,qty,price)
                result['quantity']+=qty
                result['price']+=price
                result['up' if y>x*factor else 'down' if y<x*factor else 'flat']+=1
            elif not x or not y:
                # One observable endpoint, so a price change cannot be measured.
                # Preserve the exact balance separately from supported directional changes.
                add('unpaired_start' if not x else 'unpaired_end',k,c,x,v,y,w)
                result['boundary']+=signed
            elif x==y and factor==1 and gate!='price' and a and b and close(x,v,a) and close(y,w,b):
                # With equal units the observed difference is all in reported unit value.
                add('same_units',k,c,x,v,y,w,0,signed)
                result['flat']+=1
                result['price']+=signed
            else:
                add('sparse' if gate=='thin' else 'valuation' if gate=='price' or kind else 'unit_break',k,c,x,v,y,w)
                result['remaining']+=signed
                result['remaining_count']+=1
    assert result['old']==base['unattributed'] and result['old_count']==base['held']
    assert result['old']+result['legacy']==sum(result[k] for k in ('quantity','price','boundary','remaining'))
    assert sum(g['net'] for g in groups.values())==result['old']+result['legacy']
    revised=dict(base)
    for direction in ('up','down','flat'):
        revised[direction]+=result[direction]-result['remove_'+direction]
    revised.update(quantity=base['quantity']+result['quantity']-result['original_quantity'],
                   price=base['price']+result['price']-result['original_price'],
                   boundary=result['boundary'],unattributed=result['remaining'],
                   held=base['held']+result['legacy_count']-sum(result[x] for x in ('up','down','flat')))
    assert revised['quantity']+revised['price']+revised['boundary']+revised['unattributed']==base['change']*100
    assert sum(revised[k]for k in ('up','down','flat','held'))==base['positions']+base['exited']
    return revised,dict(original=base,totals=result,groups=groups),[dict(group=g,cusip=k,**v) for (g,k),v in securities.items()]


if __name__=='__main__':
    import sys
    assert __debug__
    root=Path(sys.argv[1])
    read=lambda n:json.loads((root/n).read_bytes())
    panel=read('original.json')
    assert panel['version']=='sec-fixed-shares-v1' and panel['quarters'][6]['period']=='Q2 2026'
    panel['quarters'][6],panel['q2_review'],detail=explain(read('all.json'),read('observed.json'),panel['quarters'][6])
    panel['version']='sec-fixed-shares-v2'
    for f,data in [('panel.json',panel),('details.json',detail)]:
        (root/f).write_text(json.dumps(data,sort_keys=True,separators=(',',':'),allow_nan=False),encoding='utf8')
    print(panel['q2_review']['totals'])
    for k,g in panel['q2_review']['groups'].items():print(k,g['count'],round(g['net']/1e11,3))
