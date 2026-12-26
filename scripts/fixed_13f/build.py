"""Offline comparison. No app connection or writes to source records."""
import hashlib,json,sqlite3,zlib,statistics,sys
from collections import defaultdict, Counter
from pathlib import Path

def select(group):
    # Never add a prior full report to its replacement. Refuse ambiguous sequences.
    full=[r for r in group if (r['kind']=='13F-HR' and not r['am']) or
          (r['kind']=='13F-HR/A' and r['am']=='RESTATEMENT')]
    if not full or any(r not in full and (r['kind']!='13F-HR/A' or r['am']!='NEW HOLDINGS') for r in group):
        return []
    def rank(r):return (r['kind']=='13F-HR/A',r['day'],r['num'])
    base=max(full,key=rank)
    if sum(rank(r)==rank(base) for r in full)!=1:return []
    if any(r['day']>base['day'] for r in full):return []
    result=[base]
    for r in sorted((r for r in group if r['am']=='NEW HOLDINGS'),key=rank):
        if r['day']<base['day'] and base['am']=='RESTATEMENT' and r['num']<base['num']:continue
        if r['day']<base['day'] or r['num']<=result[-1]['num']:return []
        result.append(r)
    if any(r['conf'] not in ('N','') or not r['n'] or not r['v'] or
           (r['n'],r['v'])!=(r['lines'],r['total']) for r in result):return []
    return [r['a'] for r in result]

def merge(blocks):
    data={}
    for block in blocks:
        if data.keys() & block.keys():return None
        data.update(block)
    return data

def bridge(x,v,y,w):
    """USD inputs, effects in cents. Nearest cent, residual assigned to repricing."""
    if not x:return w*100,0
    if not y:return -v*100,0
    qty=((abs(y-x)*v*100+x//2)//x)*(1 if y>x else -1)
    return qty,(w-v)*100-qty

def fingerprint(x):
    return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def build(root):
    read=lambda f:json.loads((root/f).read_bytes())
    write=lambda f,x:(root/f).write_text(json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False),encoding='utf8')
    ref=read('refs.json')
    db=sqlite3.connect((root/'raw.db').resolve().as_uri()+'?mode=ro&immutable=1',uri=True)
    db.row_factory=sqlite3.Row
    sources=dict(db.execute('select f,sha from files'))
    assert len(sources)==9 and ref['inputs'].items()<=sources.items()
    groups=defaultdict(list)
    for r in db.execute('select a,q,c,day,kind,am,num,conf,n,v,lines,total,bad from reports'):
        groups[r['c'],r['q']].append(r)
    docs={i:select(rows) for i,rows in groups.items()}
    def load(c,q):
        return merge(json.loads(zlib.decompress(db.execute('select positions from reports where a=?',(a,)).fetchone()[0])) for a in docs[c,q])
    ps=[load('0002026053',i)['71531U102'] for i in (7,8)]
    assert ps==[[184289699,6055759509],[184289699,10309165762]]
    assert bridge(*ps[0],*ps[1])==(0,425340625300)
    ids=set.intersection(*({c for (c,i),keys in docs.items() if i==q and keys}for q in range(9)))-set(ref['holds'])
    masks=defaultdict(set)
    for c,k in read('invalid.json'):masks[c].add(k)
    ids={c for c in ids if '*' not in masks[c]}
    print('selected',len(ids),flush=True)
    def positions(c,q):
        p=load(c,q)
        if not p:return {}
        for k in masks[c]:p.pop(k,None)
        return p
    # A questionable observation excludes that manager/security across the whole window.
    # A peer median only screens outliers. Never substitute a peer's price.
    anomalies=[];empty=set();medians=[];eligible=[]
    for q in range(9):
        peers=defaultdict(list)
        for c in sorted(ids):
            p=positions(c,q)
            if not p:empty.add(c)
            for k,(n,v) in p.items():
                if n>=100:peers[k].append((v/n,c,n,v))
        tested=Counter();bad=Counter();rates={}
        for k,obs in peers.items():
            if len(obs)<10:continue
            mid=round(statistics.median(t[0] for t in obs)*1_000_000)
            rates[k]=mid
            for price,c,n,v in obs:
                tested[c]+=1
                if 5*abs(v*1_000_000-n*mid)>n*mid and max(v*1_000_000,n*mid)>=50_000_000_000:
                    anomalies.append([c,k,q,n,v,mid]);bad[c]+=1
        empty.update(c for c,count in bad.items() if count*2>=tested[c])
        medians.append(rates)
        eligible.append({k for k,p in rates.items() if q and k in medians[q-1] and 2*medians[q-1][k]<=3*p and 2*p<=3*medians[q-1][k] and (q,k)!=(8,"29476L107")})
        print('checked',q,len(peers),len(anomalies),flush=True)
    for c,k,*_ in anomalies:masks[c].add(k)
    ids=sorted(ids-empty)
    ids=[c for c in ids if not masks[c] or all(positions(c,q) for q in range(9))]
    assert ids
    write('screen.json',dict(excluded={c:sorted(masks[c]) for c in ids if masks[c]},medians=medians))
    from continuity import continuity
    stable=continuity(db,ids,docs,masks,medians)
    write('continuity.json',stable)
    for i in range(1,9):eligible[i].update(stable[str(i)])
    membership=fingerprint(ids)
    periods=['Q3 2024','Q4 2024','Q1 2025','Q2 2025','Q3 2025','Q4 2025','Q1 2026','Q2 2026','Q3 2026']
    levels=[0]*9;rows=[];sectors=[Counter() for _ in range(9)]
    totals=[Counter(up=0,down=0,flat=0,quantity=0,price=0,unattributed=0,held=0,entered=0,exited=0,positions=0) for _ in range(9)]
    stocks=defaultdict(lambda:[0]*8)
    for c in ids:
        old={}
        for q in range(9):
            now=positions(c,q);assert now
            t=totals[q];t['positions']+=len(now)
            for k,(_,v) in now.items():sectors[q][ref['sectors'].get(k,'Other or unclassified')]+=v
            if q:
                for k in old.keys()|now.keys():
                    x,v=old.get(k,(0,0));y,w=now.get(k,(0,0))
                    # Keep identifier changes, sparse evidence and large unit breaks out of direction.
                    comparable=k in eligible[q] and (not x or 5*abs(v*1_000_000-x*medians[q-1][k])<=x*medians[q-1][k]) and (not y or 5*abs(w*1_000_000-y*medians[q][k])<=y*medians[q][k])
                    qty,price=bridge(x,v,y,w) if comparable else (0,0)
                    residual=(w-v)*100-qty-price
                    t['unattributed']+=residual
                    t['held' if not comparable else 'up' if y>x else 'down' if x>y else 'flat']+=1
                    t['quantity']+=qty;t['price']+=price
                    if not x:t['entered']+=1
                    if not y:t['exited']+=1
                    if q==8:
                        a=stocks[k];a[0]+=(y-x if comparable else 0);a[6]+=residual;a[7]+=int(not comparable);a[1]+=qty;a[2]+=price;a[3]+=v;a[4]+=w;a[5]+=int(y>0)
            old=now
    for q,t in enumerate(totals):
        levels[q]=sum(sectors[q].values())
        if not q:continue
        assert t['quantity']+t['price']+t['unattributed']==(levels[q]-levels[q-1])*100
        assert t['positions']==totals[q-1]['positions']+t['entered']-t['exited']
        assert t['up']+t['down']+t['flat']+t['held']==t['positions']+t['exited']
        rows.append(dict(period=periods[q],managers=len(ids),membership=membership,value=levels[q],
            change=levels[q]-levels[q-1],sectors=sectors[q],**t))
    names=dict(db.execute('select k,name from names'))
    detail=[dict(cusip=k,symbol=ref['tickers'].get(k),issuer=names.get(k,k),shares=a,quantity=b,price=d,previous=v,value=w,holders=h,unattributed=u,held=z)
        for k,(a,b,d,v,w,h,u,z) in sorted(stocks.items())]
    assert sum(r['quantity'] for r in detail)==rows[-1]['quantity']
    assert sum(r['price'] for r in detail)==rows[-1]['price']
    assert all(r['quantity']+r['price']+r['unattributed']==100*(r['value']-r['previous']) for r in detail)
    panel=dict(version='sec-fixed-shares-v1',asOf='2026-11-30',membership=membership,managers=len(ids),
        baseline=dict(period=periods[0],value=levels[0],positions=totals[0]['positions']),quarters=rows,
        increases=sorted((r for r in detail if r['symbol'] and r['shares']>0 and r['quantity']>0),key=lambda r:-r['quantity'])[:10],
        decreases=sorted((r for r in detail if r['symbol'] and r['shares']<0 and r['quantity']<0),key=lambda r:r['quantity'])[:10],
        widely=sorted(detail,key=lambda r:(-r['holders'],-r['value']))[:10])
    write('panel.json',panel);write('securities.json',detail)
    write('membership.json',{c:[docs[c,q] for q in range(9)] for c in ids})
    write('proof.json',dict(inputs=sources,refs=fingerprint(ref),cohort=membership,managers=len(ids),
        masked=sum(len(masks[c])for c in ids),outliers=len(anomalies),supplements=sum(len(docs[c,q])-1 for c in ids for q in range(9)),
        restatements=sum(any(r['a']==docs[c,q][0] and r['am']=='RESTATEMENT' for r in groups[c,q])for c in ids for q in range(9)),
        pershing=ps,panel=fingerprint(panel)))
    print(len(ids),rows[-1]['up'],rows[-1]['down'],rows[-1]['change'],flush=True)
if __name__=='__main__':
    assert __debug__
    build(Path(sys.argv[1]))
