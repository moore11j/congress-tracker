"""Look for direct evidence of unchanged units across unusually large price changes."""
from collections import Counter,defaultdict
from pathlib import Path
import json,zlib,sqlite3,sys
def continuity(db,ids,docs,masks,medians):
    tests=[set()]
    for q in range(1,9):
        tests.append({k for k,b in medians[q].items() if k in medians[q-1] and
                      (3*b<2*medians[q-1][k] or 2*b>3*medians[q-1][k])})
    counters=defaultdict(Counter)
    for c in ids:
        old={}
        for q in range(9):
            now={}
            for a in docs[c,q]:
                now.update(json.loads(zlib.decompress(db.execute('select positions from reports where a=?',(a,)).fetchone()[0])))
            for k in tests[q].intersection(now,old).difference(masks.get(c,())):
                x,v=old[k];y,w=now[k];a=medians[q-1][k];b=medians[q][k]
                if min(x,y)<100 or not 4*x*a<=5_000_000*v<=6*x*a or not 4*y*b<=5_000_000*w<=6*y*b:continue
                t=counters[q,k]
                t['pairs']+=1
                t['equal']+=int(x==y)
                t['stable']+=int(9*x<=10*y<=11*x)
            old=now
    return {str(q):{k:dict(t) for (i,k),t in sorted(counters.items()) if i==q and
            t['pairs']>=25 and t['equal']>=10 and t['equal']*10>=t['pairs'] and
            2*t['stable']>t['pairs'] and k!='29476L107'} for q in range(1,9)}

if __name__=='__main__':
    h=Path(sys.argv[1]);read=lambda n:json.loads((h/n).read_bytes())
    db=sqlite3.connect((h/'raw.db').resolve().as_uri()+'?mode=ro&immutable=1',uri=True)
    membership=read('membership.json');sc=read('screen.json')
    result=continuity(db,sorted(membership),{(c,i):row for c,rows in membership.items() for i,row in enumerate(rows)},sc['excluded'],sc['medians'])
    print([len(v) for v in result.values()])
    (h/'continuity.json').write_text(json.dumps(result,sort_keys=True))
