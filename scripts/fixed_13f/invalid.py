"""Mask an invalid CIK/security leg for the entire panel."""
from extract import *
def mask(files,cache,target):
    db=sqlite3.connect(cache)
    bad={a.encode():[c,n]for a,c,n in db.execute('select a,c,bad from reports where bad>0')}
    result=set()
    for f in files:
        with zipfile.ZipFile(f) as z,parts(z,'infotable') as stream:
            next(stream)
            for line in stream:
                if line[:20] not in bad:continue
                b=line.split(b'\t',10)
                if b[8]!=b'SH' or b[9]:continue
                n=int(b[7]);v=int(b[6]);k=b[4].strip().upper()
                if n==v==0:continue
                if len(k)!=9 or k==b'000000000' or not k.isalnum() or n<=0 or v<=0:
                    c=bad[b[0]][0];bad[b[0]][1]-=1
                    result.add((c,k.decode() if len(k)==9 and k.isalnum() and k!=b'000000000' else '*'))
    assert not any(n for c,n in bad.values())
    target.write_text(json.dumps(sorted(result)))
    print(len(result),sum(k=='*' for c,k in result))
if __name__=='__main__':mask([Path(s) for s in sys.argv[3:]],sys.argv[1],Path(sys.argv[2]))
