"""Local, read-only SEC input. Group by accession before combining any amendments."""
import csv,io,zipfile,json,datetime,hashlib,sqlite3,collections,zlib,sys
from pathlib import Path
periods="30-SEP-2024 31-DEC-2024 31-MAR-2025 30-JUN-2025 30-SEP-2025 31-DEC-2025 31-MAR-2026 30-JUN-2026 30-SEP-2026".split()
def parts(z,name):
    member,=[s for s in z.namelist() if s.split('/')[-1].lower()==name+'.tsv']
    return z.open(member)
def index(z,name):
    with parts(z,name) as stream:
        records=list(csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig'),delimiter='\t',quoting=csv.QUOTE_NONE))
        result={r['ACCESSION_NUMBER']:r for r in records}
        assert len(records)==len(result)
        return result
def extract(f,db):
    with f.open('rb') as stream:
        sha=hashlib.file_digest(stream,'sha256').hexdigest()
    if db.execute('select 1 from files where sha=?',(sha,)).fetchone():return
    with zipfile.ZipFile(f) as z:
        co=index(z,'coverpage');sm=index(z,'summarypage')
        meta={};data={};names={}
        for a,s in index(z,'submission').items():
            if s['SUBMISSIONTYPE'] not in ('13F-HR','13F-HR/A') or s['PERIODOFREPORT'] not in periods:continue
            c=co[a];m=sm.get(a,{})
            assert c['REPORTCALENDARORQUARTER']==s['PERIODOFREPORT']
            day=datetime.datetime.strptime(s['FILING_DATE'],'%d-%b-%Y').date().isoformat()
            if day>'2026-11-30':continue
            meta[a.encode()]=[a,periods.index(s['PERIODOFREPORT']),s['CIK'].zfill(10),day,s['SUBMISSIONTYPE'],c['AMENDMENTTYPE'],int(c['AMENDMENTNO'] or 0),m.get('ISCONFIDENTIALOMITTED'),int(m.get('TABLEENTRYTOTAL') or 0),int(m.get('TABLEVALUETOTAL') or 0),0,0,0]
            data[a]={}
        with parts(z,'infotable') as stream:
            assert next(stream).split(b'\t')[4:10]==[b'CUSIP',b'FIGI',b'VALUE',b'SSHPRNAMT',b'SSHPRNAMTTYPE',b'PUTCALL']
            for line in stream:
                r=meta.get(line[:20])
                if r is None:continue
                b=line.split(b'\t',10);qty=int(b[7]);v=int(b[6]);r[10]+=1;r[11]+=v
                if b[8]!=b'SH' or b[9]:continue
                k=b[4].strip().upper()
                if not qty and not v:continue
                if len(k)!=9 or k==b'000000000' or not k.isalnum() or qty<=0 or v<=0:
                    r[12]+=1;continue
                k=k.decode()
                if r[1]==8 and k not in names:names[k]=b[2].decode('utf8','replace').strip()
                d=data[r[0]]
                old=d.get(k)
                d[k]=(qty+old[0],v+old[1]) if old else (qty,v)
        for r in meta.values():
            db.execute('insert into reports values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(*r,zlib.compress(json.dumps(data[r[0]],separators=(',',':')).encode(),1)))
        db.executemany('insert or ignore into names values(?,?)',names.items())
        db.execute('insert into files values(?,?)',(f.name,sha));db.commit()
        print(f.name,len(data),sum(r[10] for r in meta.values()),flush=True)
def run(paths,cache):
    assert __debug__ and len(paths)==9
    with sqlite3.connect(cache) as db:
        db.executescript("""create table if not exists reports(a text primary key,q integer,c text,day text,kind text,am text,num integer,conf text,n integer,v integer,lines integer,total integer,bad integer,positions blob);
        create table if not exists names(k text primary key,name text);
        create table if not exists files(f text primary key,sha text unique);""")
        for f in paths:extract(f,db)
        assert db.execute('select count(*) from files').fetchone()==(9,)
if __name__=='__main__':run([Path(s) for s in sys.argv[2:]],sys.argv[1])
