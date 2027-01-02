"""Local ephemeral PostgreSQL only. No pull, no external delivery."""
import os, subprocess, sys, secrets, time, json
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import psycopg
from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker
import pytest
from unittest.mock import patch
here=Path(__file__).resolve().parent
sys.path[:0]=[str(Path.cwd()),str(Path.cwd()/'tests')]
os.environ.update(DATABASE_URL="sqlite://",APP_ENV="test",EMAIL_DELIVERY_ENABLED="false",EMAIL_PROVIDER="log",
                  FMP_PROVIDER_DISABLED="1",COMBINED_SCHEDULER_ENABLED="false",FRONTEND_BASE_URL="https://app.example.test")
def docker(*args, env=None):
    return subprocess.check_output(["docker","--context","desktop-linux",*args],text=True,env=env,timeout=40).strip()
def check(url):
    from test_email_digests import Base,seed_default_email_templates,_user,_watchlist
    from test_alert_research import stock,run,Link,EmailDelivery
    from app.services import email_delivery
    engine=create_engine(url.replace("postgresql:","postgresql+psycopg:"))
    Base.metadata.create_all(engine,tables=[t for t in Base.metadata.sorted_tables if t.name!=Link.__tablename__])
    def ddl(kind):
        with psycopg.connect(url,autocommit=True) as conn:
            assert conn.info.host=="127.0.0.1" and conn.info.dbname=="watch_lab"
            conn.execute((here/f"watchlist_{kind}.sql").read_text())
    ddl("up")
    ddl("down_empty")
    assert not inspect(engine).has_table(Link.__tablename__)
    ddl("up")
    i=inspect(engine)
    assert {c['name'] for c in i.get_columns(Link.__tablename__)}==set(Link.__table__.columns.keys())
    assert {tuple(c["column_names"]) for c in i.get_unique_constraints(Link.__tablename__)}=={("member_hash",),("token_hash",)}
    assert i.get_foreign_keys(Link.__tablename__)[0]['options']['ondelete']=='CASCADE'
    Base.metadata.create_all(engine)
    Session=sessionmaker(bind=engine,autoflush=False)
    with Session() as db,pytest.MonkeyPatch.context() as m:
        seed_default_email_templates(db)
        u=_user(db,'local@example.test')
        w=_watchlist(db,u,alert_triggers=["price_volume"])
        a,b,c=[stock(u,w,s) for s in ("NVDA","MSFT","AAPL")]
        m.setenv("WALNUT_WATCHLIST_RESEARCH","1")
        m.setenv("EMAIL_ALERT_INTRADAY_ENABLED","1")
        m.setenv("EMAIL_PROVIDER","postmark")
        m.setenv("POSTMARK_SERVER_TOKEN","test-only")
        m.setenv("EMAIL_DELIVERY_ENABLED","true")
        calls=[]
        m.setattr(email_delivery,"_send_with_provider",lambda **kw:calls.append(kw) or 'simulated')
        run(db,[a,b],m)
        assert len(calls)==1 and db.query(Link).count()==2
        m.setenv("WALNUT_WATCHLIST_RESEARCH","0")
        run(db,[b,a,c],m)
        assert len(calls)==2 and db.query(Link).count()==2
        m.setenv("WALNUT_WATCHLIST_RESEARCH","1")
        run(db,[c,a,b],m)
        assert len(calls)==2
    try: ddl("down_empty")
    except psycopg.errors.RaiseException: pass
    else: raise AssertionError("unsafe rollback")
    barrier=Barrier(2)
    def claim(idx):
        with psycopg.connect(url) as conn:
            try:
                with conn.transaction():
                    pk=conn.execute("""insert into email_deliveries(to_email,from_email,category,subject,provider,idempotency_key)
                        values('race@example.test','lab@example.test','alerts','local','mock',%s) returning id""",(str(idx),)).fetchone()[0]
                    barrier.wait(5)
                    conn.execute("""insert into watchlist_research_links(delivery_id,member_hash,token_hash,symbol)
                                values(%s,'overlap',%s,'ABC')""",(pk,str(idx)))
                return 1
            except psycopg.errors.UniqueViolation: return 0
    with ThreadPoolExecutor(2) as pool: assert sum(pool.map(claim,[1,2]))==1
    with Session() as db:
        assert db.query(Link).count()==3 and db.query(EmailDelivery).count()==3
        db.query(EmailDelivery).filter_by(subject='local').delete()
        db.commit()
        assert db.query(Link).count()==2
    engine.dispose()
    print("PASS PostgreSQL 17: schema, empty down/up, mock group, disable, re-enable, nonempty rollback refused, competing multi-row transactions, FK cascade")
pw=secrets.token_hex(24)
name="walnut-watch-lab-"+secrets.token_hex(6)
cid=docker("run","--rm","-d","--pull=never","--name",name,"--cpus=1","--memory=640m","--tmpfs","/var/lib/postgresql/data:rw,size=400m",
           "-p","127.0.0.1::5432","-e","POSTGRES_PASSWORD","-e","POSTGRES_DB=watch_lab","postgres:17",env=dict(os.environ,POSTGRES_PASSWORD=pw))
try:
    assert len(cid)==64 and docker("inspect","-f","{{.Name}}",cid)=="/"+name
    addr=docker("port",cid,"5432/tcp")
    assert addr.startswith("127.0.0.1:") and addr.split(":")[1].isdigit()
    url="postgresql://postgres:"+pw+"@"+addr+"/watch_lab"
    for _ in range(30):
        try:
            with psycopg.connect(url,connect_timeout=2) as db:
                assert db.execute("show server_version_num").fetchone()[0].startswith("17")
            break
        except psycopg.OperationalError:time.sleep(1)
    else:raise RuntimeError("local startup failed")
    check(url)
finally:
    assert docker("rm","-f",cid)==cid
    print("Disposed temporary PostgreSQL container")
