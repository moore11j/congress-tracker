import json
import os
from pathlib import Path
import sys
import uuid
import pytest
from sqlalchemy import create_engine, text
from app.jobs import migrate_institutional_holder_indexes as migration


def row(table, **changes):
    return dict(valid=True,ready=True,bytes=1,
        definition=f"CREATE INDEX {migration.index_name(table)} ON {migration.SCHEMA}.{table} USING btree (ltrim(cik, '0'::text), report_year, report_quarter)",**changes)


@pytest.mark.parametrize('change',[{'valid':False},{'ready':False},{'definition':'wrong'}])
def test_partial_invalid_build_is_not_silently_recreated(monkeypatch,change):
    def inspect(conn,table):
        return {**row(table),**change} if table==migration.TABLES[1] else None
    monkeypatch.setattr(migration,'inspect_index',inspect)
    with pytest.raises(ValueError,match='inspect before retrying'):
        migration.create_indexes(object())


def test_completed_indexes_reuse_without_ddl(monkeypatch):
    monkeypatch.setattr(migration,'inspect_index',lambda conn,table:row(table))
    class Connection:
        def execute(self,sql):assert str(sql).startswith('SET ')
        def exec_driver_sql(self,sql):pytest.fail('Repeated DDL')
    result=migration.create_indexes(Connection())
    assert len(result)==3 and not any(r['created'] for r in result)


def test_indexes_preserve_padded_identity_and_remove_quarter_scan():
    engine=create_engine('sqlite://')
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE positions(id INTEGER PRIMARY KEY,cik TEXT,report_year INTEGER,report_quarter INTEGER)')
        conn.execute(text('INSERT INTO positions(cik,report_year,report_quarter) VALUES (:c,2026,2)'),
                     [{'c':str(900000+n)} for n in range(1000)]+[{'c':v} for v in ('123','0000123','000000123')])
        query="SELECT id,cik FROM positions WHERE ltrim(cik,'0')='123' AND report_year=2026 AND report_quarter=2 ORDER BY id"
        before=conn.exec_driver_sql(query).all()
        conn.exec_driver_sql("CREATE INDEX holders ON positions(ltrim(cik,'0'),report_year,report_quarter)")
        assert conn.exec_driver_sql(query).all()==before and len(before)==3
        assert 'USING INDEX holders' in str(conn.exec_driver_sql('EXPLAIN QUERY PLAN '+query).all())


def test_index_job_is_serialized_and_protected_from_release(tmp_path):
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
    import scheduled_jobs as jobs
    key='maintenance-institutional-holder-indexes-v1'
    manifest={**jobs.MANUAL_JOBS,'other':dict(lane='data',command='other')}
    assert manifest[key]['lane']=='data'
    assert manifest[key]['command'] in jobs.RELEASE_PROTECTED_COMMANDS
    with jobs.database(tmp_path/'queue') as db:
        jobs.enqueue(db,key,manifest[key],now=1)
        job=jobs.claim(db,'data',manifest,now=2)
        assert job['key']==key
        assert jobs.reserve_release(db,'867-1',manifest,now=3)['status']=='blocked'
        jobs.enqueue(db,'other',manifest['other'],now=3)
        assert jobs.claim(db,'data',manifest,now=4) is None


def test_apply_requires_serialized_worker(monkeypatch):
    monkeypatch.setattr(sys,'argv',['migration','--apply'])
    monkeypatch.setattr(migration,'engine',type('Engine',(),{'dialect':type('Dialect',(),{'name':'postgresql'})()})())
    monkeypatch.delenv('WALNUT_JOB_TOKEN',raising=False)
    with pytest.raises(ValueError,match='serialized'):migration.main()


@pytest.mark.skipif(not os.getenv('INSTITUTIONAL_TEST_POSTGRES_URL'),reason='isolated PostgreSQL required')
def test_actual_concurrent_build_catalog_plan_and_reuse(monkeypatch):
    engine=create_engine(os.environ['INSTITUTIONAL_TEST_POSTGRES_URL'])
    schema='holder_index_test_'+uuid.uuid4().hex[:12]
    monkeypatch.setattr(migration,'SCHEMA',schema)
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as conn:
        conn.exec_driver_sql('CREATE SCHEMA '+schema)
        try:
            for table in migration.TABLES:
                conn.exec_driver_sql(f'CREATE TABLE {schema}.{table}(id INTEGER,cik VARCHAR,report_year INTEGER,report_quarter INTEGER)')
                conn.exec_driver_sql(f"INSERT INTO {schema}.{table} SELECT n,n::text,2026,2 FROM generate_series(1,10000) n")
                conn.exec_driver_sql(f"INSERT INTO {schema}.{table} VALUES (10001,'0000000123',2026,2)")
                conn.exec_driver_sql(f'ANALYZE {schema}.{table}')
            result=migration.create_indexes(conn)
            assert len(result)==3 and all(r['created'] for r in result)
            for table in migration.TABLES:
                query=f"SELECT id FROM {schema}.{table} WHERE ltrim(cik,'0')='123' AND report_year=2026 AND report_quarter=2"
                assert sorted(r[0] for r in conn.exec_driver_sql(query))==[123,10001]
                plan=conn.exec_driver_sql('EXPLAIN (FORMAT JSON) '+query).scalar_one()
                assert migration.index_name(table) in json.dumps(plan)
            assert not any(r['created'] for r in migration.create_indexes(conn))
        finally:
            conn.exec_driver_sql('DROP SCHEMA '+schema+' CASCADE')
