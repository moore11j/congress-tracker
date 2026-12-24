"""Build an independent disposable receiving database from archived records."""
from datetime import date
from itertools import islice
import json
import sys
from pathlib import Path
import shutil
import sqlite3

from sqlalchemy import text
from sqlalchemy.orm import Session
from app.db import Base
from app.models import InstitutionalHolder, InstitutionalActivityEvent, InstitutionalPositionChange, Event
from app.services import direct_13f_queue as queue, direct_13f_preparation as prep
from app.services.direct_13f_change_guard import provision
from app.services.feed_source_control import select_feed_source
from common import local, save, require, digest, BOUNDARY
from seed import SOURCES, references, originals


def related(engine):
    source = sqlite3.connect("file:/tmp/union.db?mode=ro&immutable=1",uri=True)
    try:
        with engine.begin() as db:
            for model,name,count in ((InstitutionalHolder,"holders",868),(Event,"events",48797),
                    (InstitutionalActivityEvent,"activity",316007),(InstitutionalPositionChange,"changes",601480)):
                cursor = source.execute("select record from records where table_name=?",(name,))
                table = model.__tablename__
                cols = list(model.__table__.columns.keys())
                seen = 0
                with db.connection.driver_connection.cursor() as cur:
                    while block := list(islice(cursor,10000)):
                        with cur.copy(f"COPY {table} ({','.join(cols)}) FROM STDIN") as sink:
                            for (data,) in block:
                                record = json.loads(data)
                                sink.write_row(tuple(record[k] for k in cols))
                                seen += 1
                require(seen==count,"Missing archived "+name)
                if "id" in cols:
                    db.execute(text(f"select setval(pg_get_serial_sequence('{table}','id'),max(id)) from {table}"))
                print("Loaded",name,count)
    finally:
        source.close()


def main():
    engine = local(shadow=True)
    for name, sha in SOURCES.items():
        dest = Path("/tmp"+name)
        with open(name,"rb") as src, dest.open("xb") as writer:
            shutil.copyfileobj(src,writer,length=4*1024*1024)
        require(digest(dest)==sha,"Unrecognized archive")
    Base.metadata.create_all(engine)
    prep.ensure_prepared_13f_schema(engine)
    queue.queue_metadata.create_all(engine)
    indexed = sys.argv[1:] in (["indexed"], ["compact"])
    references(engine,destination=indexed)
    related(engine)
    if indexed:
        # Definitions from the local Dec 1 and Dec 20 installation receipts.
        with engine.begin() as c:
            for table in ("institutional_position_changes","institutional_activity_events"):
                c.exec_driver_sql(f"CREATE INDEX ix_{table}_normalized_holder_period ON {table}"
                                  " (ltrim(cik,'0'),report_year,report_quarter)")
            c.exec_driver_sql("CREATE INDEX ix_w1_events_13f_holder ON events (ltrim(member_bioguide_id,'0')) "
                              "WHERE source_provider='institutional_13f'")
            c.exec_driver_sql("CREATE INDEX ix_w1_activity_holder_period_id ON institutional_activity_events "
                              "(cik,report_year,report_quarter,id)")
    with Session(engine) as db:
        select_feed_source(db,feed="sec_13f",provider="sec_edgar",publish_since=date.fromisoformat(BOUNDARY),
                           expected_generation=0,reason="Local destination test")
        db.commit()
        ids, skipped = originals(db)
    with engine.begin() as c:
        provision(c)
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.exec_driver_sql("VACUUM ANALYZE")
    save("baseline.json",dict(indexed=indexed,targets=ids,skipped=skipped,inputs=SOURCES))


if __name__=="__main__":
    main()
