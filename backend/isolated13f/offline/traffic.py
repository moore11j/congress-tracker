"""Local SQL traffic only. Never connect to the website or run scheduled jobs."""
from collections import defaultdict
import math
from threading import Event, Thread
import time
from sqlalchemy import text
from common import require

QUERIES = {
    "ticker": """SELECT cik,shares,value_usd FROM institutional_positions
                 WHERE normalized_symbol='AAPL' AND report_year=2026 AND report_quarter=1
                 ORDER BY value_usd DESC LIMIT 25""",
    "holder": """SELECT accession_number, filing_date FROM institutional_filings
                 WHERE cik='0001067983' ORDER BY filing_date DESC LIMIT 8""",
    "feed": """SELECT symbol,ts FROM events ORDER BY ts DESC LIMIT 30""",
}


def summary(values):
    vals = sorted(values)
    require(vals, "Missing workload samples")
    return dict(samples=len(vals), p50_ms=round(vals[math.ceil(.5*len(vals))-1],3),
                p95_ms=round(vals[math.ceil(.95*len(vals))-1],3), max_ms=round(vals[-1],3))


class Traffic:
    def __init__(self, engine):
        self.engine = engine
        self.stop = Event()
        self.failure = None
        self.results = defaultdict(list)
        self.blocked = 0
        self.thread = Thread(target=self.run, daemon=True)

    def run(self):
        try:
            with self.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.exec_driver_sql("SET statement_timeout='1s'")
                while not self.stop.is_set():
                    for k,q in QUERIES.items():
                        start = time.perf_counter()
                        count = len(conn.execute(text(q)).all())
                        self.results[k].append(1000*(time.perf_counter()-start))
                        require(count>0,"Empty workload "+k)
                    waiting = conn.scalar(text("select count(*) from pg_stat_activity where "
                                               "datname=current_database() and wait_event_type='Lock'"))
                    self.blocked += waiting
                    self.stop.wait(.1)
        except Exception as e:
            self.failure = repr(e)

    def check(self, stage):
        require(not self.failure, "Local database probe failed: "+str(self.failure))
        require(not self.blocked, "Blocked database session detected")
        return True

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self,*exc):
        self.stop.set()
        self.thread.join(5)
        require(not self.thread.is_alive(), "Traffic thread failed to stop")
        self.check("complete")

    def result(self):
        return {k:summary(self.results[k]) for k in QUERIES}


def counters(engine):
    with engine.connect() as c:
        cpu = dict(line.split() for line in c.scalar(text(
            "SELECT pg_read_file('/sys/fs/cgroup/cpu.stat')")).splitlines())
        return dict(wall=time.perf_counter(),pg_cpu=int(cpu["usage_usec"])/1e6,
                    wal=int(c.scalar(text("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')"))),
                    db_bytes=c.scalar(text("SELECT pg_database_size(current_database())")))


def difference(before,after):
    d = {k:round(after[k]-v,4) for k,v in before.items()}
    d["pg_cpu_pct_one_core"] = round(100*d["pg_cpu"]/d["wall"],2)
    return d
