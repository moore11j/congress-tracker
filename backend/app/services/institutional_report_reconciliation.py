"""Offline Q3 report input. Never update filing, receipt, position or scoring tables."""
import gzip
import hashlib
import json

from app.services.institutional_snapshot import require

PIN = "4e42120b43f827ac80b9af3702a24cc3020d7f15f5f94ee043562ef3aa464cae"


def check_inputs(work, expected):
    actual = work.execute("""
        select q,c,count(*),sum(v) from archive
        where q in (2,3) group by c,q order by c,q
    """).fetchall()
    require(len(expected) == 14214 and actual == list(map(tuple, expected)),
            "Manager, position count or dollar drift")


def reconcile(work, managers, folder):
    # Everything below is disposable SQLite data, built under a read-only PG snapshot.
    path = folder / (PIN + ".jsonl.gz")
    require(not path.is_symlink() and path.stat().st_size == 21804222, "Reconciliation file")
    with path.open("rb") as src:
        require(hashlib.file_digest(src, "sha256").hexdigest() == PIN, "Reconciliation digest")
        src.seek(0)
        with gzip.GzipFile(fileobj=src) as stream:
            check_inputs(work, json.loads(next(stream)))
            _replace_slices(work, managers, stream)
            work.execute("create table delta(c text,s text,prior_n integer,current_n integer,"
                         "prior_v integer,current_v integer,primary key(c,s)) without rowid")
            work.executemany("insert into delta values(?,?,?,?,?,?)", map(json.loads, stream))
    observed = work.execute("""
        select count(*),count(distinct c),sum(current_n>prior_n),sum(current_n<prior_n),
               sum(current_v-prior_v),sum(c='0001094584') from delta
    """).fetchone()
    require(tuple(observed) == (1109490, 5967, 505735, 434272, 36329184451000, 0),
            "Unqualified SEC comparison")
    work.execute("drop table positions")
    work.execute("create table positions as select * from archive where q in (2,3)")


def _replace_slices(work, managers, stream):
    seen = set()
    for _ in range(141):
        q, c, count, cents, accession, day, rows, amount, compare = json.loads(next(stream))
        key = c, q
        require(key in managers and key not in seen and q in (2, 3), "Invalid correction owner")
        seen.add(key)
        old = work.execute("select count(*),sum(v) from archive where q=? and c=?", (q, c)).fetchone()
        require(tuple(old) == (count, cents), "Unexpected correction baseline")
        lines = [json.loads(next(stream)) for _ in range(rows)]
        require(sum(line[3] for line in lines) == amount and accession and day, "Unbalanced SEC table")
        require(compare == (key != ("0001094584", 2)), "Unexpected pricing hold")
        name, _, supplemental = managers[key]
        managers[key] = name, day, supplemental
        work.execute("delete from archive where q=? and c=?", (q, c))
        work.executemany("insert into archive values(?,?,?,?,?,?,?)",
                         ((q, c, *line) for line in lines))
    require(len({c for c, _ in seen}) == 140, "Reconciliation population changed")
