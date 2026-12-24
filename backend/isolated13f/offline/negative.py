"""Local COPY fault injection. Uses no archive and no live data."""
from common import local, require, encode
from packet import sha
from receive import provision, transfer, reconcile, rejected, decoded
from sqlalchemy import text


def main():
    engine = local(shadow=True)
    with engine.begin() as db:
        provision(db)
    rows = [dict(status="published",created=True,doc=11,accession="fixture",positions=[dict(shares=10)]),
            dict(status="waiting",doc=12),dict(status="held",doc=13)]
    args = (engine, "test", 0, "first", rows)
    try:
        transfer(*args, fail=True)
    except InterruptedError:
        with engine.connect() as db:
            for table in ("filings","positions","checkpoints"):
                require(db.scalar(text(f"select count(*) from {table}")) == 0, "Partial commit")
    else:
        raise RuntimeError("Missing forced failure")
    require(transfer(*args) == 1 and transfer(*args) == 0, "Replay error")
    rejected(lambda: transfer(engine, "bad", 0, "first", rows), "Conflicting replay")
    rejected(lambda: transfer(engine, "test", 2, "third", rows), "Incomplete predecessor")
    expected = {11:sha(encode(rows[0]))}
    require(reconcile(engine,expected) == (1,1), "Readback failed")
    with engine.begin() as db:
        db.exec_driver_sql("UPDATE positions SET payload='{}'")
    rejected(lambda: reconcile(engine,expected), "Shadow round trip drift")
    print("Shadow COPY rollback, hold isolation, replay, order, conflict and corruption checks passed")


if __name__ == "__main__":
    main()
