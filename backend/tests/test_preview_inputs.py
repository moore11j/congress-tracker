from types import SimpleNamespace

import pytest

from app.routers import leaderboards as lb


@pytest.fixture
def fragment(monkeypatch):
    calls = []
    db = SimpleNamespace(new=[], dirty=[], deleted=[], get_bind=lambda: SimpleNamespace(dialect=SimpleNamespace(name="postgresql")))
    monkeypatch.setattr(lb, "_stock_fragment", None)
    def build(db):
        calls.append(db)
        return {"items": [{"rank": n, "symbol": str(n), "private": "forbidden"} for n in range(1, 8)]}
    monkeypatch.setattr(lb, "build_top_stocks_response", build)
    return db, calls


def test_public_only_fresh_revalidation_and_copy(fragment, monkeypatch):
    db, calls = fragment
    keys = iter([1, 1, 1, 2, 2, 2, 2])
    monkeypatch.setattr(lb, "_public_inputs", lambda db: next(keys))
    clock = [100.]
    monkeypatch.setattr(lb, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    first = lb._public_stocks(db)
    assert first["items"] == [{"rank": n, "symbol": str(n)} for n in range(3, 6)]
    first["items"].clear()
    assert len(lb._public_stocks(db)["items"]) == 3 and len(calls) == 1
    lb._public_stocks(db)
    assert len(calls) == 2
    clock[0] += 120
    lb._public_stocks(db)
    assert len(calls) == 3
    with pytest.raises(StopIteration):
        lb._public_stocks(db)


def test_changed_in_flight_or_oversize_never_reused(fragment, monkeypatch):
    db, calls = fragment
    keys = iter([1, 2, 2, 3, None, None])
    monkeypatch.setattr(lb, "_public_inputs", lambda db: next(keys))
    for _ in range(4):
        lb._public_stocks(db)
    assert len(calls) == 4 and lb._stock_fragment is None
