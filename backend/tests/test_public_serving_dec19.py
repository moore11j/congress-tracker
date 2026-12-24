import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse

import app.main as main
from app import public_preview as preview


def request(path="/api/leaderboards/preview", query=b"", headers=()):
    return Request(dict(type="http", method="GET", path=path, query_string=query, headers=list(headers)))


def test_overlap_coalesces_only_pending_reads():
    async def run():
        calls = []
        async def handler(req):
            calls.append(req)
            await asyncio.sleep(.025)
            return StreamingResponse(iter([b'{"items":', b'[]}']), media_type="application/json",
                                     headers={"cache-control": "no-store", "content-length": "12"})
        results = await asyncio.gather(*(preview.public_preview(request(), handler) for _ in range(5)))
        assert len(calls) == 1
        assert all(x.body == b'{"items":[]}' and x.headers["cache-control"] == "no-store" for x in results)
        await preview.public_preview(request(), handler)
        assert len(calls) == 2 and not preview._flights
    asyncio.run(run())


@pytest.mark.parametrize("header", [b"cookie", b"authorization", b"x-ct-entitlement-tier", b"x-walnut-active-user"])
def test_private_reads_do_not_share(header):
    assert not preview._eligible(request(headers=[(header, b"x")]))


@pytest.mark.parametrize("route", ["dashboard", "institutions", "insiders", "congress", "top-stocks"])
def test_never_share_individual_ranks(route):
    assert not preview._eligible(request("/api/leaderboards/" + route))
    assert not preview._eligible(request(query=b"private=true"))


@pytest.mark.parametrize("fault", ["timeout", "cookie", "private", "503", "exception", "cancel", "waiter_cancel"])
def test_failure_is_not_a_success_or_a_leak(monkeypatch, fault):
    async def run():
        event = asyncio.Event()
        async def handler(req):
            await event.wait()
            if fault == "exception":
                raise ValueError()
            headers = {"cache-control": "private" if fault == "private" else "no-store"}
            if fault == "cookie":
                headers["set-cookie"] = "private"
            return JSONResponse({"ok": True}, headers=headers, status_code=503 if fault == "503" else 200)
        monkeypatch.setattr(preview, "_WAIT_SECONDS", .02)
        leader = asyncio.create_task(preview.public_preview(request(), handler))
        await asyncio.sleep(0)
        waiter = asyncio.create_task(preview.public_preview(request(), handler))
        await asyncio.sleep(0)
        if fault == "cancel":
            leader.cancel()
        if fault == "waiter_cancel":
            waiter.cancel()
        if fault == "timeout":
            await asyncio.sleep(.04)
        event.set()
        a, b = await asyncio.gather(leader, waiter, return_exceptions=True)
        assert not preview._flights
        if fault == "waiter_cancel":
            assert isinstance(b, asyncio.CancelledError) and a.status_code == 200
        else:
            assert b.status_code == 503 and "set-cookie" not in b.headers
    asyncio.run(run())


def snapshot():
    return dict(indexable=True, entity_type="ticker", entity_key="HCA", data_as_of="2026-12-01T00:00:00Z",
                payload=dict(company_name="Example", symbol="HCA", sections=[dict(heading="Filings", body="Dated evidence")]))


def ticker(monkeypatch, saved, *, opt=True, hit=None):
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **k: None)
    monkeypatch.setattr(main, "_ticker_context_bundle_cached_for_segment", lambda *a, **k: hit)
    monkeypatch.setattr(main, "_build_ticker_context_bundle", lambda **k: pytest.fail("must not rebuild"))
    monkeypatch.setattr(main, "get_seo_snapshot", lambda *a, **kw: saved if opt and not hit else pytest.fail("unexpected read"))
    monkeypatch.setattr(main, "_project_ticker_context_bundle_for_entitlements", lambda data, **kw: data)
    query = b"cached_only=true" + (b"&public_snapshot=1" if opt else b"")
    req = request("/api/tickers/HCA/context-bundle", query)
    return main.ticker_context_bundle(req, "HCA", side="all", limit=3, lookback_days=365, cached_only=True, db=object())


def test_only_explicit_anon_contract_can_accept_a_dated_alternative(monkeypatch):
    assert ticker(monkeypatch, snapshot()) == {"kind": "public_ticker_snapshot", "snapshot": snapshot()}
    assert ticker(monkeypatch, snapshot(), hit={"bundle": True}) == {"bundle": True}
    with pytest.raises(HTTPException) as exc:
        ticker(monkeypatch, snapshot(), opt=False)
    assert exc.value.status_code == 503 and exc.value.detail == "public_context_cache_miss"
    keys = [main._normalized_ticker_context_bundle_public_query(request(query=q))
            for q in (b"cached_only=true", b"cached_only=true&public_snapshot=1")]
    assert keys[0] != keys[1]


@pytest.mark.parametrize("field,bad", [
    ("indexable", False), ("entity_type", "member"), ("entity_key", "AAPL"), ("data_as_of", "bad"),
    ("data_as_of", "2100-01-01"), ("symbol", "NVDA"), ("sections", []), ("sections", [{"body": "partial"}]),
    ("company_name", "  "), ("payload", None),
])
def test_invalid_public_evidence_still_fails_closed(monkeypatch, field, bad):
    value = snapshot()
    (value if field in value else value["payload"])[field] = bad
    for record in (value, None):
        with pytest.raises(HTTPException) as exc:
            ticker(monkeypatch, record)
        assert exc.value.status_code == 503


def test_cache_db_failure_cannot_be_disguised_as_a_miss(monkeypatch):
    def fail(*a, **k):
        raise RuntimeError("database unavailable")
    db = SimpleNamespace(get=fail, rollback=lambda: None, in_transaction=lambda: False)
    monkeypatch.setattr(main, "_ticker_context_bundle_memory_cache_get", lambda *a, **k: None)
    monkeypatch.setattr(main, "get_seo_snapshot", lambda *a, **kw: pytest.fail("no fallback on database error"))
    with pytest.raises(RuntimeError):
        main._ticker_context_bundle_cached_for_segment(db, symbol="HCA", user_segment="canonical", side="all",
            limit=3, lookback_days=365, started_at=0, public_snapshot=True, strict_read=True)

@pytest.mark.parametrize("other_query", ["?version=2", ""])
def test_public_preview_real_middleware_with_one_heavy_slot(monkeypatch, other_query):
    import threading
    import time
    import httpx
    from app.routers import leaderboards

    calls = []
    def read(db):
        calls.append(1)
        time.sleep(.23)
        return {"items": [{"rank": i, "symbol": f"STOCK{i}", "confirmation_score": 100} for i in range(1, 7)]}

    monkeypatch.setattr(main, "_HEAVY_ROUTE_SEMAPHORE", threading.BoundedSemaphore(1))
    monkeypatch.setattr(main, "_HEAVY_ROUTE_WAIT_SECONDS", .10)
    monkeypatch.setattr(leaderboards, "build_top_stocks_response", read)
    monkeypatch.setattr(leaderboards, "read_leaderboard_snapshot", lambda *a: {"items": []})
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    engine = create_engine("sqlite://")
    monkeypatch.setitem(main.app.dependency_overrides, leaderboards.get_db, lambda: Session(engine))
    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="https://test") as client:
            endpoint = "/api/leaderboards/preview?version=2"
            first = asyncio.create_task(client.get(endpoint))
            await asyncio.sleep(.03)
            second = asyncio.create_task(client.get("/api/leaderboards/preview" + other_query))
            a, b = await asyncio.gather(first, second)
            assert a.status_code == b.status_code == 200 and a.json() == b.json()
            assert a.headers["cache-control"] == b.headers["cache-control"] == "no-store"
            assert a.json()["can_view_performance"] is False and "STOCK1" not in a.text and "STOCK2" not in b.text
            assert "STOCK3" in a.text and "confirmation_score" not in a.text
            assert calls == [1]
    asyncio.run(run())

@pytest.mark.parametrize("name", ["authorization", "cookie", "x-ct-entitlement-tier", "x-walnut-active-user", "x-api-key"])
def test_private_read_cannot_negotiate_public_fallback(name):
    req = request(query=b"public_snapshot=1", headers=[(name.encode(), b"active")])
    assert not main._accepts_public_snapshot(req)
    assert dict(main._normalized_ticker_context_bundle_public_query(req))["public_snapshot"] == "0"


@pytest.mark.parametrize("same,transaction,expected", [(True, False, [0.75]), (False, False, []), (True, True, [])])
def test_never_wait_in_transaction_or_return_private_inflight_data(monkeypatch, same, transaction, expected):
    import threading
    event = threading.Event()
    waits = []
    monkeypatch.setattr(event, "wait", lambda timeout: waits.append(timeout))
    key = main._ticker_context_bundle_cache_key("HCA" if same else "OTHER", user_segment="canonical",
                                               side="all", limit=3, lookback_days=30)
    monkeypatch.setitem(main._TICKER_CONTEXT_BUNDLE_INFLIGHT, key, {"event": event, "result": {"private": True}})
    monkeypatch.setattr(main, "_ticker_context_bundle_cache_get", lambda *a, **k: {"saved": True})
    db = SimpleNamespace(in_transaction=lambda: transaction)
    result = main._ticker_context_bundle_cached_for_segment(db, symbol="HCA", user_segment="canonical", side="all",
        limit=3, lookback_days=365, started_at=0, public_snapshot=True, strict_read=True)
    assert waits == expected and result == {"saved": True}


def test_http_public_alternative_does_not_poison_bundle_cache(monkeypatch):
    import httpx
    rows = [None, {"ticker": {"symbol": "HCA", "identity_status": "resolved"}}]
    monkeypatch.setitem(main.app.dependency_overrides, main.get_db, lambda: object())
    monkeypatch.setattr(main, "_ticker_context_bundle_cached_for_segment", lambda *a, **k: rows.pop(0))
    monkeypatch.setattr(main, "_project_ticker_context_bundle_for_entitlements", lambda data, **kw: data)
    monkeypatch.setattr(main, "get_seo_snapshot", lambda *a, **kw: snapshot())
    monkeypatch.setattr(main, "_PUBLIC_GET_RESPONSE_CACHE", main.ResponseMemoryCache(
        max_bytes=32 * 1024 * 1024, retain_until=lambda value: value[0]))
    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="https://test") as client:
            path = "/api/tickers/HCA/context-bundle?cached_only=true&public_snapshot=1"
            first = await client.get(path)
            assert first.status_code == 200 and first.json() == {"kind": "public_ticker_snapshot", "snapshot": snapshot()}
            second = await client.get(path)
            assert second.status_code == 200 and second.json()["ticker"]["symbol"] == "HCA"
            assert not rows
    asyncio.run(run())
