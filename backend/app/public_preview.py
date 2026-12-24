"""Coalesce identical, concurrent public preview reads before heavy admission."""
import asyncio
import logging

from starlette.responses import JSONResponse, Response

logger = logging.getLogger(__name__)
_flights = {}
_MAX_WAITERS = 4
_WAIT_SECONDS = 4.0


def _eligible(request):
    if request.method != "GET" or request.url.path != "/api/leaderboards/preview":
        return False
    if request.scope["query_string"] not in (b"", b"version=2"):
        return False
    return not any(key in request.headers for key in (
        "authorization", "cookie", "x-ct-entitlement-tier", "x-walnut-active-user",
        "x-api-key", "range", "if-none-match", "if-modified-since",
    ))


async def public_preview(request, call_next):
    if not _eligible(request):
        return await call_next(request)
    # The preview router accepts no caller state or filters. Never retain a
    # completed result or share a dashboard, individual rank or private header.
    loop = asyncio.get_running_loop()
    # Both allowed URLs select the same unfiltered public representation.
    # Keep unknown query strings and all private requests outside this flight.
    key = loop
    flight = _flights.get(key)
    if flight is not None:
        if flight["waiting"] >= _MAX_WAITERS:
            return await call_next(request)
        flight["waiting"] += 1
        try:
            try:
                body = await asyncio.wait_for(asyncio.shield(flight["done"]), timeout=_WAIT_SECONDS)
            except asyncio.TimeoutError:
                body = None
            if body is None:
                logger.warning("public_preview_unavailable status=503 reason=shared_preview_unavailable")
                return JSONResponse({"detail": "Preview temporarily unavailable"}, status_code=503,
                                    headers={"Cache-Control": "no-store", "Retry-After": "2"})
            return Response(body, media_type="application/json", headers={"Cache-Control": "no-store"})
        finally:
            flight["waiting"] -= 1

    future = loop.create_future()
    _flights[key] = {"done": future, "waiting": 0}
    try:
        response = await call_next(request)
        headers = response.headers
        if (response.status_code != 200 or headers.get("content-type") != "application/json"
                or headers.get("cache-control") != "no-store"
                or any(h in headers for h in ("set-cookie", "content-encoding", "vary"))
                or not headers.get("content-length", "").isdigit()
                or not 0 < int(headers["content-length"]) <= 1024 * 1024):
            return response
        if hasattr(response, "body_iterator"):
            parts = [chunk async for chunk in response.body_iterator]
            body = b"".join(parts)
            response = Response(body, headers=dict(headers), background=response.background)
        else:
            body = response.body
        if len(body) == int(headers["content-length"]):
            future.set_result(body)
        return response
    finally:
        _flights.pop(key, None)
        if not future.done():
            future.set_result(None)
