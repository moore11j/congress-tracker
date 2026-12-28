import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from app.models import Event, SeoEntitySnapshot
from app.services.public_ticker_snapshot import disclosed_issuer_page
from app.services.seo_snapshots import get_seo_snapshot

NOW = datetime(2026, 12, 19, 20, tzinfo=timezone.utc)
ACC = "0001234567-26-000002"
ROOT = "https://www.sec.gov/Archives/edgar/data/1234567/"


def filing(i=1, **updates):
    url = ROOT + ACC + ".txt"
    payload = dict(symbol="TEST", ticker_normalized="TEST", issuer_name="Example Ltd", issuer_cik="1234567",
                   is_market_trade=True, normalized_hash="a"*64, filing_date="2026-12-15", private="hidden",
                   sec_verification=dict(url=url, accession=ACC, sha256="b"*64))
    payload.update(updates)
    return Event(id=i, event_type="insider_trade", symbol="TEST", source="sec_edgar", trade_type="sale",
                 source_filing_id="a"*64, source_document_url=url, parser_version="direct_sec_publication_v1",
                 ts=NOW-timedelta(days=1), payload_json=json.dumps(payload))


@pytest.fixture
def db():
    engine = create_engine("sqlite://")
    Event.__table__.create(engine)
    SeoEntitySnapshot.__table__.create(engine)
    with Session(engine) as session:
        yield session


@pytest.mark.parametrize("xml", [False, True])
def test_public_proof_only_one_bounded_read(db, xml):
    row = filing()
    if xml:
        row.source_document_url = ROOT + ACC.replace("-", "") + "/doc.xml"
        data = json.loads(row.payload_json)
        data["sec_verification"]["url"] = row.source_document_url
        row.payload_json = json.dumps(data)
    db.add(row)
    db.commit()
    queries = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda c, cur, stmt, *rest: queries.append(stmt))
    page = disclosed_issuer_page(db, "TEST", NOW)
    assert len(queries) == 1 and "LIMIT" in queries[0] and "events.symbol =" in queries[0]
    assert page["data_as_of"] == (NOW-timedelta(days=1)).isoformat()
    assert page["payload"]["company_name"] == "Example Ltd"
    assert ACC in str(page) and "2026-12-15" in str(page)
    assert not any(s in str(page) for s in ("hidden", "price", "score", "normalized_hash", "owner"))
    assert not db.new and not db.dirty


@pytest.mark.parametrize("change", [dict(issuer_cik="0"),dict(issuer_name=" "),dict(symbol="OTHER"),
    dict(is_market_trade=False),dict(normalized_hash="b"*64),dict(filing_date="2026-12-20"),
    dict(sec_verification={}),dict(ticker_normalized="ABC"),dict(issuer_name="Other Ltd"),dict(issuer_cik="555")])
def test_missing_or_conflicting_proof(db, change):
    db.add_all([filing(), filing(2, **change)])
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


@pytest.mark.parametrize("key,value", [("trade_type","grant"),("source","unconfirmed"),("source_document_url",ROOT+"no.txt"),
    ("parser_version","other"),("payload_json","{"),("ts",NOW+timedelta(days=1)),("ts",NOW-timedelta(days=366))])
def test_reject_ineligible_event(db, key, value):
    row = filing()
    setattr(row, key, value)
    db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def test_limit_before_filters_and_no_standard_fallback(db):
    db.add(filing())
    db.commit()
    assert get_seo_snapshot(db, "ticker", "TEST") is None
    for i in range(2, 14):
        row = filing(i)
        row.ts = NOW
        row.trade_type = "grant"
        db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def test_only_explicit_public_ticker_reads_can_use_disclosures(db, monkeypatch):
    from app import main
    from app.services import seo_snapshots

    db.add(filing())
    db.commit()
    monkeypatch.setattr(seo_snapshots, "_now", lambda: NOW)
    assert get_seo_snapshot(db, "ticker", "TEST") is None
    assert get_seo_snapshot(db, "ticker", "MISSING", allow_disclosure=True) is None
    snapshot = main._dated_public_research(db, "TEST")
    assert snapshot["indexable"] and snapshot["entity_key"] == snapshot["payload"]["symbol"] == "TEST"
    assert snapshot["payload"]["sections"][0]["heading"] == "SEC Form 4 disclosure"
    assert get_seo_snapshot(db, "ticker", "TEST") is None
    assert db.query(SeoEntitySnapshot).count() == 0


def test_wrong_accession_in_official_url_is_rejected_even_when_both_urls_match(db):
    row = filing()
    data = json.loads(row.payload_json)
    row.source_document_url = ROOT + "0001234567-26-000003.txt"
    data["sec_verification"]["url"] = row.source_document_url
    row.payload_json = json.dumps(data)
    db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def other_filing(i=1, **updates):
    values = dict(is_market_trade=False, transaction_code="J", owner_name="private name", shares=123987)
    row = filing(i, **(values | updates))
    row.trade_type = None
    return row


def test_historical_issuer_only_on_explicit_snapshot_without_visible_trades(db, monkeypatch):
    from app import main
    from app.services import seo_snapshots
    from app.services.event_activity_filters import insider_visibility_clause

    monkeypatch.setattr(seo_snapshots, "_now", lambda: NOW)
    db.add_all(other_filing(i) for i in range(1, 13))
    db.commit()
    assert get_seo_snapshot(db, "ticker", "TEST") is None
    assert db.query(Event).filter(insider_visibility_clause()).count() == 0
    queries = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda c, cur, stmt, *rest: queries.append(stmt))
    page = main._dated_public_research(db, "TEST")
    assert len([q for q in queries if "FROM events" in q]) == 1
    assert page["data_as_of"] == (NOW - timedelta(days=1)).isoformat()
    assert set(page["payload"]) == {"company_name", "symbol", "sections"}
    section, = page["payload"]["sections"]
    assert "Issuer identified" in section["heading"]
    assert all(s in section["body"] for s in ("Example Ltd", "2026-12-15", ACC, "historical"))
    assert all(s not in str(page) for s in ("private name", "123987", "insider transaction", "hidden"))
    assert db.query(SeoEntitySnapshot).count() == 0


@pytest.mark.parametrize("change", [
    dict(issuer_cik="555"), dict(issuer_name="Other"), dict(is_market_trade=True),
    dict(is_market_trade=0), dict(is_market_trade=None), dict(transaction_code="P"),
    dict(transaction_code=None), dict(normalized_hash="f"*64), dict(sec_verification={}),
    dict(ticker_normalized="NEW"), dict(filing_date="2025-01-01"),
])
def test_conflicting_or_incomplete_issuer_evidence_rejected(db, change):
    db.add_all([other_filing(), other_filing(2, **change)])
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def test_issuer_only_cannot_replace_visible_trade_or_rescue_invalid_proof(db):
    market = filing()
    db.add_all([market, other_filing(2)])
    db.commit()
    assert "insider transaction" in str(disclosed_issuer_page(db, "TEST", NOW))
    market.source_filing_id = "f"*64
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def test_unrecognized_trade_type_cannot_supply_identity(db):
    row = other_filing()
    row.trade_type = "grant"
    db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


@pytest.mark.parametrize("code, path", [("J", "222"), ("A", "222"), ("A", "1234567")])
def test_verified_owner_archive_and_awards_only_identify_the_issuer(db, code, path):
    url = f"https://www.sec.gov/Archives/edgar/data/{path}/{ACC}.txt"
    row = other_filing(transaction_code=code, reporting_owner_cik="0000000222",
                       sec_verification=dict(url=url, accession=ACC, sha256="b"*64, feed="sec_form4"))
    row.source_document_url, row.transaction_type = url, code
    db.add(row)
    db.commit()
    page = disclosed_issuer_page(db, "TEST", NOW)
    assert page["payload"]["company_name"] == "Example Ltd"
    assert "historical" in str(page)
    assert not any(s in str(page) for s in ("private name", "123987", "insider transaction", "0000000222"))
    assert db.query(SeoEntitySnapshot).count() == 0


@pytest.mark.parametrize("owner, feed, code, stored", [
    ("333", "sec_form4", "A", "A"), ("222", "wrong", "A", "A"),
    ("222", "sec_form4", "P", "P"), ("222", "sec_form4", "J", "A"),
    (None, "sec_form4", "J", "J"), ("222x", "sec_form4", "A", "A"),
])
def test_wrong_owner_or_proof_cannot_supply_a_page(db, owner, feed, code, stored):
    url = f"https://www.sec.gov/Archives/edgar/data/222/{ACC}.txt"
    row = other_filing(transaction_code=code, reporting_owner_cik=owner,
                       sec_verification=dict(url=url, accession=ACC, sha256="b"*64, feed=feed))
    row.source_document_url, row.transaction_type = url, stored
    db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


def test_only_exact_conflict_can_identify_an_ambiguous_instrument(db, monkeypatch):
    from app import main
    from app.services import seo_snapshots
    from app.services.public_ticker_snapshot import AmbiguousPublicInstrument
    from fastapi import HTTPException
    from starlette.requests import Request

    monkeypatch.setattr(seo_snapshots, "_now", lambda: NOW)
    monkeypatch.setattr(main, "_ticker_context_bundle_cached_for_segment", lambda *a, **k: None)
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **k: None)
    item = dict(symbol="TEST", source="senate_fmp", security_name="Example", trade_date="2026-05-01",
                document_url="https://efdsearch.senate.gov/search/view/ptr/12345678-1234-1234-1234-123456789abc/")
    for i, asset in enumerate(("equity", "Corporate Bond"), 1):
        row = filing(i)
        row.source, row.event_type = "senate_fmp", "congress_trade"
        row.payload_json = json.dumps(dict(item, filing_id=i, asset_class=asset))
        db.add(row)
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None
    row.payload_json = json.dumps(dict(item, filing_id=1, asset_class="Corporate Bond"))
    db.commit()
    with pytest.raises(AmbiguousPublicInstrument):
        disclosed_issuer_page(db, "TEST", NOW)
    for headers, expected in [([], 404), ([(b"cookie", b"test=1")], 503)]:
        request = Request(dict(type="http", method="GET", path="/api/tickers/TEST/context-bundle",
                               query_string=b"cached_only=true&public_snapshot=1", headers=headers))
        with pytest.raises(HTTPException) as exc:
            main.ticker_context_bundle(request, "TEST", side="all", limit=3, lookback_days=365,
                                       cached_only=True, db=db)
        assert exc.value.status_code == expected
        if expected == 404:
            assert exc.value.detail == "ambiguous_public_instrument"
            assert exc.value.headers == {"Cache-Control": "no-store"}
    db.add(filing(3))
    db.commit()
    assert "insider transaction" in str(disclosed_issuer_page(db, "TEST", NOW))


@pytest.mark.parametrize("code", list("DFIMCEHOXGLWZU"))
def test_mixed_verified_nonmarket_codes_identify_only_the_issuer(db, code):
    url = f"https://www.sec.gov/Archives/edgar/data/222/{ACC}.txt"
    for i, kind in enumerate(("A", code), 1):
        row = other_filing(i, transaction_code=kind, reporting_owner_cik="0000000222",
                           sec_verification=dict(url=url, accession=ACC, sha256="b"*64, feed="sec_form4"))
        row.source_document_url, row.transaction_type = url, kind
        db.add(row)
    db.commit()
    queries = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda c, cur, stmt, *rest: queries.append(stmt))
    page = disclosed_issuer_page(db, "TEST", NOW)
    assert len(queries) == 1
    assert "Issuer identified" in page["payload"]["sections"][0]["heading"]
    assert all(s not in str(page) for s in ("private name", "123987", "0000000222", "insider transaction"))
    assert not db.new and not db.dirty


@pytest.mark.parametrize("code, stored", [
    ("F", None), ("M", "F"), ("S", "S"), ("P", "P"), ("K", "K"), ("V", "V"),
    ("?", "?"), ("AM", "AM"), ("", ""), ("m", "m"), (None, None),
])
def test_unknown_missing_or_inconsistent_nonmarket_code_rejected(db, code, stored):
    url = f"https://www.sec.gov/Archives/edgar/data/222/{ACC}.txt"
    row = other_filing(transaction_code=code, reporting_owner_cik="0000000222",
                       sec_verification=dict(url=url, accession=ACC, sha256="b"*64, feed="sec_form4"))
    row.source_document_url, row.transaction_type = url, stored
    db.add_all([other_filing(2), row])
    db.commit()
    assert disclosed_issuer_page(db, "TEST", NOW) is None


@pytest.mark.parametrize("case", ["valid", "directory", "file", "owner", "feed"])
def test_nested_intraday_form4_requires_exact_issuer_and_accession(db, case):
    directory = ACC.replace("-", "") if case != "directory" else "9"*18
    filename = ACC if case != "file" else "0001234567-26-000003"
    url = f"{ROOT}{directory}/{filename}.txt"
    if case == "owner":
        url = url.replace("/1234567/", "/222/")
    proof = dict(url=url, accession=ACC, sha256="b"*64, feed="wrong" if case == "feed" else "sec_form4")
    row = other_filing(transaction_code="A", reporting_owner_cik="0000000222", sec_verification=proof)
    row.source_document_url, row.transaction_type = url, "A"
    db.add(row)
    db.commit()
    page = disclosed_issuer_page(db, "TEST", NOW)
    if case == "valid":
        assert page["payload"]["company_name"] == "Example Ltd"
        assert "private name" not in str(page)
    else:
        assert page is None


@pytest.mark.parametrize("case", ["empty", "invalid", "expired", "building", "cookie", "standard", "small"])
def test_confirmed_public_absence_requires_complete_evidence(db, monkeypatch, case):
    from app import main
    from app.models import TickerContextBundleCache
    from app.services import seo_snapshots
    from fastapi import HTTPException
    from starlette.requests import Request

    TickerContextBundleCache.__table__.create(db.get_bind())
    monkeypatch.setattr(seo_snapshots, "_now", lambda: NOW)
    monkeypatch.setattr(main, "_api_prefetch_response", lambda *a, **k: None)
    monkeypatch.setattr(main, "_ticker_context_bundle_memory_cache_get", lambda *a, **k: None)
    key = main._ticker_context_bundle_cache_key(
        "TEST", user_segment="canonical", side="all", limit=3, lookback_days=main.CONFIRMATION_SIGNAL_WINDOW_DAYS,
    )
    if case == "building":
        monkeypatch.setitem(main._TICKER_CONTEXT_BUNDLE_INFLIGHT, key, {"event": None})
    elif case == "invalid":
        db.add(other_filing(sec_verification={}))
    elif case == "expired":
        past = NOW - timedelta(days=400)
        db.add(TickerContextBundleCache(cache_key=key, symbol="TEST", user_segment="canonical", payload_json="{}",
                                        generated_at=past, stale_after=past, expires_at=past))
    db.commit()
    queries = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda c, cur, stmt, *rest: queries.append(stmt))
    request = Request(dict(type="http", method="GET", path="/api/tickers/TEST/context-bundle",
                           query_string=b"cached_only=true" + (b"" if case == "standard" else b"&public_snapshot=1"),
                           headers=[(b"cookie", b"test=1")] if case == "cookie" else []))
    with pytest.raises(HTTPException) as exc:
        main.ticker_context_bundle(request, "TEST", side="all", limit=1 if case == "small" else 3,
                                   lookback_days=365, cached_only=True, db=db)
    if case == "empty":
        assert len(queries) == 4 and all(q.startswith("SELECT") for q in queries)
        assert exc.value.status_code == 404 and exc.value.detail == "public_profile_not_found"
        assert exc.value.headers == {"Cache-Control": "no-store"}
    else:
        assert exc.value.status_code == 503
        assert exc.value.headers["Retry-After"] == "60"


@pytest.mark.parametrize("count, older_filing, absent", [(12, True, False), (16, False, True), (17, False, False)])
def test_newer_unrelated_events_cannot_prove_absence_on_a_truncated_scan(db, count, older_filing, absent):
    from app.services.public_ticker_snapshot import PublicTickerLookup

    for i in range(count):
        row = filing(i+1)
        row.event_type, row.source = "congress_trade", "official_house"
        db.add(row)
    if older_filing:
        row = filing(count+1)
        row.ts = NOW - timedelta(days=2)
        db.add(row)
    db.commit()
    lookup = PublicTickerLookup()
    assert disclosed_issuer_page(db, "TEST", NOW, lookup=lookup) is None
    assert lookup.absent_disclosure is absent
