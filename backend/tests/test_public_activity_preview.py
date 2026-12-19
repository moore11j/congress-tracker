import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db import Base
from app.models import Event, PriceCache, TickerMeta
from app.services.public_activity import public_activity
from app.services.seo_snapshots import _ticker_batch_candidates, refresh_ticker_seo_snapshot


@pytest.fixture
def db():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session


def event(id, **overrides):
    now = datetime.now(timezone.utc)
    values = dict(id=id, event_type="insider_trade", ts=now, event_date=now,
                  source="sec", symbol="NVDA", trade_type="sale", member_name="Public Officer",
                  payload_json=json.dumps({"filing_date": now.date().isoformat(), "role": "CFO",
                                           "private_analysis": "must not escape", "smart_score": 99,
                                           "filing_url": "https://www.sec.gov/Archives/example.xml"}))
    values.update(overrides)
    return Event(**values)


def test_preview_returns_public_rows_without_enrichment_and_excludes_other_activity(db):
    db.add_all([event(1), event(2, trade_type="grant"), event(3, symbol="AAPL"),
                event(4, event_type="institutional_holding"),
                event(5, ts=datetime.now(timezone.utc)-timedelta(days=366))])
    db.commit()
    result = public_activity(db, tape="insider", symbol="nvda")
    assert [row["id"] for row in result["items"]] == [1]
    row = result["items"][0]
    assert row["payload"]["role"] == "CFO"
    assert row["url"].startswith("https://www.sec.gov/")
    assert "private_analysis" not in row["payload"]
    assert "smart_score" not in row["payload"]
    assert "smart_score" not in row and "pnl_pct" not in row


def test_preview_bounded_pagination_and_empty_are_truthful(db):
    db.add_all([event(i) for i in range(1, 25)])
    db.commit()
    first = public_activity(db, tape="insider", limit=100)
    assert len(first["items"]) == 21 and first["has_more"]
    last = public_activity(db, tape="insider", offset=21)
    assert len(last["items"]) == 3 and not last["has_more"]
    assert public_activity(db, tape="congress")["status"] == "empty"
    with pytest.raises(ValueError):
        public_activity(db, tape="institutional")


def test_preview_normalizes_raw_public_identity_without_exposing_raw_payload(db):
    db.add(event(1, member_name=None, payload_json=json.dumps({
        "insider_name": None, "role": None, "raw": {
            "reportingName": "Teter Timothy S.", "typeOfOwner": "EVP General Counsel",
            "reportingCik": "0001696841", "transactionDate": "2026-09-21",
            "filingDate": "2026-09-23", "link": "https://www.sec.gov/Archives/filing.xml",
            "internal_note": "do not expose"}})))
    db.commit()
    row = public_activity(db, tape="insider")["items"][0]
    assert row["member_name"] == "Teter Timothy S."
    assert row["payload"]["role"] == "EVP General Counsel"
    assert row["payload"]["filing_date"] == "2026-09-23"
    assert row["url"] == "https://www.sec.gov/Archives/filing.xml"
    assert "raw" not in row["payload"] and "internal_note" not in row["payload"]


def test_priced_named_ticker_without_events_or_index_membership_is_discoverable(db):
    db.add_all([TickerMeta(symbol="CART", company_name="Maplebear Inc."),
                PriceCache(symbol="CART", date="2026-09-25", close=40)])
    db.commit()
    assert _ticker_batch_candidates(db, 1, include_existing=False) == ["CART"]
    snapshot = refresh_ticker_seo_snapshot(db, "CART")
    assert snapshot["indexable"]
    assert _ticker_batch_candidates(db, 1, include_existing=False) == []


def test_existing_snapshots_do_not_starve_next_missing_candidate(db):
    for i in range(6):
        symbol = f"AAA{i}"
        db.add_all([TickerMeta(symbol=symbol, company_name=f"Example {i}"),
                    PriceCache(symbol=symbol, date="2026-09-25", close=10)])
        db.flush()
        refresh_ticker_seo_snapshot(db, symbol)
    db.add_all([TickerMeta(symbol="ZZZ", company_name="Last example"),
                PriceCache(symbol="ZZZ", date="2026-09-25", close=20)])
    db.commit()
    assert _ticker_batch_candidates(db, 1, include_existing=False) == ["ZZZ"]


@pytest.mark.parametrize("kind", ["insider_trade", "congress_trade"])
def test_missing_disclosure_page_has_date_and_no_price(db, kind):
    stamp = datetime(2026, 1, 5, 10, 0, tzinfo=timezone.utc)
    db.add_all([TickerMeta(symbol="ABC", company_name="Example"),
                event(1, event_type=kind, symbol="abc", ts=stamp)])
    db.commit()
    assert _ticker_batch_candidates(db, 1, include_existing=True) == []
    assert _ticker_batch_candidates(db, 1, include_existing=False) == ["ABC"]
    snapshot = refresh_ticker_seo_snapshot(db, "ABC")
    assert snapshot["indexable"] and datetime.fromisoformat(snapshot["data_as_of"]) == stamp
    data = snapshot["payload"]
    assert data["price"] is None and data["price_date"] is None
    assert [s["heading"] for s in data["sections"]] == ["Research Read", "Disclosure Activity"]
    assert "private_analysis" not in str(data)
    assert _ticker_batch_candidates(db, 1, include_existing=False) == []


def test_missing_pages_require_company_and_nonfuture_disclosure(db):
    tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
    db.add_all([TickerMeta(symbol=s, company_name=" " if s == "BLANK" else "Example")
                for s in ("EMPTY", "BLANK", "FUTURE", "OTHER", "VALID", "NEWER")])
    db.add_all([event(1, symbol="BLANK"), event(2, symbol="FUTURE", ts=tomorrow),
                event(3, symbol="OTHER", event_type="institutional_holding"),
                event(4, symbol="VALID"), event(5, symbol="NEWER"),
                event(6, symbol="NEWER", event_type="institutional_holding", ts=tomorrow)])
    db.commit()
    assert _ticker_batch_candidates(db, 250, include_existing=False) == ["VALID"]


def test_ambiguous_latest_event_is_not_disclosure_proof(db):
    stamp = datetime(2026, 1, 5, 10, 0, tzinfo=timezone.utc)
    db.add_all([TickerMeta(symbol="TIE", company_name="Example"),
                event(1, symbol="TIE", ts=stamp),
                event(2, symbol="TIE", ts=stamp, event_type="institutional_holding")])
    db.commit()
    assert _ticker_batch_candidates(db, 250, include_existing=False) == []


def test_disclosures_do_not_expand_batch_or_displace_equally_active_priced_symbol(db):
    db.add_all([TickerMeta(symbol="AAA", company_name="Unpriced"),
                TickerMeta(symbol="ZZZ", company_name="Priced"),
                PriceCache(symbol="ZZZ", date="2026-01-05", close=10),
                event(1, symbol="AAA"), event(2, symbol="ZZZ")])
    db.commit()
    assert _ticker_batch_candidates(db, 1, include_existing=False) == ["ZZZ"]
    assert _ticker_batch_candidates(db, 2, include_existing=False) == ["ZZZ", "AAA"]
    assert _ticker_batch_candidates(db, 2, include_existing=True) == ["ZZZ"]
