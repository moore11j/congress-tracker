"""Independent provider-contract regressions, including the retained NBIS incident."""
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from app.models import PriceCache
from app.services import price_lookup as prices
from app.services.massive_session_dates import daily_session_date
REAL_EXPECTED_LATEST = prices.get_expected_latest_market_date


def stamp(local):
    return int(datetime.fromisoformat(local).replace(tzinfo=ZoneInfo("America/New_York")).timestamp()*1000)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("STOCK_PRICE_PROVIDER", "massive")
    monkeypatch.setenv("MASSIVE_API_KEY", "test-only")
    monkeypatch.setattr(prices, "_is_foreground_request_context", lambda: False)
    monkeypatch.setattr(prices.requests, "get", lambda *a, **k: pytest.fail("Unexpected provider request"))
    monkeypatch.setattr(prices, "get_expected_latest_market_date", lambda **kwargs: date(2027,12,31))


@pytest.mark.parametrize("raw,expected", [
    (1796360400000,"2026-12-04"),
    (1796608800000,"2026-12-07"),
    (stamp("2026-12-07T21:00:00"),"2026-12-08"),
    (stamp("2027-03-14T21:00:00"),"2027-03-15"),
    (stamp("2027-11-07T21:00:00"),"2027-11-08"),
])
def test_exchange_session_boundary_and_dst(raw,expected):
    assert daily_session_date(raw).isoformat()==expected


@pytest.mark.parametrize("local", ["2026-12-06T21:00:01", "2026-12-07T00:00:00", "2026-12-07T16:00:00"])
def test_new_contract_rejects_unrecognized_daily_window(local):
    with pytest.raises(ValueError):daily_session_date(stamp(local))


@pytest.mark.parametrize("raw", [True, float("nan"), float("inf"), -1, 1796608800000.5])
def test_invalid_timestamp_never_becomes_a_day(raw):
    with pytest.raises(ValueError):daily_session_date(raw)


@pytest.mark.parametrize("local", ["2026-12-11T21:00:00", "2026-12-24T21:00:00", "2026-12-31T21:00:00"])
def test_weekend_and_holiday_not_rolled_forward(local):
    with pytest.raises(ValueError):prices._massive_daily_date(stamp(local))


def test_prior_conventions_are_preserved():
    raw=int(datetime(2026,10,6,tzinfo=timezone.utc).timestamp()*1000)
    assert daily_session_date(raw,legacy_timezone="UTC")==date(2026,10,6)
    assert daily_session_date(raw)==date(2026,10,5)


def test_all_daily_readers_agree_on_monday_and_preserve_friday():
    payload={"results":[{"t":1796360400000,"c":101.65,"v":28457975.186366},
                        {"t":1796608800000,"c":93.71,"v":20922632.067769}]}
    closes=prices._extract_close_series_from_massive_payload(payload,"2026-12-04","2026-12-07")
    volumes=prices._extract_volume_series_from_massive_payload(payload,"2026-12-04","2026-12-07")
    bars=prices._extract_price_bars_from_massive_payload(payload,"2026-12-04","2026-12-07")
    assert closes=={"2026-12-04":101.65,"2026-12-07":93.71}
    assert list(volumes)==list(bars)==list(closes)
    assert bars["2026-12-07"].volume==20922632.067769
    assert prices._extract_close_series_from_massive_payload(payload,"2026-12-07","2026-12-07")=={"2026-12-07":93.71}


def test_selected_path_caches_correct_day_and_excludes_unfinished_session(monkeypatch):
    rows=[{"t":1796360400000,"c":101.65,"v":28457975.186366},
          {"t":1796608800000,"c":93.71,"v":20922632.067769}]
    monkeypatch.setattr(prices.MassiveStocksClient,"bars",lambda *a,**k:rows)
    monkeypatch.setattr(prices,"get_expected_latest_market_date",lambda **kwargs:date(2026,12,4))
    bars,_=prices._selected_massive_bars("NBIS","2026-12-04","2026-12-07",adjusted=True)
    assert list(bars)==["2026-12-04"]
    monkeypatch.setattr(prices,"get_expected_latest_market_date",lambda **kwargs:date(2026,12,7))
    engine=create_engine("sqlite://")
    PriceCache.__table__.create(engine)
    with Session(engine) as db:
        result=prices.get_eod_close_with_meta(db,"NBIS","2026-12-07")
        assert result["price_date"]=="2026-12-07"
        assert result["close"]==93.71
        assert db.get(PriceCache,("NBIS","2026-12-06")) is None
        assert db.get(PriceCache,("NBIS","2026-12-07")).close==93.71
    engine.dispose()


def test_new_duplicate_window_is_rejected(monkeypatch):
    monkeypatch.setattr(prices.MassiveStocksClient,"bars",lambda *a,**k:[
        {"t":1796608800000,"c":93.71},{"t":1796608800000,"c":94}])
    assert prices._selected_massive_bars("NBIS","2026-12-04","2026-12-07",adjusted=True)==({},None)


def test_new_year_saturday_does_not_close_prior_friday():
    assert prices._massive_daily_date(stamp('2027-12-30T21:00:00'))=='2027-12-31'


def test_suspect_sunday_cannot_leak_monday_into_historical_asof(monkeypatch):
    monkeypatch.setattr(prices,'_is_foreground_request_context',lambda:True)
    engine=create_engine('sqlite://');PriceCache.__table__.create(engine)
    with Session(engine) as db:
        db.add_all([PriceCache(symbol='NBIS',date=d,close=c,price_source='massive',adjustment_status='split_adjusted_price_return')
            for d,c in [('2026-12-04',101.65),('2026-12-06',93.71),('2026-12-07',93.71)]])
        db.commit()
        result=prices.get_eod_close_with_meta(db,'NBIS','2026-12-06')
        assert result['close']==101.65 and result['price_date']=='2026-12-04'
        series=prices.get_eod_close_series(db,'NBIS','2026-12-04','2026-12-07')
        assert '2026-12-06' not in series
        assert prices.get_close_for_date_or_prior('2026-12-06',series,sorted(series))==101.65
        assert db.get(PriceCache,('NBIS','2026-12-06')) is not None
    engine.dispose()


def test_fallback_daily_paths_do_not_accept_unfinished_or_conflicting_bars(monkeypatch):
    payload={'results':[{'t':1796608800000,'c':93.71,'v':100},{'t':1796608800000,'c':94,'v':101}]}
    assert prices._extract_close_series_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
    assert prices._extract_volume_series_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
    assert prices._extract_price_bars_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
    monkeypatch.setattr(prices,'get_expected_latest_market_date',lambda **kwargs:date(2026,12,4))
    payload['results']=payload['results'][:1]
    assert prices._extract_close_series_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}


def test_actual_new_daily_completion_cutoff_preserves_live_quote_independence(monkeypatch):
    monkeypatch.setenv('PRICE_HISTORY_EOD_READY_HOUR_ET','18')
    before=datetime(2026,12,8,1,14,tzinfo=timezone.utc)
    after=datetime(2026,12,8,1,15,tzinfo=timezone.utc)
    assert REAL_EXPECTED_LATEST(before)==date(2026,12,4)
    assert REAL_EXPECTED_LATEST(after)==date(2026,12,7)


def test_massive_fallback_obeys_own_completion_when_fmp_is_selected(monkeypatch):
    monkeypatch.setenv('STOCK_PRICE_PROVIDER','fmp')
    monkeypatch.setenv('PRICE_HISTORY_EOD_READY_HOUR_ET','18')
    now=datetime(2026,12,7,23,30,tzinfo=timezone.utc)
    assert REAL_EXPECTED_LATEST(now)==date(2026,12,7)
    assert REAL_EXPECTED_LATEST(now,provider='massive')==date(2026,12,4)
    monkeypatch.setattr(prices,'get_expected_latest_market_date',
        lambda **kwargs: REAL_EXPECTED_LATEST(now,**kwargs))
    payload={'results':[{'t':1796608800000,'c':93.71,'v':100}]}
    assert prices._extract_close_series_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
    assert prices._extract_volume_series_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
    assert prices._extract_price_bars_from_massive_payload(payload,'2026-12-07','2026-12-07')=={}
