from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from app.jobs import refresh_shared_quotes as job
from app.models import Security


def test_retired_api_and_map_job_are_gone():
    from app.main import app

    assert "/api/market-pressure" not in app.openapi()["paths"]
    cron = (Path(__file__).resolve().parents[1] / "crontab").read_text()
    assert "market_pressure" not in cron
    assert cron.count("app.jobs.refresh_shared_quotes") == 1


@pytest.mark.parametrize("day,hour,minute,expected", [
    (28, 14, 29, False), (28, 14, 30, True), (28, 21, 15, True),
    (28, 21, 16, False), (27, 15, 5, False),
])
def test_market_window(day, hour, minute, expected):
    assert job.is_market_hours(datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc)) == expected


def test_closed_job_never_opens_database(monkeypatch):
    monkeypatch.setattr(job, "is_market_hours", lambda: False)
    monkeypatch.setattr(job, "SessionLocal", lambda: pytest.fail("opened database"))
    job.run()


def test_keep_memberships_without_falling_back_to_fmp(monkeypatch):
    calls = []
    monkeypatch.setattr(job, "SessionLocal", lambda: Session(create_engine("sqlite://")))
    monkeypatch.setattr(job, "is_market_hours", lambda: True)
    monkeypatch.setattr(job, "massive_stocks_selected", lambda: False)
    monkeypatch.setattr(job, "refresh_due_wikipedia_memberships", lambda db: calls.append("members") or [])
    monkeypatch.setattr(job, "get_current_prices_meta_db", lambda *a, **kw: pytest.fail("price provider"))
    job.run()
    assert calls == ["members"]


def test_shared_quotes_deduplicate_and_never_require_tiles_or_scores(monkeypatch):
    engine = create_engine("sqlite://")
    Security.__table__.create(engine)
    calls, statements = [], []
    monkeypatch.setattr(job, "massive_stocks_selected", lambda: True)
    monkeypatch.setattr(job, "active_index_membership_snapshot", lambda db, code:
                        SimpleNamespace(supported=True, symbols=["AAPL", "MSFT" if code == "sp500" else "NVDA"]))
    def quotes(db, symbols, **kwargs):
        calls.append(symbols)
        assert kwargs["max_network_fetch"] == len(symbols)
        assert kwargs["release_connection_before_fetch"]
        return {symbol: {} for symbol in symbols}
    monkeypatch.setattr(job, "get_current_prices_meta_db", quotes)
    with Session(engine) as db:
        db.add(Security(symbol="SPY", name="S&P ETF", asset_class="etf"))
        db.commit()
        event.listen(engine, "before_cursor_execute", lambda conn, cursor, sql, *args: statements.append(sql))
        assert job.refresh_shared_quotes(db) == {"symbols": 4, "quotes": 4}
    assert calls == [["AAPL", "MSFT", "NVDA", "SPY"]]
    assert len(statements) == 1 and statements[0].startswith("SELECT")
