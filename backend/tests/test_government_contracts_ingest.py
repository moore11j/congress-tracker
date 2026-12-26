from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.db import Base
from app.ingest.government_contracts import (
    ensure_government_contracts_schema,
    ingest_government_contracts,
    load_ticker_aliases,
    match_recipient_to_symbol,
    normalize_recipient_name,
    normalize_usaspending_award,
)
from app.ingest.project_government_contract_actions_to_events import project_government_contract_actions_to_events
from app.models import Event, GovernmentContract, GovernmentContractAction
from app.routers.events import list_events
from app.services.government_contracts import get_government_contracts_signal, get_government_contracts_summaries_for_symbols


def _engine():
    engine = create_engine("sqlite:///:memory:", future=True)
    Base.metadata.create_all(bind=engine)
    ensure_government_contracts_schema(engine)
    return engine


def _row(
    *,
    award_id: str = "AWD-1",
    recipient_name: str = "LOCKHEED MARTIN CORPORATION",
    amount: float = 5_500_000,
    description: str = "Mission systems support",
) -> dict:
    return {
        "Award ID": award_id,
        "Recipient Name": recipient_name,
        "Award Amount": amount,
        "Start Date": "2026-04-15",
        "End Date": "2027-04-14",
        "Awarding Agency": "Department of Defense",
        "Awarding Sub Agency": "Department of the Navy",
        "Funding Agency": "Department of Defense",
        "Funding Sub Agency": "Department of the Navy",
        "Description": description,
        "Contract Award Type": "DEFINITIVE CONTRACT",
        "Award Type": None,
        "generated_internal_id": f"CONT_AWD_{award_id}",
    }


def test_recipient_normalization_removes_suffixes_and_punctuation():
    assert normalize_recipient_name("The Boeing Company, Inc.") == "BOEING"


def test_alias_exact_matching_returns_symbol():
    aliases = load_ticker_aliases()
    matched = match_recipient_to_symbol("LOCKHEED MARTIN CORPORATION", aliases)
    assert matched is not None
    assert matched["symbol"] == "LMT"
    assert matched["mapping_method"] == "alias_exact"


def test_alias_safe_contains_matching_returns_symbol():
    aliases = load_ticker_aliases()
    matched = match_recipient_to_symbol("LOCKHEED MARTIN ROTARY AND MISSION SYSTEMS", aliases)
    assert matched is not None
    assert matched["symbol"] == "LMT"
    assert matched["mapping_method"] == "alias_contains"


def test_unmapped_recipient_returns_none():
    aliases = load_ticker_aliases()
    assert match_recipient_to_symbol("SMALL BUSINESS INNOVATION PARTNER", aliases) is None


def test_usaspending_response_normalization_maps_expected_fields():
    normalized = normalize_usaspending_award(_row(), load_ticker_aliases())
    assert normalized is not None
    assert normalized["symbol"] == "LMT"
    assert normalized["award_id"] == "AWD-1"
    assert normalized["award_amount"] == 5_500_000
    assert normalized["award_date"].isoformat() == "2026-04-15"
    assert normalized["source_url"].endswith("CONT_AWD_AWD-1")


def test_upsert_dedupes_same_award_id(monkeypatch):
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *a, **k: [])
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)

    rows = [_row(description="Mission systems support")]

    def fake_fetch(**_kwargs):
        return list(rows)

    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", fake_fetch)

    first = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )
    rows[0]["Description"] = "Updated mission systems support"
    second = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        contracts = db.execute(select(GovernmentContract)).scalars().all()

    assert first["inserted_count"] == 1
    assert second["updated_count"] == 1
    assert len(contracts) == 1
    assert contracts[0].description == "Updated mission systems support"


def test_funding_actions_dedupe_by_parent_award_and_modification(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *_args, **_kwargs: [])

    rows = [
        {
            **_row(award_id="AWD-ACTION", amount=42_046_676),
            "transactions": [
                {
                    "modification_number": "P00010",
                    "action_date": "2026-01-20",
                    "transaction_obligated_amount": 5_200_000,
                    "transaction_description": "F22 PROGRAM SUPPORT",
                    "action_type": "Funding",
                },
                {
                    "modification_number": "P00010",
                    "action_date": "2026-01-20",
                    "transaction_obligated_amount": 5_200_000,
                    "transaction_description": "F22 PROGRAM SUPPORT",
                    "action_type": "Funding",
                },
            ],
        }
    ]
    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", lambda **_kwargs: rows)

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        actions = db.execute(select(GovernmentContractAction)).scalars().all()
        events = db.execute(select(Event).where(Event.trade_type == "funding_action")).scalars().all()

    assert result["actions_inserted"] == 1
    assert len(actions) == 1
    assert actions[0].parent_award_id == "CONT_AWD_AWD-ACTION"
    assert actions[0].modification_number == "P00010"
    assert actions[0].action_date.isoformat() == "2026-01-20"
    assert actions[0].obligated_amount == 5_200_000
    assert actions[0].source_url == "https://www.usaspending.gov/award/CONT_AWD_AWD-ACTION"
    assert len(events) == 1
    assert events[0].amount_max == 5_200_000
    assert '"report_date": "2026-01-20"' in events[0].payload_json


def test_feed_government_contract_events_source_from_actions_not_parent_awards(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        "app.ingest.government_contracts.fetch_spending_by_award",
        lambda **_kwargs: [
            {
                **_row(award_id="AWD-FEED", amount=42_046_676, description="PARENT TOTAL DESCRIPTION"),
                "transactions": [
                    {
                        "modification_number": "P00010",
                        "action_date": "2026-01-20",
                        "transaction_obligated_amount": 5_200_000,
                        "transaction_description": "F22 PROGRAM SUPPORT",
                        "action_type": "Funding",
                    },
                ],
            }
        ],
    )

    ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        page = list_events(db=db, event_type="government_contract", limit=10, enrich_prices=False, payload_mode="full")

    assert len(page.items) == 1
    item = page.items[0]
    assert item.event_type == "government_contract"
    assert item.amount_max == 5_200_000
    assert item.payload["report_date"] == "2026-01-20"
    assert item.payload["modification_number"] == "P00010"
    assert item.payload["description"] == "F22 PROGRAM SUPPORT"
    assert item.payload["source_url"] == "https://www.usaspending.gov/award/CONT_AWD_AWD-FEED"
    assert item.payload["award_id"] != "AWD-FEED"


def test_projector_inserts_events_from_actions_and_is_idempotent():
    engine = _engine()

    with Session(engine) as db:
        db.add(
            GovernmentContract(
                id=501,
                award_id="PARENT-TOTAL",
                dedupe_key="parent-total",
                symbol="LMT",
                recipient_name="Lockheed Martin Corp",
                raw_recipient_name="Lockheed Martin Corp",
                award_date=datetime(2026, 1, 1, tzinfo=timezone.utc).date(),
                award_amount=42_046_676,
                awarding_agency="Department of Defense",
                source="usaspending",
                mapping_method="alias_exact",
                mapping_confidence=1.0,
                payload_json="{}",
            )
        )
        db.add(
            GovernmentContractAction(
                id=601,
                parent_award_id="CONT_AWD_FA861125F0036_9700_FA861122D0001_9700",
                modification_number="P00010",
                dedupe_key="action-p00010",
                symbol="LMT",
                recipient_name="Lockheed Martin Corp",
                company_name="Lockheed Martin Corp",
                awarding_agency="Department of Defense",
                awarding_sub_agency="Department of the Air Force",
                action_date=datetime(2026, 1, 20, tzinfo=timezone.utc).date(),
                obligated_amount=5_200_000,
                description="F22 PROGRAM SUPPORT",
                action_type="Funding",
                source_url="https://www.usaspending.gov/award/CONT_AWD_FA861125F0036_9700_FA861122D0001_9700",
                source="usaspending",
                payload_json="{}",
            )
        )
        db.commit()

        first = project_government_contract_actions_to_events(db)
        db.commit()
        second = project_government_contract_actions_to_events(db)
        db.commit()
        page = list_events(db=db, mode="government_contracts", limit=10, enrich_prices=False, payload_mode="full")
        alias_page = list_events(db=db, event_type="gov_contract", limit=10, enrich_prices=False)
        events = db.execute(select(Event).where(Event.event_type == "government_contract")).scalars().all()

    assert first["events_inserted"] == 1
    assert second["events_inserted"] == 0
    assert len(events) == 1
    assert len(page.items) == 1
    assert len(alias_page.items) == 1
    item = page.items[0]
    assert item.payload["external_id"] == "usaspending:CONT_AWD_FA861125F0036_9700_FA861122D0001_9700:P00010"
    assert item.payload["company_name"] == "Lockheed Martin Corp"
    assert item.payload["report_date"] == "2026-01-20"
    assert item.amount_max == 5_200_000


def test_government_contract_feed_ignores_trade_only_filters():
    engine = _engine()

    with Session(engine) as db:
        db.add(
            GovernmentContractAction(
                parent_award_id="CONT_AWD_FILTER_TEST",
                modification_number="P00010",
                dedupe_key="action-filter-test",
                symbol="PLTR",
                recipient_name="Palantir Technologies Inc.",
                company_name="Palantir Technologies Inc.",
                awarding_agency="Department of Defense",
                awarding_sub_agency="Department of the Army",
                action_date=datetime(2026, 1, 20, tzinfo=timezone.utc).date(),
                obligated_amount=5_200_000,
                description="Program support",
                action_type="Funding",
                source_url="https://www.usaspending.gov/award/CONT_AWD_FILTER_TEST",
                source="usaspending",
                payload_json="{}",
            )
        )
        db.commit()
        project_government_contract_actions_to_events(db)
        db.commit()

        page = list_events(
            db=db,
            event_type="government_contract",
            member="Pelosi",
            role="CEO",
            trade_type="sale",
            limit=10,
            enrich_prices=False,
            debug=True,
        )

    assert len(page.items) == 1
    assert page.items[0].symbol == "PLTR"
    assert page.debug is not None
    assert "member" not in page.debug.applied_filters
    assert "role" not in page.debug.applied_filters
    assert "trade_type" not in page.debug.applied_filters


def test_no_fake_action_rows_created_without_transaction_history(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", lambda **_kwargs: [_row(award_id="AWD-NO-ACTIONS")])
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *_args, **_kwargs: [])

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        action_count = db.execute(select(GovernmentContractAction)).scalars().all()
        contracts = db.execute(select(GovernmentContract)).scalars().all()
        page = list_events(db=db, event_type="government_contract", limit=10, enrich_prices=False)

    assert result["inserted_count"] == 1
    assert result["actions_inserted"] == 0
    assert len(action_count) == 0
    assert len(contracts) == 1
    assert page.items == []


def test_targeted_symbol_mode_uses_aliases(monkeypatch):
    captured_terms: list[str | None] = []

    def fake_fetch(*, recipient_search_text=None, **_kwargs):
        captured_terms.append(recipient_search_text)
        return []

    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", fake_fetch)

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT", "RTX"],
        dry_run=True,
        verbose=False,
        enforce_guardrail=False,
    )

    assert result["mode"] == "targeted"
    assert any(term and "LOCKHEED MARTIN" in term.upper() for term in captured_terms)
    assert any(term and "RTX" in term.upper() for term in captured_terms)


def test_targeted_ingest_persists_each_alias_before_fetching_the_next(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr(
        "app.ingest.government_contracts.aliases_for_symbols",
        lambda _symbols, _aliases: {"LMT": ["FIRST ALIAS", "SECOND ALIAS"]},
    )
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *_args, **_kwargs: [])
    fetch_count = 0

    def fake_fetch(*, recipient_search_text=None, **_kwargs):
        nonlocal fetch_count
        fetch_count += 1
        if recipient_search_text == "FIRST ALIAS":
            return [_row(award_id="AWD-STREAMED")]
        with Session(engine) as db:
            persisted = db.execute(select(GovernmentContract)).scalars().all()
        assert [contract.award_id for contract in persisted] == ["AWD-STREAMED"]
        return []

    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", fake_fetch)

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
        batch_size=100,
        sleep_ms=0,
    )

    assert fetch_count == 2
    assert result["inserted_count"] == 1


def test_award_search_failure_is_partial_and_continues(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *_args, **_kwargs: [])

    def fake_fetch(*, recipient_search_text=None, **_kwargs):
        if recipient_search_text and "LOCKHEED" in recipient_search_text.upper():
            raise TimeoutError("usaspending timed out")
        return [_row(award_id="AWD-RTX", recipient_name="RTX CORPORATION", amount=8_000_000)]

    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", fake_fetch)

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT", "RTX"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        contracts = db.execute(select(GovernmentContract)).scalars().all()

    assert result["status"] == "partial"
    assert result["error_count"] >= 1
    assert result["errors"][0]["stage"] == "award_search"
    assert result["inserted_count"] >= 1
    assert {contract.symbol for contract in contracts} == {"RTX"}


def test_transaction_history_failure_is_partial_and_keeps_parent_award(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr("app.ingest.government_contracts.fetch_spending_by_award", lambda **_kwargs: [_row()])
    monkeypatch.setattr(
        "app.ingest.government_contracts.fetch_award_transaction_history",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(TimeoutError("transaction endpoint timed out")),
    )

    result = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        contracts = db.execute(select(GovernmentContract)).scalars().all()
        actions = db.execute(select(GovernmentContractAction)).scalars().all()

    assert result["status"] == "partial"
    assert result["error_count"] == 1
    assert result["errors"][0]["stage"] == "transaction_history"
    assert result["inserted_count"] == 1
    assert len(contracts) == 1
    assert actions == []


def test_aggregate_summary_sees_ingested_rows(monkeypatch):
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr(
        "app.ingest.government_contracts.fetch_spending_by_award",
        lambda **_kwargs: [_row(award_id="AWD-LMT", recipient_name="LOCKHEED MARTIN CORPORATION", amount=12_000_000)],
    )

    ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=False,
    )

    with Session(engine) as db:
        summaries = get_government_contracts_summaries_for_symbols(
            db,
            ["LMT", "RTX"],
            lookback_days=365,
            min_amount=1_000_000,
        )

    assert summaries["LMT"]["active"] is True
    assert summaries["LMT"]["contract_count"] == 1
    assert summaries["LMT"]["total_award_amount"] == 12_000_000
    assert summaries["RTX"]["active"] is False


def test_government_contracts_signal_is_neutral_without_contracts():
    engine = _engine()

    with Session(engine) as db:
        db.add(
            GovernmentContract(
                id=190,
                award_id="AWD-190",
                dedupe_key="dedupe-190",
                symbol="LMT",
                recipient_name="Lockheed Martin",
                raw_recipient_name="Lockheed Martin",
                award_date=(datetime.now(timezone.utc) - timedelta(days=20)).date(),
                award_amount=8_000_000,
                awarding_agency="Department of Defense",
                source="usaspending",
                mapping_method="alias_exact",
                mapping_confidence=1.0,
                payload_json="{}",
            )
        )
        db.commit()
        assert get_government_contracts_signal(db, "NONE")["active"] is None
        signal = get_government_contracts_signal(db, "MSFT", lookback_days=365, min_amount=1_000_000)

    assert signal["active"] is False
    assert signal["direction"] == "neutral"
    assert signal["score_contribution"] == 0


def test_government_contracts_signal_uses_amount_tiers_without_recency_boost():
    engine = _engine()
    scenarios = [
        ("ONE", 1_000_000, 5),
        ("TEN", 10_000_000, 10),
        ("FIFTY", 50_000_000, 15),
        ("BIG", 250_000_000, 20),
    ]

    with Session(engine) as db:
        for index, (symbol, amount, _) in enumerate(scenarios, start=1):
            db.add(
                GovernmentContract(
                    id=index,
                    award_id=f"AWD-{symbol}",
                    dedupe_key=f"dedupe-{symbol}",
                    symbol=symbol,
                    recipient_name=f"{symbol} Recipient",
                    raw_recipient_name=f"{symbol} Recipient",
                    award_date=(datetime.now(timezone.utc) - timedelta(days=45)).date(),
                    award_amount=amount,
                    awarding_agency="Department of Defense",
                    source="usaspending",
                    mapping_method="alias_exact",
                    mapping_confidence=1.0,
                    payload_json="{}",
                )
            )
        db.commit()

        for symbol, _amount, expected_score in scenarios:
            signal = get_government_contracts_signal(db, symbol, lookback_days=365, min_amount=1_000_000)
            assert signal["active"] is True
            assert signal["direction"] == "bullish"
            assert signal["score_contribution"] == expected_score


def test_recent_large_government_contract_caps_score_at_twenty():
    engine = _engine()

    with Session(engine) as db:
        db.add(
            GovernmentContract(
                id=300,
                award_id="AWD-CAP",
                dedupe_key="dedupe-cap",
                symbol="CAP",
                recipient_name="CAP Recipient",
                raw_recipient_name="CAP Recipient",
                award_date=(datetime.now(timezone.utc) - timedelta(days=3)).date(),
                award_amount=300_000_000,
                awarding_agency="Department of Defense",
                source="usaspending",
                mapping_method="alias_exact",
                mapping_confidence=1.0,
                payload_json="{}",
            )
        )
        db.commit()

        signal = get_government_contracts_signal(db, "CAP", lookback_days=365, min_amount=1_000_000)

    assert signal["active"] is True
    assert signal["direction"] == "bullish"
    assert signal["score_contribution"] == 20


def test_guardrail_blocks_second_contract_run_within_twelve_hours(monkeypatch):
    monkeypatch.setattr("app.ingest.government_contracts.fetch_award_transaction_history", lambda *a, **k: [])
    engine = _engine()
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr("app.ingest.government_contracts.SessionLocal", testing_session)
    monkeypatch.setattr(
        "app.ingest.government_contracts.fetch_spending_by_award",
        lambda **_kwargs: [_row(award_id="AWD-GUARD")],
    )

    first = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=True,
    )
    second = ingest_government_contracts(
        lookback_days=30,
        min_award_amount=1_000_000,
        limit=100,
        max_pages=1,
        symbols=["LMT"],
        dry_run=False,
        verbose=False,
        enforce_guardrail=True,
    )

    assert first["status"] == "ok"
    assert second["status"] == "guarded_skip"


def test_future_contracts_are_excluded_from_summary_agency_and_paginated_details():
    from app.services.government_contracts import get_government_contracts_for_symbol, _government_contracts_score_contribution

    today = datetime.now(timezone.utc).date()
    engine = _engine()
    with Session(engine) as db:
        for index, day, amount, agency in [
            (1, today, 1_000_000, "Department of Defense"),
            (2, today + timedelta(days=1), 1_400_000_000, "Future agency"),
            (3, today - timedelta(days=31), 50_000_000, "Old agency"),
        ]:
            db.add(GovernmentContract(
                id=index, award_id=f"BOEING-{index}", dedupe_key=f"BA-{index}", symbol="BA",
                recipient_name="Boeing", raw_recipient_name="Boeing", award_date=day,
                award_amount=amount, awarding_agency=agency, source="usaspending",
                mapping_method="alias_exact", mapping_confidence=1.0, payload_json="{}",
            ))
        db.commit()
        summary = get_government_contracts_summaries_for_symbols(db, ["BA"], lookback_days=30)["BA"]
        details = get_government_contracts_for_symbol(db, "BA", lookback_days=30, limit=1)
    assert summary["contract_count"] == 1
    assert summary["total_award_amount"] == 1_000_000
    assert summary["latest_award_date"] == today.isoformat()
    assert summary["top_agency"] == "Department of Defense"
    assert details["total"] == 1
    assert details["has_next"] is False
    assert [row["contract_id"] for row in details["items"]] == ["BOEING-1"]
    assert _government_contracts_score_contribution(total_award_amount=1_400_000_000, latest_award_date=(today + timedelta(days=1)).isoformat()) == 0


def test_contract_end_date_is_not_used_as_an_award_date():
    from app.ingest.government_contracts import normalize_usaspending_award

    row = _row()
    row["Start Date"] = None
    row["End Date"] = "2030-01-31"
    assert normalize_usaspending_award(row, load_ticker_aliases()) is None


def test_daily_contract_resume_uses_committed_fingerprints_and_reconciles_corrections(monkeypatch):
    from types import SimpleNamespace
    from app.ingest import government_contracts as gc
    from app.models import AppSetting
    import json
    import pytest
    engine = _engine()
    monkeypatch.setattr(gc, "SessionLocal", sessionmaker(bind=engine, autoflush=False))
    monkeypatch.setattr(gc, "aliases_for_symbols", lambda *a: {"LMT": ["FIRST", "SECOND"]})
    saved = []
    cp = SimpleNamespace(kind="contracts_daily_v1", cycle="c", read=lambda: saved[-1] if saved else None,
                         save=lambda s: saved.append(json.loads(json.dumps(s))))
    clock = [100.]
    monkeypatch.setattr(gc, "time_module", SimpleNamespace(time=lambda: clock[0], perf_counter=lambda: clock[0]))
    rows = [_row(award_id="A1"), _row(award_id="A2", amount=7_250_000)]
    seen = []

    def fetch(**kw):
        return rows if kw['recipient_search_text'] == "FIRST" else [rows[0], _row(award_id="A1", description="Correction")]

    def history(key, **kw):
        seen.append(key)
        if len(seen) == 1:
            clock[0] += 61
        return []

    monkeypatch.setattr(gc, "fetch_spending_by_award", fetch)
    monkeypatch.setattr(gc, "fetch_award_transaction_history", history)
    args = dict(checkpoint=cp, client=SimpleNamespace(), symbols=["LMT"], lookback_days=30, sleep_ms=0)
    assert gc.ingest_government_contracts(**args)['status'] == 'yielded'
    with Session(engine) as db:
        assert len(list(db.scalars(select(GovernmentContract)))) == 1
        assert db.get(AppSetting, gc.CONTRACT_INGEST_LAST_RUN_AT_KEY) is None
    with pytest.raises(ValueError, match='continuation'):
        gc.ingest_government_contracts(**args, limit=3)
    rows.reverse()
    result = gc.ingest_government_contracts(**args)
    assert result['status'] == 'ok' and result['duplicate_awards'] == 1
    assert result['inserted_count'] == 2 and result['updated_count'] == 1 and len(seen) == 3
    with Session(engine) as db:
        first = db.scalar(select(GovernmentContract).where(GovernmentContract.award_id == 'A1'))
        assert first.description == 'Correction'
        assert json.loads(db.get(Event, first.event_id).payload_json)['description'] == 'Correction'
        assert db.get(AppSetting, gc.CONTRACT_INGEST_LAST_RUN_AT_KEY) is not None


def test_daily_contract_timeout_and_exit_status(monkeypatch):
    import pytest
    from app.ingest import government_contracts as gc
    from app.ingest_run import _payload_exit_code
    session = gc.SpendingSession(0)
    with pytest.raises(gc.ImportDeadline):
        session.post(gc.USA_SPENDING_ENDPOINT)
    for status, expected in [('partial', 1), ('yielded', 75), ('ok', 0), ('guarded_skip', 0)]:
        assert _payload_exit_code({'job': 'government-contracts-daily', 'government_contracts': {'status': status}}) == expected


def test_identical_replay_preserves_contract_updated_at(monkeypatch):
    from app.ingest import government_contracts as gc
    from sqlalchemy import event
    db_engine = _engine()
    monkeypatch.setattr(gc, "SessionLocal", sessionmaker(bind=db_engine, autoflush=False))
    monkeypatch.setattr(gc, "fetch_spending_by_award", lambda **kw: [_row()])
    monkeypatch.setattr(gc, "fetch_award_transaction_history", lambda *a, **kw: [])
    args = dict(enforce_guardrail=False, sleep_ms=0)
    gc.ingest_government_contracts(**args)
    writes = []
    @event.listens_for(db_engine, 'after_cursor_execute')
    def record(conn, cursor, statement, *args):
        sql = statement.lower()
        if cursor.rowcount != 0 and sql.startswith(("update government_contracts ", "insert into government_contracts ")):
            writes.append(sql)
    assert gc.ingest_government_contracts(**args)['skipped_count'] == 1
    assert not writes


def test_reuse_session_retry_only_transient_reads(monkeypatch):
    from app.ingest import government_contracts as gc
    import requests
    import pytest
    calls = []
    monkeypatch.setattr(gc.time_module, 'sleep', lambda seconds: calls.append(seconds))
    def transient(self, url, **kwargs):
        calls.append(kwargs['timeout'])
        raise requests.Timeout()
    monkeypatch.setattr(requests.Session, 'post', transient)
    with gc.SpendingSession(float('inf')) as client:
        with pytest.raises(requests.Timeout):
            client.post(gc.USA_SPENDING_ENDPOINT)
    assert calls == [(5, 15), 2, (5, 15)]


def test_truncated_contract_body_replays_only_interrupted_page(monkeypatch):
    from app.ingest import government_contracts as gc
    import requests
    import json
    from urllib3.exceptions import ProtocolError

    class CutOff:
        def stream(self, *args, **kwargs):
            yield b'{"results":[{"id":999}'
            raise ProtocolError("Connection broken: IncompleteRead")

    pages = []
    sleeps = []
    monkeypatch.setattr(gc.time_module, "sleep", sleeps.append)

    def send(self, request, **kwargs):
        page = json.loads(request.body)["page"]
        pages.append(page)
        response = requests.Response()
        response.status_code = 200
        if pages == [1, 2]:
            response.raw = CutOff()
        else:
            response._content = json.dumps({"results": [{"id": page}],
                                            "page_metadata": {"hasNext": page == 1}}).encode()
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    with gc.SpendingSession(float("inf")) as client:
        assert gc.fetch_award_transaction_history("TEST", client=client) == [{"id": 1}, {"id": 2}]
    assert pages == [1, 2, 2] and sleeps == [2]


def test_truncated_contract_body_obeys_deadline_and_retry_limit(monkeypatch):
    from app.ingest import government_contracts as gc
    import requests
    import pytest

    calls = []
    monkeypatch.setattr(gc.time_module, "sleep", lambda t: calls.append(t))

    def fail(self, url, **kwargs):
        calls.append("cut")
        raise requests.exceptions.ChunkedEncodingError("truncated")

    monkeypatch.setattr(requests.Session, "post", fail)
    for deadline in (float("inf"), gc.time_module.time() + 15):
        with gc.SpendingSession(deadline) as client, pytest.raises(requests.exceptions.ChunkedEncodingError):
            gc.fetch_award_transaction_history("TEST", client=client)
    assert calls == ["cut", 2, "cut", "cut"]


def test_contract_http_responses_are_not_retried(monkeypatch):
    from app.ingest import government_contracts as gc
    import requests
    import pytest

    calls = []

    def reject(self, url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.status_code = status
        return response

    monkeypatch.setattr(requests.Session, "post", reject)
    for status in (403, 429, 500):
        with gc.SpendingSession(float("inf")) as client, pytest.raises(requests.HTTPError):
            gc.fetch_award_transaction_history("TEST", client=client)
    assert calls == [gc.USA_SPENDING_TRANSACTIONS_ENDPOINT] * 3


def test_large_truncated_first_history_page_shrinks_and_checks_continuity(monkeypatch):
    from app.ingest import government_contracts as gc
    import requests
    import pytest
    from unittest.mock import Mock

    calls = []
    monkeypatch.setattr(gc.time_module, "sleep", lambda t: None)

    def page(self, url, **kwargs):
        params = kwargs["json"]
        calls.append((params["page"], params["limit"]))
        if params["limit"] == 5000:
            raise requests.exceptions.ChunkedEncodingError("IncompleteRead")
        first = params["page"] == 1
        response = Mock()
        response.json.return_value = {
            "results": [{"id": i} for i in range(125)] if first else [{"id": last}],
            "page_metadata": {"page": params["page"], "hasNext": first},
        }
        return response

    monkeypatch.setattr(requests.Session, "post", page)
    with gc.SpendingSession(float("inf")) as client:
        last = 125
        rows = gc.fetch_award_transaction_history("TEST", client=client)
        assert [r["id"] for r in rows] == list(range(126))
        assert calls == [(1, 5000), (1, 125), (2, 125)]
        last = 1
        with pytest.raises(ValueError, match="Ambiguous"):
            gc.fetch_award_transaction_history("TEST", client=client)
        with pytest.raises(ValueError, match="Incomplete"):
            gc.fetch_award_transaction_history("TEST", client=client, max_pages=1)


def test_reduced_history_handles_long_awards_without_relaxing_explicit_caps(monkeypatch):
    import pytest
    import requests
    from unittest.mock import Mock
    from app.ingest import government_contracts as gc

    calls = []
    monkeypatch.setattr(gc.time_module, "sleep", lambda seconds: None)

    def fetch(self, url, **kwargs):
        request = kwargs["json"]
        page, limit = request["page"], request["limit"]
        calls.append((page, limit))
        if limit == 5000:
            raise requests.exceptions.ChunkedEncodingError("IncompleteRead")
        start = (page - 1) * limit
        response = Mock()
        response.json.return_value = {
            "results": [{"id": i} for i in range(start, min(start + limit, size))],
            "page_metadata": {"page": page, "hasNext": start + limit < size},
        }
        return response

    monkeypatch.setattr(requests.Session, "post", fetch)
    with gc.SpendingSession(float("inf")) as client:
        size = 1667
        rows = gc.fetch_award_transaction_history("TEST", client=client)
        assert [row["id"] for row in rows] == list(range(size))
        assert calls == [(1, 5000)] + [(i, 125) for i in range(1, 15)]
        with pytest.raises(ValueError, match="Incomplete"):
            gc.fetch_award_transaction_history("TEST", client=client, max_pages=10)
        assert calls[-1] == (10, 125)
        size = 5000
        assert len(gc.fetch_award_transaction_history("TEST", client=client)) == size
        size += 1
        with pytest.raises(ValueError, match="Incomplete"):
            gc.fetch_award_transaction_history("TEST", client=client)
        assert calls[-1] == (40, 125)


def test_reduced_history_pages_by_modification_and_restores_date_order(monkeypatch):
    from unittest.mock import Mock
    import requests
    from app.ingest import government_contracts as gc

    calls = []
    monkeypatch.setattr(gc.time_module, "sleep", lambda seconds: None)

    def fetch(self, url, **kwargs):
        query = kwargs["json"]
        calls.append((query["page"], query["sort"], query["order"]))
        if query["limit"] == 5000:
            raise requests.exceptions.ChunkedEncodingError("truncated")
        first = query["page"] == 1
        # Date pagination repeats a boundary ID. Modification order returns
        # every ID once, including a late correction with a newer date.
        ids = range(125) if first else [125 if query["sort"] == "modification_number" else 124]
        response = Mock()
        response.json.return_value = {
            "results": [{"id": i, "action_date": "2026-12-23" if i == 125 else "2026-12-20"} for i in ids],
            "page_metadata": {"page": query["page"], "hasNext": first},
        }
        return response

    monkeypatch.setattr(requests.Session, "post", fetch)
    with gc.SpendingSession(float("inf")) as client:
        rows = gc.fetch_award_transaction_history("TEST", client=client)
    assert calls == [(1, "action_date", "desc"), (1, "modification_number", "desc"),
                     (2, "modification_number", "desc")]
    assert [row["id"] for row in rows] == [125, *range(125)]
