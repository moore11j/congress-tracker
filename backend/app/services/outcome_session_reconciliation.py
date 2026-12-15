"""Offline, operator-reviewed supplements for existing public outcome anchors.

No network, automatic invocation, cache writes or commits. The reviewer checks
the original evidence, exchange identity, split series and rights externally
and approves the digest of the entire dry run. Call in a fresh transaction.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re

from sqlalchemy import select

from app.models import ConfirmationScoreSnapshot as Snapshot, OutcomeEntry, OutcomeHorizonObservation as Observation, PriceCache
from app.services.outcome_integrity import (
    executable_session, OUTCOME_AUDIT_VERSION, OUTCOME_HORIZONS, OUTCOME_RETURN_METHODOLOGY,
    as_utc, market_close_at, market_open_at, materialize_outcome_horizons,
)
from app.services.outcome_ledger import _project_directional_outcome_events
from app.services.price_lookup import is_market_trading_day

BASIS = "split_adjusted_price_return"


def _digest(value):
    return hashlib.sha256(json.dumps(value, allow_nan=False, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def _session(day):
    while not is_market_trading_day(day):
        day += timedelta(days=1)
    return day


def _anchor_issue(entry):
    expected = executable_session(entry.qualifying_event_at)
    if (entry.entry_session_date != expected or as_utc(entry.entry_price_at) != market_open_at(expected)
            or as_utc(entry.benchmark_entry_price_at) != market_open_at(expected)):
        return "entry_session_conflict"
    if (entry.methodology_version != OUTCOME_RETURN_METHODOLOGY or entry.audit_version != OUTCOME_AUDIT_VERSION
            or entry.adjustment_type != BASIS or entry.entry_price_type != "official_open"
            or entry.benchmark_symbol != "SPY"):
        return "methodology_conflict"
    return None


def _prices(records, as_of):
    prices = {}
    for row in records:
        day = date.fromisoformat(row["day"])
        kind = row["kind"]
        key = row["symbol"], day, kind
        if key in prices or kind not in ("open", "close") or not is_market_trading_day(day) or day > as_of:
            raise ValueError("Duplicate or invalid exchange session")
        if (row["price_type"] != "official_" + kind or row["source"] != "listing_exchange"
                or row["exchange"] != row["listing_exchange"] or not re.fullmatch("[A-Z0-9]{4}", row["exchange"])
                or row["basis"] != BASIS or row["final"] is not True
                or row["rights_reference"].strip() == "" or not row["instrument_id"].strip()
                or not all(re.fullmatch("[0-9a-f]{64}", row[k]) for k in ("evidence_sha256", "basis_sha256"))):
            raise ValueError("Unqualified price evidence")
        try:
            value = Decimal(str(row["value"]))
        except InvalidOperation as exc:
            raise ValueError("Invalid price") from exc
        if not value.is_finite() or not Decimal("0") < value < Decimal("1e12") or float(value) <= 0:
            raise ValueError("Invalid price")
        prices[key] = (row, value)
    return prices


def _verified_rows(entry, target, prices):
    rows = {}
    for symbol, frozen in ((entry.ticker_at_time, entry.entry_price), ("SPY", entry.benchmark_entry_price)):
        start = prices.get((symbol, entry.entry_session_date, "open"))
        finish = prices.get((symbol, target, "close"))
        if start is None or finish is None:
            return {}, "missing_official_price"
        first, opened = start
        last, closed = finish
        if first["instrument_id"] != last["instrument_id"] or first["basis_sha256"] != last["basis_sha256"]:
            return {}, "identity_or_split_conflict"
        if opened != Decimal(str(frozen)):
            return {}, "frozen_open_conflict"
        # Transient objects only. Never overwrite a shared historical bar.
        source = "official-session:" + _digest([first, last])
        for day, fields in ((entry.entry_session_date, {"open_price": float(opened)}),
                            (target, {"adjusted_close": float(closed)})):
            rows[symbol, day.isoformat()] = PriceCache(symbol=symbol, date=day.isoformat(),
                price_source=source, adjustment_status=BASIS, **fields)
    return rows, None


def reconcile_sessions(db, *, as_of: date, records: list[dict], approved_digest: str | None = None):
    """Preview every due public pair. Only a separately approved exact preview can append."""
    if db.new or db.dirty or db.deleted:
        raise ValueError("Use a clean transaction")
    if market_close_at(as_of) > datetime.now(timezone.utc):
        raise ValueError("Session not closed")
    prices = _prices(records, as_of)
    entries = {e.snapshot_id: e for e in db.scalars(select(OutcomeEntry).execution_options(populate_existing=True))}
    snapshots = db.execute(select(Snapshot.id, Snapshot.security_id, Snapshot.calculation_type,
        Snapshot.calculated_at, Snapshot.market_date, Snapshot.direction, Snapshot.score,
        Snapshot.active_source_count).where(Snapshot.calculation_type == "live")).all()
    events = _project_directional_outcome_events(snapshots, verified_snapshot_ids=set(entries))
    existing = set(db.execute(select(Observation.entry_id, Observation.horizon_days)).tuples())
    plan, ready, requested = [], [], set()
    for event in sorted(events, key=lambda item: item.snapshot.id):
        entry = entries.get(event.snapshot.id)
        if not entry:
            continue
        for days in OUTCOME_HORIZONS:
            target = _session(entry.entry_session_date + timedelta(days=days))
            if target > as_of or (entry.id, days) in existing:
                continue
            reason = _anchor_issue(entry)
            if reason is None:
                for symbol in (entry.ticker_at_time, "SPY"):
                    requested.update(((symbol, entry.entry_session_date.isoformat(), "open"),
                                      (symbol, target.isoformat(), "close")))
                rows, reason = _verified_rows(entry, target, prices)
                if not reason:
                    ready.append((entry, days, target, rows))
            plan.append(dict(entry=entry.id, snapshot=entry.snapshot_id, symbol=entry.ticker_at_time,
                security=entry.security_id, entry_key=entry.entry_key, horizon=days, target=target.isoformat(),
                session=entry.entry_session_date.isoformat(), opened=entry.entry_price,
                spy_opened=entry.benchmark_entry_price, status=reason or "ready"))
    digest = _digest(dict(as_of=as_of.isoformat(), records=records, plan=plan))
    result = dict(digest=digest, due=len(plan), eligible=len(ready), inserted=0,
                  counts=dict(Counter(p["status"] for p in plan)), plan=plan, requested=sorted(requested))
    if approved_digest is None:
        return result
    if approved_digest != digest:
        raise ValueError("Preview or evidence changed")
    with db.begin_nested():
        for entry, days, target, rows in ready:
            # Force an INSERT for the reviewed pair. A concurrent writer must
            # cause a uniqueness failure and roll back the entire supplement.
            observations = materialize_outcome_horizons(db, entry, as_of=target, price_rows_by_key=rows,
                                                       existing_observations=[])
            added = next((o for o in observations if o.horizon_days == days), None)
            if len(observations) != 1 or not added or added.security_price_source != rows[entry.ticker_at_time, target.isoformat()].price_source:
                raise ValueError("Observation conflict")
            result["inserted"] += 1
    return result
