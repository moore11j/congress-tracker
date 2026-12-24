"""Check parity against the legacy SQL predicate, including matches before LIMIT."""

from itertools import product

import pytest
from sqlalchemy import create_engine, or_, select, text
from sqlalchemy.dialects import postgresql

from app.models import Event
from app.services.insider_event_filter import reporting_cik_prefilter


@pytest.mark.parametrize("cik", ["0001310495", "0123456789", "0000000012", "0000000000", "1234567890"])
def test_legacy_owner_filter_parity(cik):
    short = cik.lstrip("0")
    values = {cik, short} - {""}
    patterns = [
        f'"{key}"{space}"{value}"'
        for key, space, value in product(
            ("reporting_cik", "reportingCik", "reportingCIK", "rptOwnerCik"), (":", ": "), values
        )
    ]
    payloads = ["{" + p + "}" for p in patterns] + [
        None, "malformed", f'"reporting_cik":"9{short}"', f'"issuer":"{short}"',
        f'"reporting_cik":  "{short}"', f'"reporting_cik":"{short}0"',
        f'"reporting-cik":"{cik}"', f'"reporting_cik":{short}', patterns[0] + patterns[-1],
    ]
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE events(id INTEGER PRIMARY KEY, payload_json TEXT)")
        conn.execute(text("INSERT INTO events(payload_json) VALUES (:p)"), [{"p": p} for p in payloads])
        old = or_(*(Event.payload_json.contains(p) for p in patterns))
        new = reporting_cik_prefilter(cik)
        rows = conn.execute(select(old, new)).all()
        assert len(rows) == len(payloads) and all(a == b for a, b in rows)
        query = select(Event.id).order_by(Event.id.desc()).limit(3)
        assert conn.execute(query.where(old)).all() == conn.execute(query.where(new)).all()


def test_index_probe_and_residual_conditions():
    result = reporting_cik_prefilter("0001310495").compile(dialect=postgresql.dialect())
    probe, residual = str(result).split("CASE WHEN")
    assert probe.count(" LIKE ") == 1 and residual.count(" LIKE ") == 16
    assert '1310495"' in result.params.values()
