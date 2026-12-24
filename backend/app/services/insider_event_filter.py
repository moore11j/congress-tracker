"""Index-assisted matching for historical insider event payloads."""

from sqlalchemy import and_, case, or_

from app.models import Event


def reporting_cik_prefilter(normalized_cik: str):
    payload = Event.payload_json
    stripped = normalized_cik.lstrip("0")
    variants = (normalized_cik, stripped) if stripped and stripped != normalized_cik else (normalized_cik,)
    matches = or_(*(
        payload.contains(f'"{key}"{separator}"{value}"')
        for value in variants
        for key in ("reporting_cik", "reportingCik", "reportingCIK", "rptOwnerCik")
        for separator in (":", ": ")
    ))
    if len(stripped) < 6 or not stripped.isascii() or not stripped.isdigit():
        return matches

    # Padded and unpadded values both end in the same digits and closing quote.
    # Give the trigram index one selective probe. CASE keeps PostgreSQL from
    # planning a second bitmap search for each key/spacing variant. Recheck
    # every candidate in SQL before ORDER BY/LIMIT, including legacy aliases.
    return and_(
        payload.contains(stripped + '"'),
        case((payload.is_not(None), matches)),
    )
