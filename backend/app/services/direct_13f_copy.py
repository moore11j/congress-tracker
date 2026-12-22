"""PostgreSQL COPY for new, reconciled positions in the caller's transaction."""
import json

COLUMNS = (
    "filing_id", "cik", "report_year", "report_quarter", "filing_date",
    "symbol", "normalized_symbol", "cusip", "issuer_name", "shares", "value_usd",
    "put_call", "investment_discretion", "voting_authority", "portfolio_weight", "ownership_pct",
)
COPY_SQL = "COPY institutional_positions (" + ",".join(COLUMNS) + ") FROM STDIN"
CHUNK = 500


def copy_positions(db, filing, payloads, check):
    # A raw driver COPY bypasses before_cursor_execute. Always check both sides
    # of each bounded write and leave commit/rollback to the publication owner.
    check("copy_start")
    db.flush()
    conn = db.connection().connection.driver_connection
    if conn.autocommit or not db.in_nested_transaction():
        raise ValueError("COPY requires the publication savepoint")
    prefix = (filing.id, filing.cik, filing.report_year, filing.report_quarter, filing.filing_date)
    with conn.cursor() as cursor:
        for start in range(0, len(payloads), CHUNK):
            rows = payloads[start:start + CHUNK]
            check("before_copy")
            with cursor.copy(COPY_SQL) as stream:
                for p in rows:
                    voting = p.voting_authority
                    if isinstance(voting, dict):
                        voting = json.dumps(voting, sort_keys=True, default=str)
                    stream.write_row(prefix + (
                        p.symbol or None, p.normalized_symbol or None, p.cusip, p.issuer_name,
                        p.shares, p.value_usd, p.put_call, p.investment_discretion, voting,
                        p.portfolio_weight, p.ownership_pct,
                    ))
            check("after_copy")
            if cursor.rowcount != len(rows):
                raise ValueError("Incomplete position COPY")
