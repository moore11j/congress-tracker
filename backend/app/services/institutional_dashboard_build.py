"""Offline Q3 report builder. Run on an operator host, never in a web request."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import sys

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.models import InstitutionalHolder, InstitutionalPosition as Position
from app.services import institutional_dashboard as report
from app.services import institutional_snapshot as snapshot
from app.services import profile_overviews as overview
from app.utils.institution_names import institution_display_name
from app.services.institutional_snapshot import require


def stage(db, work, cat, active, native):
    work.executescript("""
        pragma cache_size=-32768;
        pragma temp_store=file;
        create table archive(q int, c text, k text, s text, n real, v integer, issuer text);
    """)
    names = {c.zfill(10): institution_display_name(name) for c, name in
             db.execute(select(InstitutionalHolder.cik, InstitutionalHolder.holder_name))}
    managers = {}
    native_ids = {f.id: key for key, f in native.items()}
    for (c, q), f in native.items():
        managers[c, q] = (names.get(c) or c, str(f.filing_date), False)
    docs = {f.doc: f for f in active if -5 <= (f.year - 2026) * 4 + f.quarter <= 3}
    for f in docs.values():
        key = (f.cik.zfill(10), (f.year - 2026) * 4 + f.quarter)
        require(key not in managers, "Duplicate manager quarter")
        managers[key] = (cat.names[f.doc], f.day, True)
    counts = Counter()

    def source():
        stmt = select(Position.filing_id, Position.cik, (Position.report_year - 2026) * 4 + Position.report_quarter, Position.cusip,
                      Position.normalized_symbol, Position.shares, Position.value_usd,
                      Position.put_call, Position.issuer_name).where(
            Position.report_year.between(2024, 2026),
            (Position.report_year * 4 + Position.report_quarter).between(8099, 8107))
        for fid, cik, q, *values in db.execute(stmt.execution_options(yield_per=4000)):
            if fid in native_ids:
                require(native_ids[fid] == (cik.zfill(10), q), "Native filing mismatch")
                yield q, cik.zfill(10), *values
        expanded = getattr(cat, "expanded_docs", frozenset())
        for layer, allowed in ((None, docs.keys() - cat.added - expanded),
                               (cat, cat.added), (getattr(cat, "expansion", None), expanded)):
            ids = docs.keys() & allowed
            if not ids:
                continue
            connection = snapshot.extra.connect(layer, snapshot.file_id) if layer is not None else cat.connect()
            table = "positions" if layer is not None else "institutional_positions"
            # Keep unmapped share legs visible to the stability check. A null ticker
            # blocks an apparent disposal when the other quarter has a ticker.
            quantity = ("case when reason in ('ticker_conflict','missing_current_class','no_ticker',"
                        "'unconfirmed_link','zero_line') then raw_qty else shares end"
                        if layer is not None and layer is getattr(cat, 'expansion', None) else "shares")
            with connection as src:
                for fid, cik, q, *values in src.execute(
                    "select filing_id,cik,(report_year-2026)*4+report_quarter,cusip,normalized_symbol," + quantity + ",value_usd,"
                    "put_call,issuer_name from " + table + " where report_year*4+report_quarter between 8099 and 8107"
                ):
                    if fid in ids:
                        require((cik, q) == (docs[fid].cik, (docs[fid].year-2026)*4+docs[fid].quarter), "Snapshot mismatch")
                        counts[fid] += 1
                        yield q, cik.zfill(10), *values

    from app.services.institutional_fixed import symbol_for

    def normalized():
        for q, c, k, s, n, v, option, issuer in source():
            require(v is not None and math.isfinite(v) and v >= 0, "Invalid position value")
            if q in (2, 3) and s:
                s = symbol_for((k or "").strip().upper(), s, "2026-06-30" if q == 2 else "2026-09-30")
            equity = not (option or "").strip() and n is not None and n > 0 and math.isfinite(n)
            yield (q, c, (k or "").strip().upper() or None,
                   ((s or "").strip().upper() or None) if equity else None,
                   n if equity else None, round(v * 100), issuer)

    work.executemany("insert into archive values(?,?,?,?,?,?,?)", normalized())
    require(all(counts[i] == f.count for i, f in docs.items()), "Incomplete snapshot lines")
    work.execute("create index quarters on archive(q,c)")
    select_pair(work, 3)
    return managers


def select_pair(work, end):
    # Local quarter numbers are relative to 2025 Q4. Reuse the same stable
    # security matching rules on every pair, including the first baseline.
    for name in ("delta", "stable", "pairs", "positions"):
        work.execute("drop table if exists " + name)
    work.execute("""create table positions as select q-?+3 q,c,k,s,n,v,issuer
                    from archive where q between ? and ?""", (end, end-1, end))


def extend_history(work, payload, db=None, *, reconciled=False):
    totals = defaultdict(dict)
    for q, c, n, cents in work.execute("select q,c,count(*),sum(v) from archive group by q,c"):
        totals[q][c] = (n, cents)
    common = set.intersection(*(set(totals[q]) for q in range(-4, 4)))
    require(common, "No continuous eight-quarter cohort")
    latest = payload["institutional_activity_over_time"][-1]
    series = []
    for q in range(-4, 4):
        year, quarter = divmod(q - 1, 4)
        reporters = totals[q]
        matched = reporters.keys() & totals[q - 1].keys()
        require(matched, "Missing adjacent quarter")
        if q == 3:
            row = dict(latest)
        else:
            select_pair(work, q)
            inc, dec, positive, negative, net, mapped, rows = compare(work, exclude_price_hold=q == 2 and reconciled)
            require(mapped and rows, "No comparable securities")
            row = dict(period=f"Q{quarter+1} {2026+year}",
                       portfolio_value=sum(v for n, v in reporters.values()) / 100,
                       tracked_institutions=len(reporters),
                       total_positions=sum(n for n, v in reporters.values()),
                       position_increase_count=inc, position_decrease_count=dec,
                       position_increase_value=positive, position_decrease_value=negative,
                       net_value_change=net, mapped_comparison_institutions=mapped)
        row["comparison_managers"] = len(matched)
        row["matched_portfolio_value"] = sum(reporters[c][1] for c in common) / 100
        series.append(row)
    if db is not None:
        # Use current sector labels only when the symbol has one historical
        # identifier. Preserve unmapped dollars as unclassified exposure.
        history = work.execute("""
            select q,s,sum(v)/100. from archive
            where q between -4 and 1 and s is not null and s in (
                select s from archive where s is not null group by s
                having count(distinct k)=1 and count(k)=count(*)
            ) group by q,s
        """).fetchall()
        sectors = overview._sectors(db, [s for _, s, _ in history])
        buckets = defaultdict(lambda: defaultdict(float))
        for q, symbol, value in history:
            sector = overview._normalize_sector_label(sectors.get(symbol))
            if sector:
                buckets[series[q + 4]["period"]][sector] += value
        for row in series[:-2]:
            values = buckets[row["period"]]
            values["Unclassified"] += max(0, row["portfolio_value"] - sum(values.values()))
        payload["sector_exposure"] = overview._allocation_payload(buckets) + payload["sector_exposure"]
    payload["continuous_managers"] = len(common)
    payload["institutional_activity_over_time"] = series


def comparison_ready(current, previous):
    floor = overview.INSTITUTIONAL_PERIOD_MIN_INSTITUTIONS
    ratio = overview.INSTITUTIONAL_PERIOD_MIN_COVERAGE_RATIO
    return min(len(current), len(previous)) >= floor and (
        len(current & previous) >= ratio * max(len(current), len(previous)))


def compare(work, *, exclude_price_hold=False):
    # A missing quarter is never a liquidation. Collapse split rows first. A
    # ticker change or reuse, or an unmapped leg, must not create a false trade.
    work.executescript("""
        create table pairs as select c from positions group by c having min(q)=2 and max(q)=3;
        create unique index matched on pairs(c);
        create table stable as
            select k,min(s) s from positions where n is not null and k is not null
            group by k having min(s)=max(s) and count(s)=count(*);
        create unique index stable_key on stable(k);
        delete from stable where s in (
            select s from positions where s is not null group by s
            having count(distinct k)>1 or count(k)<>count(*)
        );
        create table delta as
            select p.c,t.s,
              sum(case when q=2 then n else 0 end) prior_n,
              sum(case when q=3 then n else 0 end) current_n,
              sum(case when q=2 then v else 0 end) prior_v,
              sum(case when q=3 then v else 0 end) current_v
            from positions p join pairs using(c) join stable t on t.k=p.k and p.s=t.s
            where n is not null group by p.c,t.s;
    """)
    if exclude_price_hold:
        # A Q2 price hold cannot appear as a Q1 disposal.
        work.execute("delete from delta where c='0001094584'")
    return delta_metrics(work)


def delta_metrics(work):
    return work.execute("""
        select sum(current_n>prior_n),sum(current_n<prior_n),
               sum(max(current_v-prior_v,0))/100.,sum(min(current_v-prior_v,0))/100.,
               sum(current_v-prior_v)/100.,count(distinct c),count(*)
        from delta
    """).fetchone()


def calculate(db, work, managers, *, reconciled=False):
    totals = {2: {}, 3: {}}
    for q, c, count, cents in work.execute("select q,c,count(*),sum(v) from positions group by q,c"):
        totals[q][c] = (count, cents / 100)
    prior, current = set(totals[2]), set(totals[3])
    require(comparison_ready(current, prior), "Insufficient comparable holdings")
    matched = len(current & prior)
    inc, dec, positive, negative, net, mapped, rows = delta_metrics(work) if reconciled else compare(work)
    require(rows and mapped >= matched * overview.INSTITUTIONAL_PERIOD_MIN_COVERAGE_RATIO,
            "Insufficient matched security coverage")
    amounts = {q: round(sum(v for _, v in by_cik.values()), 2) for q, by_cik in totals.items()}
    require(min(amounts.values()) > 0, "Missing period value")
    common = current & prior
    matched_amounts = {q: round(math.fsum(totals[q][c][1] for c in common), 2) for q in (2, 3)}
    activity = []
    for q in (2, 3):
        activity.append(dict(period=f"Q{q} 2026", portfolio_value=amounts[q],
                             matched_portfolio_value=matched_amounts[q], tracked_institutions=len(totals[q]),
                             total_positions=sum(n for n, _ in totals[q].values()),
                             position_increase_count=inc if q == 3 else None,
                             position_decrease_count=dec if q == 3 else None,
                             position_increase_value=positive if q == 3 else None,
                             position_decrease_value=negative if q == 3 else None,
                             net_value_change=net if q == 3 else None))
    exposure = defaultdict(lambda: defaultdict(float))
    securities = list(work.execute("""
        select q,s,sum(v)/100.,count(distinct c),min(issuer) from positions
        where s is not null group by q,s order by q,s
    """))
    sectors = overview._sectors(db, [r[1] for r in securities])
    for q, s, value, _, _ in securities:
        label = overview._normalize_sector_label(sectors.get(s))
        if label:
            exposure[f"Q{q} 2026"][label] += value
    coverage = [round(100 * sum(exposure[f"Q{q} 2026"].values()) / amounts[q], 1) for q in (2, 3)]
    for q in (2, 3):
        bucket = exposure[f"Q{q} 2026"]
        bucket["Unclassified"] += max(0, amounts[q] - sum(bucket.values()))
    popular = sorted((r for r in securities if r[0] == 3), key=lambda r: (-r[3], -r[2], r[1]))[:8]
    widely = [dict(symbol=s, company=name or s, value=v, holders=h, href=f"/ticker/{s}")
              for _, s, v, h, name in popular]
    top = sorted(current, key=lambda c: (-totals[3][c][1], c))[:15]
    recent = sorted(current, key=lambda c: (managers[c, 3][1], c), reverse=True)[:8]
    leaders = {}
    ids = sorted(set(top + recent))
    for c, s, value, company in work.execute("""
        select c,s,sum(v)/100.,min(issuer) from positions where q=3 and s is not null and c in
        (""" + ",".join("?" for _ in ids) + ") group by c,s order by c,3 desc,s", ids):
        leaders.setdefault(c, dict(symbol=s, value=value, company=company))
    ranked, filings = [], []
    for c in top:
        n, value = totals[3][c]
        prev = totals[2].get(c, (0, None))[1]
        ranked.append(dict(cik=c, name=managers[c, 3][0], portfolio_value=value, previous_value=prev,
                           qoq_change=overview._change_pct(value, prev), positions=n,
                           largest_holding=leaders.get(c), href=f"/institution/{c}"))
    for c in recent:
        name, day, _ = managers[c, 3]
        filings.append(dict(name=name, cik=c, filing_date=day, href=f"/institution/{c}",
                            action="Reported holding", **leaders.get(c, {"symbol": None, "value": None})))

    def panel(condition, kind, order, limit):
        results = work.execute(f"""
            select s,s,null,sum(current_v)/100.,sum(prior_v)/100.,
                   sum(current_v-prior_v)/100.,count(*),?
            from delta where {condition} group by s having sum(current_v-prior_v)<>0
            order by 6 {order},s limit ?
        """, (kind, limit)).fetchall()
        return overview._format_position_changes(db, results)

    pct = round(100 * matched / len(prior), 1)
    return dict(
        status="ok", report_year=2026, report_quarter=3, previous_report_year=2026, previous_report_quarter=2,
        latest_available_report_year=2026, latest_available_report_quarter=3, latest_available_is_comparable=True,
        latest_available_institution_count=len(current), latest_available_reference_institution_count=len(prior),
        latest_available_coverage_pct=pct, matched_institutions=matched, matched_coverage_pct=pct,
        mapped_comparison_institutions=mapped, comparison_positions=rows,
        previous_value_coverage_pct=round(100 * matched_amounts[2] / amounts[2], 1),
        snapshot_institutions=sum(managers[c, 3][2] for c in current),
        sector_mapping_coverage_pct=coverage[1], previous_sector_mapping_coverage_pct=coverage[0],
        sector_mapping_is_comparable=min(coverage) >= 60 and min(coverage) >= .8 * max(coverage),
        summary=[overview._metric("Tracked Institutions", len(current), len(prior)),
                 overview._metric("Total Portfolio Value", amounts[3], None, "currency"),
                 overview._metric("Total Position Increases", inc),
                 overview._metric("Total Position Decreases", dec),
                 overview._metric("Net Reported Value Change", net, None, "currency")],
        top_institutions=ranked, most_widely_held=widely, recent_filings=filings,
        sector_exposure=overview._allocation_payload(exposure), institutional_activity_over_time=activity,
        position_changes=panel("current_n>prior_n and current_v>prior_v", "increase", "desc", 10),
        largest_new_positions=panel("prior_n=0", "new", "desc", 8),
        largest_exits=panel("current_n=0", "exit", "asc", 8),
    )


def prior_report(db, cat, state):
    # This holdings extension has no authority to change scoring or SEC totals.
    root = Path(os.getenv("WALNUT_13F_DASHBOARD_DIR", "/opt/walnut/dashboard"))
    path = root / (report.PRE_EXPANSION + ".json")
    require(not path.is_symlink() and path.stat().st_size <= 8_000_000, "Prior report path")
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == report.PRE_EXPANSION, "Prior report digest")
    prior = report._load_pinned(raw)
    require(prior and prior["positions_version"] == state["institutional_positions"]
            and prior["inventory"] == report.inventory(db, cat, before_expansion=True)[0],
            "Prior holdings changed")
    payload = prior["payload"]
    require((payload["report_year"], payload["report_quarter"]) == (2026, 3)
            and len(payload["sec_full_filings"]["quarters"]) == 8 and prior["factor"],
            "Missing prior series or factor")
    return prior


def check_scope(cat, active):
    expansion = getattr(cat, "expanded_docs", frozenset())
    require(len(expansion) in (0, 1670) and expansion <= cat.docs.keys()
            and len(active) == len(cat.docs) == 10436 + len(expansion)
            and {f.doc for f in active} == cat.docs.keys(), "Unexpected publication set")
    return bool(expansion)


def _project_pending(db, cat, active):
    from app.services.institutional_snapshot_publication import _destination

    pending = cat.expanded_docs
    require(len(pending) == 1670 and len(active) == 10436
            and {f.doc for f in active} == cat.docs.keys() - pending, "Unexpected preflight inventory")
    require(not db.scalar(text("select exists(select from direct_feed_publications "
                               "where document_id=any(:ids))"), {"ids": sorted(pending)}),
            "Existing publication claim")
    proposed = [cat.docs[i] for i in sorted(pending)]
    _destination(db, proposed)
    return [*active, *proposed]


def build(db, cat, *, preview=False):
    state = report.counters(db)
    signature, active, native = report.inventory(db, cat)
    require(not db.scalar(text("select exists(select 1 from institutional_filings "
                               "where (report_year, report_quarter) > (2026,3))")),
            "More recent quarter available, requalify dashboard")
    if preview:
        active = _project_pending(db, cat, active)
    prior = prior_report(db, cat, state) if check_scope(cat, active) else None
    with closing(sqlite3.connect("")) as work:
        managers = stage(db, work, cat, active, native)
        if prior:
            from app.services.institutional_report_reconciliation import reconcile
            reconcile(work, managers, cat.file.parent)
        payload = calculate(db, work, managers, reconciled=bool(prior))
        if prior:
            factor = prior["factor"]
            payload["sec_full_filings"] = prior["payload"]["sec_full_filings"]
        else:
            from app.services.institutional_factor import compile_factor
            factor = compile_factor(work, managers)
        extend_history(work, payload, db, reconciled=bool(prior))
    require(cat.intact(), "Snapshot changed")
    if prior:
        from app.services.institutional_fixed import qualify_expansion
        checks = qualify_expansion(payload)
    if preview:
        require(prior is not None, "No prior report")
        # Never return a serveable document with the pre-publication inventory.
        return dict(inventory=signature, positions_version=state["institutional_positions"],
                    checks=checks, summary=payload["summary"], matched=payload["matched_institutions"],
                    compared=payload["mapped_comparison_institutions"])
    payload["holdings_as_of"] = datetime.now(timezone.utc).isoformat()
    return dict(schema=report.VERSION, inventory=signature, factor=factor,
                positions_version=state["institutional_positions"], payload=payload)


def _checked_build(engine, cat, *, preview):
    with Session(engine) as db:
        db.execute(text("set transaction isolation level repeatable read read only"))
        db.execute(text("set local lock_timeout='1s'"))
        db.execute(text("set local statement_timeout='60s'"))
        result = build(db, cat, preview=preview)
    with Session(engine) as db:
        db.execute(text("set transaction read only"))
        require(report.counters(db)["institutional_positions"] == result["positions_version"]
                and report.inventory(db, cat)[0] == result["inventory"], "Concurrent publication")
    return result


def preview_expansion(engine, cat):
    """Read-only summary before the first receipt. Does not issue a publication permit."""
    return _checked_build(engine, cat, preview=True)


def export(engine, cat, destination):
    result = _checked_build(engine, cat, preview=False)
    raw = json.dumps(result, sort_keys=True, allow_nan=False).encode()
    pin = hashlib.sha256(raw).hexdigest()
    with (destination / (pin + ".json")).open("xb") as out:
        out.write(raw)
    return pin


if __name__ == "__main__":
    from sqlalchemy import create_engine
    engine = create_engine(os.environ["WALNUT_13F_REPORT_READONLY_DSN"], pool_size=1, max_overflow=0)
    catalog = snapshot.load(str(Path(sys.argv[1]).resolve()))
    if sys.argv[2] == "--preview-expansion":
        print(json.dumps(preview_expansion(engine, catalog), allow_nan=False))
    else:
        print(export(engine, catalog, Path(sys.argv[2])))
