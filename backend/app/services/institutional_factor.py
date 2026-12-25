"""Private, receipt-bound 13F input. Never redate a filing to the report build."""
from collections import defaultdict
from datetime import date, datetime, timezone

from app.services.institutional_activity import (
    calculate_materiality_score, is_material_change, is_passive_like_holder, _direction_from_scores,
    institutional_confirmation_contribution,
)


def compile_factor(work, managers, *, today=None):
    today = today or datetime.now(timezone.utc).date()
    days = {c: date.fromisoformat(day) for (c, q), (_, day, _) in managers.items() if q == 3}
    passive = {c for (c, q), (name, _, _) in managers.items() if q == 3 and is_passive_like_holder(name)}
    rows = {}
    # A manager must be in both periods and the security mapping must be
    # one-to-one. Retain dated material changes separately from ownership.
    for c, symbol, before, after, old, new in work.execute(
        "select c,s,prior_n,current_n,prior_v,current_v from delta order by s,c"
    ):
        day = days[c]
        if day > today:
            raise ValueError("Future filing")
        row = rows.setdefault(symbol, [0, 0, "", defaultdict(lambda: [0, 0, 0, 0, 0, 0])])
        row[0] += int(after > 0)
        row[1] += new
        row[2] = max(row[2], day.isoformat())
        if before == after or (today - day).days >= 30:
            continue
        kind = ("new_position" if not before else "exit" if not after else
                "increase" if after > before else "decrease")
        change = dict(
            change_type=kind, prev_value_usd=old/100, curr_value_usd=new/100,
            value_delta_usd=(new-old)/100, value_delta_pct=100*(new-old)/old if old else None,
        )
        if not is_material_change(**change):
            continue
        score = calculate_materiality_score(**change, ownership_pct_delta=None)
        if c in passive:
            score *= .45 if score < 90 else .75
        if score < 50:
            continue
        bucket = row[3][day.isoformat()]
        bucket[int(after < before)] += round(score, 2)
        bucket[2] += 1
        bucket[3] += int(not before)
        bucket[4] += new - old
        bucket[5] = max(bucket[5], round(score, 2))
    return rows


def summary(row, *, today, lookback_days):
    holders, cents, latest, buckets = row
    active = [(day, values) for day, values in buckets.items()
              if 0 <= (today - date.fromisoformat(day)).days < min(30, lookback_days)]
    up, down, count, new, net = (sum(v[i] for _, v in active) for i in range(5))
    direction = _direction_from_scores(up, down)
    materiality = max((v[5] for _, v in active), default=0)
    contribution = sum(institutional_confirmation_contribution(
        filing_date=date.fromisoformat(day), materiality_score=v[5],
        direction=_direction_from_scores(v[0], v[1]), now=today,
    ) for day, v in active)
    return dict(status="ok", available=True, active=bool(active), direction=direction,
                latest_report_quarter=3, latest_report_year=2026,
                latest_filing_date=max((d for d, _ in active), default=latest),
                total_holders=holders, matched_value_usd=cents/100, institution_count=count,
                net_activity=net/100, new_positions=new, materiality_score=materiality,
                confirmation_contribution=round(max(-15, min(15, contribution)), 2)
                if direction in ("bullish", "bearish") else 0,
                institutional_net_reported_30d={"new_positions_30d": new},
                source_version="matched-13f-v1",
                user_copy_note="Matched reporting managers only. Values include price changes. "
                               "Only recent material share changes contribute.")


def lookup(db, symbols, lookback_days):
    from app.services.institutional_dashboard import verified_report
    report = verified_report(db)
    if not report or not report.get("factor"):
        return None
    now = datetime.now(timezone.utc)
    if datetime.fromisoformat(report["payload"]["holdings_as_of"]) > now:
        return None
    rows = report["factor"]
    return {s: summary(rows[s], today=now.date(), lookback_days=lookback_days)
            for s in symbols if s in rows}
