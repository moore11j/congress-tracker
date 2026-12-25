"""Disconnected research only. No database credentials, provider or network access.

Run with an archived confirmation-research root, a dated 13F adapter and output dir.
Decision dates come from pre-existing weekly panels. Recompute outcomes from
same-basis daily bars. Do not use the panel's forward labels for selection.
"""
import argparse
import bisect
from collections import Counter, defaultdict
from datetime import date, timedelta
import hashlib
import json
import math
from pathlib import Path
from statistics import mean, median

FMP = "fmp:historical-price-eod/full+corporate_actions"
COST = .20  # percentage points for a round trip, an assumption
FEATURES = ("momentum", "volume", "profitability", "insider", "cluster", "congress", "institutions", "convergence")


def disclosures(insiders, trades, types):
    out = defaultdict(list)
    prior = {}
    for r in sorted(insiders, key=lambda r: r["filing_date"]):
        if (r["transaction_type_normalized"] != "open_market_purchase" or not r["actor"]
                or r.get("ten_b5_1_flag") is not False or not r.get("accession_number")
                or r["direct_or_indirect"] != "D" or not (r["is_director"] or r["is_officer"])
                or "common" not in str(types["insider"].get(r["normalized_hash"])).lower()
                or not r.get("transaction_date") or r["transaction_date"] > r["filing_date"]):
            continue
        key = r["ticker_normalized"], r["actor"]
        d = date.fromisoformat(r["filing_date"])
        if (d - prior.get(key, date.min)).days >= 180:
            out[key[0]].append((d.isoformat(), key[1]))
        prior[key] = d
    congress = defaultdict(list)
    for r in trades:
        if r["type"] != "congress_trade" or r["side"] != "purchase":
            continue
        if types["congress"].get(str(r["id"]), {}).get("asset_class") != "Stock":
            continue
        day = r["dates"].get("filing_date")
        if day and r["dates"].get("trade_date") and r["dates"]["trade_date"] <= day:
            congress[r["ticker"]].append(max(day, r["ts"][:10], r["dates"].get("report_date") or day))
    return out, congress


def performance(prices, ticker, entry, exit_day):
    hist = prices[ticker]
    a, b = hist.get(entry), hist.get(exit_day)
    if not a or not b or min(a[0], b[1]) <= 0 or a[2] != b[2]:
        return None
    # Both adjusted open and adjusted close are taken from a single frozen
    # export for each symbol. Never mix raw close with adjusted open.
    return 100 * (b[1] / a[0] - 1)


def evaluate(records, prices, purchases, congress, filings, horizon):
    days = sorted(prices["SPY"])
    pos = {day: i for i, day in enumerate(days)}
    groups = defaultdict(dict)
    audit = Counter()
    for item in records:
        day, entry, ticker = item["decision_date"], item["entry_date"], item["ticker"]
        if day not in pos or pos[day] < 21 or pos[day] + horizon >= len(days):
            audit["calendar"] += 1
            continue
        j = pos[day]
        if days[j+1] != entry or entry <= day:
            audit["entry"] += 1
            continue
        f = item["features"]
        if not (f["dollar_volume60"] >= 5_000_000 and math.isfinite(f["volatility_20"])):
            audit["liquidity"] += 1
            continue
        if not prices[ticker].get(day) or prices[ticker][day][1] < 5:
            audit["price"] += 1
            continue
        end = days[j+horizon]
        ret = performance(prices, ticker, entry, end)
        spy = performance(prices, "SPY", entry, end)
        if ret is None or spy is None:
            audit["missing_exit_or_open"] += 1
            ret = None
        elif not math.isfinite(ret) or not math.isfinite(spy):
            raise ValueError("invalid return")
        # Unknown time of day means a full one-session lag on disclosures.
        owners = {owner for filed, owner in purchases[ticker] if days[j-10] <= filed < day}
        pol = any(days[j-20] <= filed < day for filed in congress[ticker])
        inst = [value for filed, value in filings.get(ticker, []) if days[j-20] <= filed < day]
        provenance = item["filing_provenance"]
        known = bool(provenance) and all(x.get("filed") and x["filed"] < day for x in provenance)
        roa = item["fundamentals"]["quarterly_roa"] if known else None
        if roa is not None and not math.isfinite(roa):
            roa = None
        assert ticker not in groups[entry]
        groups[entry][ticker] = dict(
            ret=ret, excess=ret-spy if ret is not None else None, end=end, liquid=f["dollar_volume60"],
            vol=f["volatility_20"], mom=f["momentum_20"], volume=f["volume_ratio_5_60"] >= 1.5,
            profitability=roa is not None and roa > 0, has_roa=roa is not None,
            insider=bool(owners), cluster=len(owners) >= 2, congress=pol,
            institutions=sum(inst) > 0, convergence=pol and bool(owners) and sum(inst) > 0,
        )
    results = {}
    for label, start, stop in [("early", "2024-01-01", "2025-07-01"), ("later", "2025-07-01", "2026-10-01")]:
        values = defaultdict(list)
        for entry, rows in sorted(groups.items()):
            if entry < start or next(iter(rows.values()))["end"] >= stop or len(rows) < 20:
                continue
            cutoff = sorted(x["mom"] for x in rows.values())[len(rows)*4//5]
            for v in rows.values():
                v["momentum"] = v["mom"] >= cutoff and v["mom"] > 0
            for key in FEATURES:
                candidates = [(s,v) for s,v in rows.items() if v["momentum"] and v[key]]
                available = {s:v for s,v in rows.items() if not v[key]
                             and (key == "momentum" or v["momentum"])
                             and (key != "profitability" or v["has_roa"])}
                pairs = []
                for symbol, v in sorted(candidates):
                    if not available:
                        break
                    def distance(s):
                        u = available[s]
                        return (abs(math.log(v["liquid"]/u["liquid"])) +
                                3*abs(v["vol"]-u["vol"]) +
                                (0 if key=="momentum" else 5*abs(v["mom"]-u["mom"])), s)
                    ticker_control = min(available, key=distance)
                    control = available.pop(ticker_control)
                    # Missing future prices never change the selection cutoff
                    # or which control is assigned to another candidate.
                    if v["ret"] is None or control["ret"] is None:
                        audit["unresolved_pairs_" + key] += 1
                        continue
                    pairs.append((v["ret"] - control["ret"], v["excess"] - COST, v["ret"] > 0,
                                  symbol, ticker_control, v["end"]))
                if pairs:
                    values[key].append((entry, len(pairs), *(mean(x) for x in list(zip(*pairs))[:3]), pairs))
        results[label] = {}
        for key in FEATURES:
            series = values[key]
            result = dict(dates=len(series), pairs=sum(x[1] for x in series))
            if series:
                nonoverlap = []
                last = ""
                for e, _, gap, _, _, pairs in series:
                    if e > last:
                        nonoverlap.append(gap)
                        last = pairs[0][5]
                issuers = {s for *_, pairs in series for pair in pairs for s in pair[3:5]}
                omitted = []
                for issuer in sorted(issuers):
                    gaps = []
                    for *_, pairs in series:
                        remaining = [pair[0] for pair in pairs if issuer not in pair[3:5]]
                        if remaining:
                            gaps.append(mean(remaining))
                    if gaps:
                        omitted.append(mean(gaps))
                result.update(nonoverlap_dates=len(nonoverlap), nonoverlap_gap=round(mean(nonoverlap),3),
                              leave_one_out_range=[round(min(omitted),3), round(max(omitted),3)] if omitted else None,
                              mean_gap=round(mean(x[2] for x in series), 3),
                              median_gap=round(median(x[2] for x in series), 3),
                              net_vs_spy=round(mean(x[3] for x in series), 3),
                              positive_pct=round(100*mean(x[4] for x in series), 2))
            results[label][key] = result
    return dict(audit=audit, eligible=sum(map(len,groups.values())), dates=len(groups),
                measured=sum(v["ret"] is not None for rows in groups.values() for v in rows.values()),
                first=min(groups), last=max(groups), results=results)


def run(root, institution_path):
    hashes = {}
    def load(path):
        data = path.read_bytes()
        hashes[path.name if path == institution_path else str(path.relative_to(root))] = hashlib.sha256(data).hexdigest()
        return json.loads(data)
    pilot = load(root/"sec-filing-pilot-2026-09-15/prepared.json")["groups"]
    records = pilot["development"] + pilot["validation"] + load(root/"risk-reserved-confirmation-2026-09-15/prepared.json")["rows"]
    prices = defaultdict(dict)
    for rel in ("historical-panel.json", "direct-return-2026-09-15/extension.json",
                "rank-calibration-2026-09-15/validation-prices.json", "risk-reserved-confirmation-2026-09-15/issuer-prices.json"):
        for s, day, raw, adj, opened, volume, source, status, split in load(root/rel)["rows"]:
            if (source != FMP or not opened or not adj or day < "2023-01-01"
                    or date.fromisoformat(day).weekday() >= 5):
                continue
            if status not in ("reconstructed_adjusted", "split_adjusted_price_return"):
                continue
            value = (opened, adj, status)
            if day in prices[s] and prices[s][day] != value:
                raise ValueError(f"Conflicting prices for {s} {day}")
            prices[s][day] = value
    ins, pol = disclosures(load(root/"conviction-input.json")["normalized"],
                           load(root/"disclosure-input.json")["events"], load(root/"conviction-security-types.json"))
    filings = load(institution_path)
    return dict(inputs=hashes, records=len(records), tickers=len(set(r["ticker"] for r in records)),
                cost_pp=COST, by_sessions={h:evaluate(records, prices, ins, pol, filings, h) for h in (20, 60)})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "institution_path", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(run(args.root, args.institution_path), indent=2, allow_nan=False))
