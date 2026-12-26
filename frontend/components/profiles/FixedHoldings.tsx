import { HoldingsTrend } from "./HoldingsTrend";
import Link from "next/link";
import type { FixedHistory, FixedPosition, FixedQuarter, InstitutionsOverviewResponse } from "@/lib/api";

const number = (n: number) => n.toLocaleString("en-US");
const exact = (n: number) => n.toLocaleString("en-US", {style: "currency", currency: "USD"});
const compact = new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", notation: "compact", maximumFractionDigits: 2, signDisplay: "exceptZero",
});
const usd = (n: number) => compact.format(n);
const level = (n: number) => usd(n).replace(/^\+/, "");
const box = "min-w-0 rounded-xl border border-slate-700/80 bg-slate-950/70 p-4";
const heading = "text-xs font-semibold uppercase tracking-widest text-slate-200";
const body = "mt-2 text-xs leading-5 text-slate-400";
const table = "mt-3 w-full whitespace-nowrap text-right text-xs tabular-nums text-slate-200";
const positive = (v: number) => Number.isSafeInteger(v) && v > 0;
const count = (v: number) => v === 0 || positive(v);

export function fixedHistory(data: InstitutionsOverviewResponse): FixedHistory | null {
  const h = data.fixed_history;
  const sec = data.sec_full_filings;
  if (!h || !sec || data.locked || h.version !== "sec-fixed-shares-v2" || h.asOf !== sec.as_of ||
      h.asOf !== "2026-11-30" || !positive(h.managers) || !/^[a-f0-9]{64}$/.test(h.membership) ||
      h.baseline?.period !== "Q3 2024" || !positive(h.baseline.value) || !positive(h.baseline.positions) ||
      !Array.isArray(h.quarters) || h.quarters.length !== 8) return null;
  for (const [i, q] of h.quarters.entries()) {
    const before = i ? h.quarters[i-1] : h.baseline;
    if (!q || q.period !== sec.quarters[i]?.period || q.managers !== h.managers || q.membership !== h.membership ||
        ![q.value,q.positions,q.up,q.down,q.flat,q.held,q.entered,q.exited].every(count) || !q.value ||
        ![q.change,q.quantity,q.price,q.unattributed].every(Number.isSafeInteger) ||
        q.value - before.value !== q.change || !Number.isSafeInteger(q.boundary ?? 0) ||
        (i !== 6 && q.boundary != null) ||
        q.quantity + q.price + q.unattributed + (q.boundary ?? 0) !== q.change * 100 ||
        q.positions !== before.positions + q.entered - q.exited ||
        q.up + q.down + q.flat + q.held !== q.positions + q.exited ||
        !q.sectors || !Object.values(q.sectors).every(count) ||
        Object.values(q.sectors).reduce((a,b) => a+b,0) !== q.value) return null;
  }
  const review=h.q2_review, q2=h.quarters[6], t=review?.totals, base=review?.original;
  if (!review || !base || !t || !review.groups || !Object.values(t).every(Number.isSafeInteger) ||
      base.period !== q2.period || base.membership !== h.membership || base.change !== q2.change ||
      t.old !== 263193982901800 || t.old !== base.unattributed || t.old_count !== base.held ||
      t.remaining !== q2.unattributed || t.boundary !== q2.boundary ||
      t.old + t.legacy !== t.quantity + t.price + t.remaining + t.boundary ||
      q2.quantity !== base.quantity + t.quantity - t.original_quantity ||
      q2.price !== base.price + t.price - t.original_price ||
      !Object.values(review.groups).every(g => g && positive(g.count) && Number.isSafeInteger(g.net)) ||
      Object.values(review.groups).reduce((a,g) => a + g.net,0) !== t.old + t.legacy ||
      Object.values(review.groups).reduce((a,g) => a + g.count,0) !== t.old_count + t.legacy_count ||
      !review.groups["SpaceX IPO"] || !review.groups.unit_break || !review.groups.sparse || !review.groups.valuation ||
      review.groups.unit_break.net + review.groups.sparse.net + review.groups.valuation.net !== t.remaining) return null;
  for (const rows of [h.increases,h.decreases,h.widely]) {
    if (!Array.isArray(rows) || rows.length !== 10 || new Set(rows.map(r => r?.cusip)).size !== rows.length ||
        !rows.every(r => r && typeof r.issuer === "string" && /^[0-9A-Z]{9}$/.test(r.cusip) &&
          (!r.symbol || /^[A-Z][A-Z0-9.-]{0,10}$/.test(r.symbol)) && r.symbol !== "SPLG" && r.symbol !== "EQR" &&
          [r.holders,r.value,r.previous,r.held].every(count) && r.holders <= h.managers &&
          [r.shares,r.price,r.quantity,r.unattributed].every(Number.isSafeInteger) &&
          r.quantity + r.price + r.unattributed === 100 * (r.value - r.previous))) return null;
  }
  if (h.quarters.some(q => Object.keys(q.sectors).sort().join("|") !== Object.keys(h.quarters[7].sectors).sort().join("|"))) return null;
  if (h.increases.some(r => r.shares <= 0 || r.quantity <= 0) ||
      h.decreases.some(r => r.shares >= 0 || r.quantity >= 0)) return null;
  return h;
}

const metrics = [
  ["value", "Share position value", "blue"],
  ["up", "Positions with more shares", "mint"],
  ["down", "Positions with fewer shares", "rose"],
  ["quantity", "Share quantity effect", "mint"],
  ["price", "Price effect", "blue"],
] as const;
const changes = [
  ["change", "Reported value change", "mint"],
  ["unattributed", "Unresolved change", "amber"],
] as const;

function Trend({ rows, metric }: {
  rows: FixedQuarter[];
  metric: typeof metrics[number] | typeof changes[number];
}) {
  const [key, label, tone] = metric;
  const counts = key === "up" || key === "down";
  const scale = counts || key === "value" || key === "change" ? 1 : 100;
  const points = rows.map(row => ({ label: row.period, value: row[key] / scale }));
  const current = points[7].value;
  const previous = points[6].value;
  const compare = (counts || key === "value") && previous > 0;
  const percent = compare ? ((current - previous) / previous).toLocaleString("en-US", {
    style: "percent", signDisplay: "exceptZero", maximumFractionDigits: 2,
  }) : null;
  return <article className="flex min-w-0 flex-col rounded-lg border border-slate-700/70 bg-slate-950/65 p-4" data-trend={key}>
    <h3 className="text-[10px] font-medium uppercase tracking-[.14em] text-slate-400">{label}</h3>
    <p className="mt-3 text-2xl font-semibold tabular-nums text-white" title={counts ? number(current) : exact(current)}>
      {counts ? number(current) : key === "value" ? level(current) : usd(current)}</p>
    <p className={"mb-3 mt-2 text-xs tabular-nums " + (counts || !compare || current === previous ? "text-slate-400" :
      current > previous ? "text-emerald-300" : "text-rose-300")}>
      {percent != null ? percent + " vs " + rows[6].period : rows[6].period + " → " + rows[7].period}
    </p>
    <div className="mt-auto"><HoldingsTrend label={label} points={points} tone={tone} count={counts} /></div>
  </article>;
}

export function FixedMetrics({ history }: { history: FixedHistory }) {
  return <section aria-label="Recurring manager trends" className="space-y-3">
    <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 pt-1">
      <h2 className="text-sm font-semibold text-white">Share positions · same {number(history.managers)} managers</h2>
      <p className="text-xs text-slate-400">Non-option shares, including funds. Changes compare consecutive quarters.</p>
    </div>
    <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-5">
      {metrics.map(metric => <Trend key={metric[0]} rows={history.quarters} metric={metric} />)}
    </div>
  </section>;
}

function Ranking({title,rows,wide=false}: {title:string;rows:FixedPosition[];wide?:boolean}) {
  return <section className={box}>
    <h3 className={heading}>{title}</h3>
    <div className="overflow-x-auto"><table className={table}>
      <thead><tr>{(wide ? ["Security","Managers","Reported value"] :
        ["Security","Net shares","Share effect","Price effect","Unallocated"]).map(k =>
        <th scope="col" key={k} className="px-2 py-2 text-slate-400 first:text-left">{k}</th>)}</tr></thead>
      <tbody>{rows.map(r => <tr key={r.cusip} className="border-t border-slate-800">
        <th scope="row" className="px-2 py-2 text-left" title={r.issuer + " · " + r.cusip}>
          {r.symbol ? <Link className="text-emerald-300 hover:underline" href={"/ticker/"+r.symbol} prefetch={false}>{r.symbol}</Link> : r.issuer}
        </th>
        <td className="px-2">{number(wide ? r.holders : r.shares)}</td>
        {wide ? <td className="px-2" title={exact(r.value)}>{level(r.value)}</td> :
          [r.quantity,r.price,r.unattributed].map((v,i) => <td className="px-2" key={i} title={exact(v/100)}>{usd(v/100)}</td>)}
      </tr>)}</tbody>
    </table></div>
  </section>;
}

function JuneReview({history:h}: {history:FixedHistory}) {
  const {totals:t,groups:g}=h.q2_review;
  const effects = [
    ["Share quantity", t.quantity - t.original_quantity],
    ["Reported prices", t.price - t.original_price],
    ["Listing and coverage changes", t.boundary],
    ["Still unresolved", t.remaining],
  ] as const;
  return <section className={box} aria-label="Q2 2026 analysis">
    <h3 className={heading}>Q2 2026 · Where the {level(t.old/100)} went</h3>
    <p className={body}>This breakdown explains the previously unallocated change. The revised quarterly totals below
      already include these amounts. We also reversed the apparent decline under Honeywell’s old identifier and grouped
      it with the successor securities.</p>
    <div className="mt-4 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
      {effects.map(([label,value],i) => <div className="rounded-lg border border-slate-700 p-3" key={label}>
        <p className="text-xs text-slate-300">{label}</p>
        <p className={"mt-1 text-xl font-semibold tabular-nums " + (i===3?"text-amber-300":"text-white")}
           title={exact(value/100)}>{usd(value/100)}</p>
      </div>)}
    </div>
    <p className={body}>SpaceX accounts for {level(g["SpaceX IPO"].net/100)} of the listing and coverage change.
      First appearances, disappearances, unmatched holdings and reorganizations stay separate from measured share changes.
      Q2 includes additional checks against historical closes, other filers and split notices.</p>
    <details className={body}><summary className="cursor-pointer text-emerald-300">Inspect unresolved Q2 positions and exact amounts</summary>
      <div className="overflow-x-auto"><table className={table} aria-label="Q2 exceptions">
        <thead><tr><th className="text-left" scope="col">Reason</th><th scope="col">Comparisons</th><th scope="col">Net change</th></tr></thead>
        <tbody>{[["unit_break","Share units or price movement unconfirmed"],["valuation","Reported price outside tolerance"],
          ["sparse","Too few independent price observations"]].map(([key,label])=>
          <tr key={key} className="border-t border-slate-800"><th scope="row" className="py-2 text-left font-normal">{label}</th>
            <td>{number(g[key].count)}</td><td>{exact(g[key].net/100)}</td></tr>)}</tbody>
      </table></div>
      {effects.map(([label,value])=><p key={label} className="mt-1 tabular-nums">{label} · {exact(value/100)}</p>)}
    </details>
  </section>;
}

export function FixedHoldings({history:h}: {history:FixedHistory}) {
  const rows=h.quarters;
  const labels=Object.keys(rows[7].sectors).sort((a,b)=>rows[7].sectors[b]-rows[7].sectors[a]);
  return <section className="relative z-10 min-w-0 space-y-3" aria-label="Fixed manager history">
    <h2 className="text-xl font-semibold text-white">Position analysis · {number(h.managers)} recurring managers</h2>
    <p className="text-sm leading-6 text-slate-300">The same managers reported every quarter from {h.baseline.period} through {rows[7].period}.
      Each comparison uses the preceding quarter. The figures below cover non-option share positions, including funds.</p>
    <div className="grid gap-3 md:grid-cols-2">{changes.map(m => <Trend key={m[0]} rows={rows} metric={m}/>)}</div>
    <JuneReview history={h}/>
    <section className={box}>
      <h3 className={heading}>Eight-quarter reconciliation</h3>
      <p className={body}>Share effect + price effect + listing and coverage changes + unresolved change = reported value change. Only Q2 2026 has a separate listing and coverage review. Dashes mark quarters without that review.
        The opening balance in {h.baseline.period} was {exact(h.baseline.value)}. Counts include entries and exits.</p>
      <div className="overflow-x-auto"><table className={table} aria-label="Quarterly reconciliation">
        <thead><tr>{["Quarter","Value","More","Fewer","Unchanged","Outside counts","Share effect","Price effect","Listings & coverage","Unresolved","Change"].map(t =>
          <th key={t} scope="col" className="px-2 py-2 text-slate-400 first:text-left">{t}</th>)}</tr></thead>
        <tbody>{rows.map(q=><tr className="border-t border-slate-800 last:bg-teal-950/50" key={q.period}>
          <th className="px-2 py-3 text-left" scope="row">{q.period}</th>
          <td className="px-2" title={exact(q.value)}>{level(q.value)}</td>
          {[q.up,q.down,q.flat,q.held].map((n,i)=><td className="px-2" key={i}>{number(n)}</td>)}
          {[q.quantity/100,q.price/100,(q.boundary ?? 0)/100,q.unattributed/100,q.change].map((v,i)=>
            <td className="px-2" key={i} title={i===2 && q.boundary==null ? undefined : exact(v)}>{i===2 && q.boundary==null ? "—" : usd(v)}</td>)}
        </tr>)}</tbody>
      </table></div>
      <details className={body}><summary className="cursor-pointer text-emerald-300">Show exact dollar amounts</summary>
        <div className="overflow-x-auto"><table className={table} aria-label="Exact dollar changes">
          <thead><tr>{["Quarter","Share effect","Price effect","Listings & coverage","Unresolved","Change"].map(t =>
            <th key={t} scope="col" className="px-2 py-2 first:text-left">{t}</th>)}</tr></thead>
          <tbody>{rows.map(q => <tr key={q.period} className="border-t border-slate-800">
            <th scope="row" className="px-2 py-2 text-left">{q.period}</th>
            {[q.quantity/100,q.price/100,(q.boundary ?? 0)/100,q.unattributed/100,q.change].map((v,i) => <td className="px-2" key={i}>{i===2 && q.boundary==null ? "—" : exact(v)}</td>)}
          </tr>)}</tbody>
        </table></div>
      </details>
      <details className={body}><summary className="cursor-pointer text-emerald-300">How to read these changes</summary>
        <p>Each position pairs a filing manager with a security identifier (CUSIP). Restatements replace prior reports.
          We merge additions only when their share positions do not overlap. Managers with ambiguous reports are excluded throughout.</p>
        <p>We value the change in shares at the prior implied price. The price effect uses ending shares.
          Entries and exits use their full reported value. Splits, transfers and reorganizations can affect share counts.
          These measures cannot establish trades or cash flows.</p>
        <p>Unclassified pairs include thin price evidence, identifier breaks and large price shifts. In the standard screen their change stays unresolved. The Q2 review separates verified events and unmatched endpoints.
          Price checks require at least ten manager observations of 100 shares or more at each date, with individual prices within 20% of each median.
          In the standard screen, when the median price falls by more than one third or rises by more than half, we require evidence that share units remained consistent.
          At least 25 continuing managers must qualify. A majority must be within 10% of prior shares, and at least 10 managers
          representing at least 10% of the group must report unchanged shares. We exclude known merger breaks.</p>
        <p>Invalid or materially inconsistent manager-security pairs are excluded throughout. These screens can miss corporate actions.
          The recurring group excludes newer and intermittent filers. Totals use full precision before rounding for display.</p>
      </details>
    </section>
    <h3 className="pt-3 text-lg font-semibold text-white">{rows[7].period} · Net changes by security</h3>
    <p className={body}>Ranked by the dollar effect of net share changes across comparable positions, including reductions and exits.
      Only securities with a resolved ticker appear in these rankings.</p>
    <div className="grid gap-3 xl:grid-cols-2">
      <Ranking title="Largest net increases" rows={h.increases}/><Ranking title="Largest net decreases" rows={h.decreases}/>
    </div>
    <div className="grid gap-3 xl:grid-cols-[1fr_2fr]">
      <Ranking title="Most widely held securities" rows={h.widely} wide/>
      <section className={box}><h3 className={heading}>Sector exposure · same managers</h3>
        <p className={body}>One November 2026 S&amp;P 500 sector reference applies to all eight quarters. Other holdings remain unclassified.</p>
        <div className="overflow-x-auto"><table className={table} aria-label="Sector exposure">
          <thead><tr><th scope="col" className="text-left">Sector</th>{rows.map(q=>
            <th key={q.period} scope="col" className="px-2 py-2">{q.period}</th>)}</tr></thead>
          <tbody>{labels.map(k=><tr key={k} className="border-t border-slate-800">
            <th scope="row" className="py-2 text-left font-normal">{k}</th>{rows.map(q=>
              <td key={q.period} className="px-2" title={exact(q.sectors[k])}>{level(q.sectors[k])}</td>)}
          </tr>)}</tbody>
        </table></div>
      </section>
    </div>
  </section>;
}
