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
  if (!h || !sec || data.locked || h.version !== "sec-fixed-shares-v1" || h.asOf !== sec.as_of ||
      h.asOf !== "2026-11-30" || !positive(h.managers) || !/^[a-f0-9]{64}$/.test(h.membership) ||
      h.baseline?.period !== "Q3 2024" || !positive(h.baseline.value) || !positive(h.baseline.positions) ||
      !Array.isArray(h.quarters) || h.quarters.length !== 8) return null;
  for (const [i, q] of h.quarters.entries()) {
    const before = i ? h.quarters[i-1] : h.baseline;
    if (!q || q.period !== sec.quarters[i]?.period || q.managers !== h.managers || q.membership !== h.membership ||
        ![q.value,q.positions,q.up,q.down,q.flat,q.held,q.entered,q.exited].every(count) || !q.value ||
        ![q.change,q.quantity,q.price,q.unattributed].every(Number.isSafeInteger) ||
        q.value - before.value !== q.change || q.quantity + q.price + q.unattributed !== q.change * 100 ||
        q.positions !== before.positions + q.entered - q.exited ||
        q.up + q.down + q.flat + q.held !== q.positions + q.exited ||
        !q.sectors || !Object.values(q.sectors).every(count) ||
        Object.values(q.sectors).reduce((a,b) => a+b,0) !== q.value) return null;
  }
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

const series = [
  ["up","Positions with more shares"], ["down","Positions with fewer shares"], ["change","Reported value change"],
  ["quantity","Share quantity effect"], ["price","Price effect"], ["unattributed","Unallocated change"],
] as const;

function Trend({rows, metric}: {rows: FixedQuarter[]; metric: typeof series[number]}) {
  const [key,label] = metric;
  const counts = key === "up" || key === "down";
  const values = rows.map(q => q[key] / (counts || key === "change" ? 1 : 100));
  const lo = Math.min(0,...values), hi = Math.max(0,...values);
  const y = (v: number) => 98 - 88 * (v-lo) / (hi-lo || 1);
  const zero = y(0);
  const color = key === "down" ? "#fb7185" : key === "price" ? "#7dd3fc" :
    key === "unattributed" ? "#fbbf24" : "#5eead4";
  return <article className={box} data-trend={key}>
    <h3 className={heading}>{label}</h3>
    <p className="mt-2 text-2xl font-semibold tabular-nums text-white" title={counts ? number(values[7]) : exact(values[7])}>
      {counts ? number(values[7]) : usd(values[7])}</p>
    <svg viewBox="0 0 320 128" className="mt-2 w-full" role="img" aria-label={label + " by quarter"}>
      <line x1="0" y1={zero} x2="320" y2={zero} stroke="#64748b" />
      {values.map((v,i) => <g key={rows[i].period}>
        <title>{rows[i].period + " · " + (counts ? number(v) : exact(v))}</title>
        <rect x={i*40+7} y={Math.min(y(v),zero)} width={26} height={Math.abs(y(v)-zero)}
          rx="2" fill={color} opacity={i === 7 ? 1 : 0.58} />
        <text x={i*40+20} y="117" textAnchor="middle" fontSize="9" fill="#b9c9dd">
          {rows[i].period.slice(0,2) + " ’" + rows[i].period.slice(-2)}</text>
      </g>)}
    </svg>
  </article>;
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

export function FixedHoldings({history:h}: {history:FixedHistory}) {
  const rows=h.quarters;
  const labels=Object.keys(rows[7].sectors).sort((a,b)=>rows[7].sectors[b]-rows[7].sectors[a]);
  return <section className="relative z-10 min-w-0 space-y-3" aria-label="Fixed manager history">
    <h2 className="text-xl font-semibold text-white">Position analysis · {number(h.managers)} recurring managers</h2>
    <p className="text-sm leading-6 text-slate-300">The same managers reported every quarter from {h.baseline.period} through {rows[7].period}.
      Each comparison uses the preceding quarter. The figures below cover non-option share positions, including funds.</p>
    <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">{series.map(m => <Trend key={m[0]} rows={rows} metric={m}/>)}</div>
    <section className={box}>
      <h3 className={heading}>Eight-quarter reconciliation</h3>
      <p className={body}>Share quantity effect + price effect + unallocated change = reported value change.
        The opening balance in {h.baseline.period} was {exact(h.baseline.value)}. Counts include entries and exits.</p>
      <div className="overflow-x-auto"><table className={table} aria-label="Quarterly reconciliation">
        <thead><tr>{["Quarter","Value","More","Fewer","Unchanged","Unclassified","Share effect","Price effect","Unallocated","Change"].map(t =>
          <th key={t} scope="col" className="px-2 py-2 text-slate-400 first:text-left">{t}</th>)}</tr></thead>
        <tbody>{rows.map(q=><tr className="border-t border-slate-800 last:bg-teal-950/50" key={q.period}>
          <th className="px-2 py-3 text-left" scope="row">{q.period}</th>
          <td className="px-2" title={exact(q.value)}>{level(q.value)}</td>
          {[q.up,q.down,q.flat,q.held].map((n,i)=><td className="px-2" key={i}>{number(n)}</td>)}
          {[q.quantity/100,q.price/100,q.unattributed/100,q.change].map((v,i)=>
            <td className="px-2" key={i} title={exact(v)}>{usd(v)}</td>)}
        </tr>)}</tbody>
      </table></div>
      <details className={body}><summary className="cursor-pointer text-emerald-300">Show exact dollar amounts</summary>
        <div className="overflow-x-auto"><table className={table} aria-label="Exact dollar changes">
          <thead><tr>{["Quarter","Share effect","Price effect","Unallocated","Change"].map(t =>
            <th key={t} scope="col" className="px-2 py-2 first:text-left">{t}</th>)}</tr></thead>
          <tbody>{rows.map(q => <tr key={q.period} className="border-t border-slate-800">
            <th scope="row" className="px-2 py-2 text-left">{q.period}</th>
            {[q.quantity/100,q.price/100,q.unattributed/100,q.change].map((v,i) => <td className="px-2" key={i}>{exact(v)}</td>)}
          </tr>)}</tbody>
        </table></div>
      </details>
      <details className={body}><summary className="cursor-pointer text-emerald-300">How to read these changes</summary>
        <p>Each position pairs a filing manager with a security identifier (CUSIP). Restatements replace prior reports.
          We merge additions only when their share positions do not overlap. Managers with ambiguous reports are excluded throughout.</p>
        <p>We value the change in shares at the prior implied price. The price effect uses ending shares.
          Entries and exits use their full reported value. Splits, transfers and reorganizations can affect share counts.
          These measures cannot establish trades or cash flows.</p>
        <p>Unclassified pairs include thin price evidence, identifier breaks and large price shifts. Their full change stays unallocated.
          Price checks require at least ten manager observations of 100 shares or more at each date, with individual prices within 20% of each median.
          When the median price falls by more than one third or rises by more than half, we require evidence that share units remained consistent.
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
