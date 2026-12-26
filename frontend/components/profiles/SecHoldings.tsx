import type { ReactNode } from "react";
import Link from "next/link";
import { ArrowUpRight, ChartNoAxesCombined, Landmark, Users } from "lucide-react";
import { FixedMetrics } from "./FixedHoldings";
import { HoldingsTrend } from "./HoldingsTrend";
import type { FixedHistory, InstitutionsOverviewResponse, SecQuarter } from "@/lib/api";

const money = (n: number) => "$" + n.toLocaleString("en-US");
const compact = (n: number) => new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", notation: "compact", maximumFractionDigits: 2,
}).format(n);
const count = (n: number) => n.toLocaleString("en-US");
const valid = (n: number) => Number.isSafeInteger(n) && n >= 0;
const panel = "min-w-0 rounded-lg border border-slate-700/70 bg-slate-950/65 p-4";

export function fullFilings(data: InstitutionsOverviewResponse) {
  const report = data.sec_full_filings;
  if (data.locked || data.status !== "ok" || !report || report.basis !== "sec-full-13f-v1" ||
      !data.report_year || !data.report_quarter || !Array.isArray(report.quarters) ||
      report.quarters.length !== 8 || !/^\d{4}-\d{2}-\d{2}$/.test(report.as_of)) return null;
  const cutoff = Date.parse(report.as_of);
  if (!Number.isFinite(cutoff) || new Date(cutoff).toISOString().slice(0, 10) !== report.as_of ||
      cutoff < Date.UTC(data.report_year, data.report_quarter * 3, 0)) return null;
  const last = data.report_year * 4 + data.report_quarter - 1;
  const ok = report.quarters.every((q, index) => {
    const t = last - 7 + index;
    return q && q.period === "Q" + (t % 4 + 1) + " " + Math.floor(t / 4) &&
      valid(q.value) && q.value > 0 && valid(q.reporters) && q.reporters > 0 &&
      valid(q.reconciled) && q.reconciled <= q.reporters && valid(q.reconciled_value) &&
      q.reconciled_value <= q.value && Array.isArray(q.leaders) && q.leaders.length > 0 &&
      q.leaders.length <= Math.min(10, q.reporters) &&
      new Set(q.leaders.map(m => m?.cik)).size === q.leaders.length &&
      q.leaders.every((m, i) => m && /^\d{10}$/.test(m.cik) && /^\d{10}-\d{2}-\d{6}$/.test(m.accession) &&
        valid(m.value) && m.value <= (i ? q.leaders[i - 1].value : q.value) && valid(m.positions) &&
        (m.previous == null || valid(m.previous)) && typeof m.name === 'string' && !!m.name.trim()) &&
      q.leaders.reduce((total, m) => total + m.value, 0) <= q.value;
  });
  return ok ? report : null;
}

function filingUrl(m: SecQuarter["leaders"][number]) {
  return "https://www.sec.gov/Archives/edgar/data/" + Number(m.cik) + "/" +
    m.accession.replace(/-/g, "") + "/" + m.accession + "-index.htm";
}

function Highlight({ icon, label, value, detail, href, title }: {
  icon: ReactNode; label: string; value: string; detail: string; href?: string; title?: string;
}) {
  const contents = <>
    <div className="flex items-center gap-3">
      {icon}
      <h3 className="text-[10px] font-medium uppercase tracking-[.14em] text-slate-400">{label}</h3>
    </div>
    <p className="mt-3 truncate text-sm font-semibold text-white" title={value}>{value}</p>
    <p className="mt-1 text-xs font-semibold tabular-nums text-emerald-300" title={title}>{detail}</p>
  </>;
  if (!href) return <div className={panel}>{contents}</div>;
  const style = panel + " block transition-colors hover:border-emerald-400/50 focus-visible:outline-emerald-300";
  return href.startsWith("/") ? <Link className={style} href={href} prefetch={false}>{contents}</Link>
    : <a className={style} href={href}>{contents}</a>;
}

const iconBox = "h-10 w-10 shrink-0 rounded-lg border p-2.5";
const mint = iconBox + " border-emerald-300/30 bg-emerald-300/10 text-emerald-200";

export function SecHoldings({ report, history }: { history?: FixedHistory | null; report: NonNullable<InstitutionsOverviewResponse["sec_full_filings"]> }) {
  const { quarters } = report;
  const current = quarters[7];
  const leader = current.leaders[0];
  const widely = history?.widely[0];
  const increase = history?.increases[0];
  return <div className="relative z-10 space-y-3">
    <div className="grid gap-3 xl:grid-cols-[minmax(0,1.7fr)_minmax(0,.9fr)]">
      <section className={panel}>
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div>
            <h2 className="text-sm font-semibold uppercase tracking-widest text-white">Institutional holdings snapshot</h2>
            <p className="mt-1 text-xs leading-5 text-slate-400">Full 13F reports include options. Managers vary by quarter and may report overlapping holdings.</p>
          </div>
          <a className="text-xs text-emerald-300 hover:underline" href="https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets">SEC files through {report.as_of} ↗</a>
        </div>
        <div className="mt-4 grid gap-3 md:grid-cols-[9rem_minmax(0,1fr)]">
          <div>
            <p className="text-3xl font-semibold tabular-nums text-white" title={money(current.value)}>{compact(current.value)}</p>
            <p className="mt-1 text-[10px] uppercase tracking-[.14em] text-slate-400">Reported 13F holdings</p>
            <p className="mt-3 text-xs leading-5 tabular-nums text-slate-300">{money(current.value)} across {count(current.reporters)} managers</p>
          </div>
          <HoldingsTrend hero label="Reported 13F value" tone="mint"
            points={quarters.map(q => ({ label: q.period, value: q.value, reporters: q.reporters }))} />
        </div>
      </section>
      <section aria-label="Quarter highlights" className="grid min-w-0 gap-3 sm:grid-cols-2">
        <Highlight icon={<Landmark aria-hidden className={mint} />} label="Largest manager"
          value={leader.name} detail={compact(leader.value) + " reported"} href={filingUrl(leader)} title={money(leader.value)} />
        <Highlight icon={<Users aria-hidden className={iconBox + " border-violet-300/30 bg-violet-300/10 text-violet-200"} />}
          label="Reporting managers" value={count(current.reporters)} detail={"Full reports · " + current.period} />
        {history && widely && increase && <>
          <Highlight icon={<ChartNoAxesCombined aria-hidden className={iconBox + " border-amber-300/30 bg-amber-300/10 text-amber-200"} />}
            label="Most widely held" value={widely.symbol ?? widely.issuer}
            detail={count(widely.holders) + " of " + count(history.managers) + " recurring managers"}
            href={widely.symbol ? "/ticker/" + widely.symbol : undefined} />
          <Highlight icon={<ArrowUpRight aria-hidden className={mint} />} label="Largest share increase by value"
            value={increase.symbol ?? increase.issuer} detail={"+" + compact(increase.quantity / 100) + " · recurring managers"}
            title={money(increase.quantity / 100)} href={increase.symbol ? "/ticker/" + increase.symbol : undefined} />
        </>}
      </section>
    </div>
    {history && <FixedMetrics history={history} />}
    <section className={panel}>
      <h2 className="text-sm font-semibold uppercase tracking-widest text-white">Top managers by 13F value</h2>
      <div className="mt-3 overflow-x-auto"><table className="w-full whitespace-nowrap text-right text-xs tabular-nums text-slate-200">
        <thead><tr className="text-slate-400">{["Reporting manager", current.period, quarters[6].period, "Entries", "SEC filing"].map(label =>
          <th key={label} className="px-2 py-2 first:text-left" scope="col">{label}</th>)}</tr></thead>
        <tbody>{current.leaders.map(m => <tr key={m.cik} className="border-t border-white/10">
          <th scope="row" className="px-2 py-2 text-left font-medium">{m.name}</th>
          <td className="px-2">{money(m.value)}</td><td className="px-2">{m.previous == null ? "—" : money(m.previous)}</td>
          <td className="px-2">{count(m.positions)}</td><td className="px-2"><a className="text-emerald-300 hover:underline" href={filingUrl(m)}>{m.accession} ↗</a></td>
        </tr>)}</tbody>
      </table></div>
      <details className="mt-4 text-xs leading-5 text-slate-300">
        <summary className="cursor-pointer text-emerald-300">Check the eight quarterly totals against filing entries</summary>
        <p className="my-2">Full report values come from SEC summary pages. Restatements replace earlier reports. Supplemental additions and notices are excluded. Shared positions can appear in multiple portfolios. Totals include reported options and can exceed the value of unique securities held.</p>
        <p>The last two columns include only reports whose entry counts and dollar sums both match the SEC information tables exactly.</p>
        <div className="overflow-x-auto"><table className="mt-2 w-full whitespace-nowrap text-right tabular-nums">
          <thead><tr>{["Quarter", "Reporters", "Reported value", "Exact matches", "Value of matches"].map(key =>
            <th key={key} scope="col" className="px-2 py-2 first:text-left">{key}</th>)}</tr></thead>
          <tbody>{quarters.map(q => <tr key={q.period} title={q.period + " · " + money(q.value) + " · " + count(q.reporters) + " managers"} className="border-t border-white/10">
            <th scope="row" className="px-2 py-2 text-left">{q.period}</th>
            {[count(q.reporters), money(q.value), count(q.reconciled), money(q.reconciled_value)].map((v,i) =>
              <td className="px-2" key={i}>{v}</td>)}
          </tr>)}</tbody>
        </table></div>
      </details>
    </section>
  </div>;
}
