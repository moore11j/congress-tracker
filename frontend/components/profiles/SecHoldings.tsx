import type { FixedHistory, InstitutionsOverviewResponse, SecQuarter } from "@/lib/api";

const money = (n: number) => "$" + n.toLocaleString("en-US");
const compact = (n: number) => new Intl.NumberFormat("en-US", {
  style: "currency", currency: "USD", notation: "compact", maximumFractionDigits: 2,
}).format(n);
const count = (n: number) => n.toLocaleString("en-US");
const valid = (n: number) => Number.isSafeInteger(n) && n >= 0;
const panel = "min-w-0 rounded-xl border border-slate-700/70 bg-slate-950/65 p-4";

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

export function SecHoldings({ report, history }: { history?: FixedHistory | null; report: NonNullable<InstitutionsOverviewResponse["sec_full_filings"]> }) {
  const { quarters } = report;
  const current = quarters[quarters.length - 1];
  const max = Math.max(...(history?.quarters ?? quarters).map(q => q.value));
  return <div className="relative z-10 space-y-3">
    <div className="grid gap-3 xl:grid-cols-[1.6fr_1fr]">
      <section className={panel}>
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-xs font-semibold uppercase tracking-widest text-slate-300">Reported 13F holdings · {current.period}</h2>
            <p className="mt-2 text-4xl font-semibold tabular-nums text-white">{compact(current.value)}</p>
            <p className="mt-1 text-sm tabular-nums text-slate-300">{money(current.value)} across {count(current.reporters)} managers</p>
          </div>
          <a className="text-xs text-emerald-300 hover:underline" href="https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets">SEC files through {report.as_of} ↗</a>
        </div>
        <p className="mt-2 text-xs leading-5 text-slate-400">All full reports, including options. Shared holdings can appear in multiple portfolios.</p>
        {history && <div className="mt-4 border-t border-slate-700 pt-4">
          <h3 className="text-sm font-semibold text-white">Share positions · same {count(history.managers)} managers</h3>
          <div className="overflow-x-auto">
            <ol className="grid min-w-[34rem] grid-cols-8 gap-2" aria-label="Fixed manager share values">
              {history.quarters.map((q,i) => <li key={q.period} className="text-center text-xs tabular-nums"
                  title={q.period + " · " + money(q.value) + " · " + count(q.managers) + " managers"}>
                <div className="flex h-40 flex-col justify-end gap-1">
                  <span className="text-white">{compact(q.value)}</span>
                  <div className={"mx-auto w-3/4 rounded-t-sm " + (i === 7 ? "bg-emerald-300" : "bg-teal-600")}
                    style={{ height: (q.value / max * 78) + "%" }} />
                </div>
                <p className="border-t border-slate-600 pt-2 text-slate-300">{q.period}</p>
              </li>)}
            </ol>
          </div>
        </div>}
      </section>
      <section className={panel}>
        <h2 className="text-xs font-semibold uppercase tracking-widest text-slate-300">Largest reporting managers</h2>
        <ol className="mt-3 divide-y divide-white/10">
          {current.leaders.slice(0,5).map(m => <li key={m.cik} className="flex items-center justify-between gap-4 py-3 text-sm">
            <a className="min-w-0 break-words text-emerald-200 hover:underline" href={filingUrl(m)}>{m.name} ↗</a>
            <span className="shrink-0 font-semibold tabular-nums text-white" title={money(m.value)}>{compact(m.value)}</span>
          </li>)}
        </ol>
        <p className="mt-2 text-xs leading-5 text-slate-400">Open a manager’s SEC filing to check the reported amount.</p>
      </section>
    </div>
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
