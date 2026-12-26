import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import Module, { createRequire } from "node:module";
import path from "node:path";
import test from "node:test";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import ts from "typescript";

// Load the actual Next components with the same alias used by tsconfig.
function component() {
  const require = createRequire(import.meta.url);
  const original = Module._resolveFilename;
  const previous = { ...require.extensions };
  try {
    Module._resolveFilename = function (id, ...args) {
      return original.call(this, id.startsWith("@/") ? path.resolve(id.slice(2)) : id, ...args);
    };
    require.extensions[".ts"] = require.extensions[".tsx"] = (mod, file) => {
      const result = ts.transpileModule(readFileSync(file, "utf8"), {
        fileName: file,
        compilerOptions: { jsx: ts.JsxEmit.ReactJSX, target: ts.ScriptTarget.ES2022,
          module: ts.ModuleKind.CommonJS, esModuleInterop: true },
      });
      mod._compile(result.outputText, file);
    };
    return require("../components/profiles/EnhancedProfileDashboards.tsx");
  } finally {
    Module._resolveFilename = original;
    for (const ext of [".ts", ".tsx"]) {
      if (previous[ext]) require.extensions[ext] = previous[ext];
      else delete require.extensions[ext];
    }
  }
}

const { EnhancedInstitutionDashboard: Dashboard, EnhancedProfilesOverview: Profiles } = component();
const data = process.env.WALNUT_TEST_DASHBOARD_JSON
  ? JSON.parse(readFileSync(process.env.WALNUT_TEST_DASHBOARD_JSON, "utf8")).payload
  : { summary: [], top_institutions: [], position_changes: [], sector_exposure: [], most_widely_held: [],
      recent_filings: [], largest_new_positions: [], largest_exits: [], institutional_activity_over_time: [],
      previous_report_quarter: 2, latest_available_is_comparable: true, latest_available_report_year: 2026,
      latest_available_report_quarter: 3, matched_institutions: 5504, matched_coverage_pct: 88.6,
      previous_value_coverage_pct: 25, mapped_comparison_institutions: 5200,
      holdings_as_of: "2026-12-25T12:00:00Z" };

function render(props, period = "Q3 2026") {
  return renderToStaticMarkup(React.createElement(Dashboard, { data: props, period }));
}

test("Q3 labels matched managers and discloses value coverage", () => {
  const html = render(data);
  assert.match(html, /Q3 2026/);
  assert.ok(html.includes(data.matched_institutions.toLocaleString("en-US") + " managers reported holdings in both quarters"));
  assert.ok(html.includes(data.matched_coverage_pct.toFixed(1) + "% of Q2"));
  assert.match(html, /prior reported value/);
  assert.doesNotMatch(html, /ingestion is incomplete|\bNaN\b|undefined%|Infinity/);
  if (data.top_institutions.length) assert.ok(html.includes(data.top_institutions[0].href));
});

test("the legacy fallback retains the Q2 and 3% notice", () => {
  const html = render({ ...data, latest_available_is_comparable: false, latest_available_coverage_pct: 3 }, "Q2 2026");
  assert.match(html, /Q3 2026 data ingestion is incomplete \(3% manager coverage\)/);
  assert.doesNotMatch(html, /5,504 managers reported/);
});

test("locked preview contains no matched-manager detail", () => {
  const html = render({ ...data, locked: true, summary: [] }, "Latest available 13F quarter");
  assert.doesNotMatch(html, /5,504 managers reported|prior reported value/);
});

test("unequal reporting populations never render implied sector trades", () => {
  const input = { ...data, report_quarter: 3, report_year: 2026, sector_exposure: [
    { period: "Q2 2026", segments: [{ label: "Energy", value: 9000000000, percent: 100 }] },
    { period: "Q3 2026", segments: [{ label: "Energy", value: 2000000000, percent: 100 }] },
  ] };
  const html = render(input);
  assert.match(html, /Reported value by sector/i);
  assert.match(html, /Reporting coverage/i);
  assert.match(html, /Sector changes are withheld/);
  assert.doesNotMatch(html, /Net position change by sector|Top moving sectors|\bNaN\b|undefined%/i);
  const legacy = render({ ...input, holdings_as_of: undefined, latest_available_is_comparable: false });
  assert.match(legacy, /Net position change by sector/i);
  assert.doesNotMatch(legacy, /Sector changes are withheld/);
});


test("eight visible quarters include comparison denominators and default to the latest sector period", () => {
  const periods = ["Q4 2024", "Q1 2025", "Q2 2025", "Q3 2025", "Q4 2025", "Q1 2026", "Q2 2026", "Q3 2026"];
  const html = render({ ...data, continuous_managers: 12,
    sector_exposure: periods.map(period => ({ period, segments: [{label: "Energy", value: 100, percent: 100}] })),
    institutional_activity_over_time: periods.map((period,i) => ({ period, tracked_institutions: 500+i,
      portfolio_value: 999+i, matched_portfolio_value: 100+i, total_positions: 100,
      comparison_managers: 400, position_increase_count: 10, position_decrease_count: 5,
      position_increase_value: 50, position_decrease_value: -10, net_value_change: 40 })),
  });
  for (const q of periods) assert.ok(html.includes(q + " sector exposure"));
  assert.match(html, /aria-pressed="true" aria-label="Q3 2026 sector exposure"/);
  assert.equal((html.match(/scope="row"/g) ?? []).length, 8);
  assert.doesNotMatch(html, /\bNaN\b|Infinity|undefined%/);
});

const quarters = ["Q4 2024", "Q1 2025", "Q2 2025", "Q3 2025", "Q4 2025", "Q1 2026", "Q2 2026", "Q3 2026"];
const widget = process.env.WALNUT_TEST_CARD_JSON
  ? JSON.parse(readFileSync(process.env.WALNUT_TEST_CARD_JSON, "utf8"))
  : { title: "Institutions", kind: "institutions", href: "/institutions",
      comparison_label: "Q3 2026 vs Q2 2026",
      metrics: [{ label: "Managers", value: 8881, change_pct: -0.904 },
        { label: "13F holdings", value: 80434537228445, format: "currency", change_pct: 1.297 }],
      trend: { cadence: "quarterly filings", metric_label: "13F holdings", value_format: "currency",
        points: quarters.map((label, i) => ({ label, value: i === 7 ? 80434537228445 : 60000000000000 + i })) } };

function renderWidget(card) {
  return renderToStaticMarkup(React.createElement(Profiles, { data: { cards: [card], activity: [] } }));
}

test("Institutions card links to the dashboard with eight 13F points and matching precision", () => {
  const html = renderWidget(widget);
  for (const item of ["8,881", "$80.43T", "-0.90%", "+1.30%", "Q3 2026 vs Q2 2026",
    'href="/institutions"', "13F holdings, from Q4 2024 to Q3 2026"]) assert.ok(html.includes(item), item);
  assert.deepEqual(widget.trend.points.map(p => p.label), quarters);
  for (const point of widget.trend.points) assert.ok(html.includes(point.label + " · $" + point.value.toLocaleString("en-US")));
  assert.equal(html.match(/<polyline points="([^"]+)"/)[1].trim().split(/\s+/).length, 8);
  assert.doesNotMatch(html, /2,276|\$42\.3T|NaN|undefined%/);
});

test("a missing report retains the link without a zero chart or stale metrics", () => {
  const html = renderWidget({ ...widget, trend: null, metrics: [], comparison_label: "13F report unavailable" });
  assert.match(html, /13F report unavailable/);
  assert.match(html, /href="\/institutions"/);
  assert.doesNotMatch(html, /profile-card-institutions|\$80\.43T|8,881|Q3 2026/);
});
const filings = process.env.WALNUT_TEST_SEC_JSON
  ? JSON.parse(readFileSync(process.env.WALNUT_TEST_SEC_JSON, "utf8")).payload
  : { ...data, status: "ok", report_year: 2026, report_quarter: 3,
    sec_full_filings: { basis: "sec-full-13f-v1", as_of: "2026-11-30",
      quarters: quarters.map((period, i) => ({ period, reporters: 200+i, value: 1000000000000+i,
        reconciled: 172, reconciled_value: 800000000000, leaders: [{ name: "Sample filer", cik: "0000123456",
          accession: "0000123456-26-000001", value: 500000000000, positions: 200, previous: null }] })) } };

test("the SEC view uses all full reports for eight periods and links each leader to EDGAR", () => {
  const html = render(filings);
  const rows = filings.sec_full_filings.quarters;
  for (const q of rows) {
    assert.ok(html.includes(q.period + " · $" + q.value.toLocaleString("en-US") + " · " + q.reporters.toLocaleString("en-US") + " managers"));
  }
  for (const r of rows[7].leaders) {
    assert.ok(html.includes("/edgar/data/" + Number(r.cik) + "/" + r.accession.replaceAll("-", "") + "/" + r.accession + "-index.htm"));
    assert.ok(html.includes("$" + r.value.toLocaleString("en-US")));
  }
  assert.match(html, /Position analysis/);
  assert.doesNotMatch(html, /continuous managers|same 12 managers|Total Portfolio Value|\bNaN\b|Infinity|undefined%/i);
  if (process.env.WALNUT_TEST_SEC_JSON) {
    assert.ok(html.includes("$80,434,537,228,445 across 8,881 managers"));
    assert.match(html, /BlackRock, Inc\./);
    assert.ok(html.includes("$6,791,591,104,981"));
    assert.doesNotMatch(html, /Walnut manager profiles|Recent filings and leading holdings|Open manager profiles/i);
  }
});

test("stale, inconsistent and damaged SEC snapshots cannot populate the full-report view", () => {
  for (const mutate of [
    r => r.quarters.pop(), r => r.quarters.reverse(), r => { r.as_of = "2026-08-31"; },
    r => { r.quarters[7].reconciled_value = r.quarters[7].value + 1; },
    r => { r.quarters[7].leaders[0] = null; }, r => { r.quarters[0].leaders[0].accession = "unverified"; },
    r => r.quarters[0].leaders.push(r.quarters[0].leaders[0]),
  ]) {
    const copy = structuredClone(filings);
    mutate(copy.sec_full_filings);
    assert.doesNotMatch(render(copy), /Reported 13F value by quarter|Largest manager/);
  }
  assert.doesNotMatch(render(filings, "Q2 2026"), /Reported 13F value by quarter|Largest manager/);
});
test("a locked report never renders SEC values, sample portfolios or rankings", () => {
  const html = render({ ...filings, locked: true });
  assert.match(html, /Unlock institutional holdings/);
  assert.doesNotMatch(html, /sec.gov|Sample filer|BlackRock|<table|<svg|[$][0-9]/);
});

const history = JSON.parse(readFileSync("../backend/app/data/fixed_13f_2026q3.json", "utf8"));
const realPanel = { ...filings, fixed_history: history, recent_filings: [
  { cik: "0001867057", name: "Morrissey", href: "/institution/0001867057", symbol: "SPYM",
    filing_date: "2026-12-15", value: 22470406 },
] };

test("animated SEC snapshot, six fixed series, eight dates and a streamlined institutional page", () => {
  const html = render(realPanel);
  assert.match(html, /4,800 recurring managers/);
  assert.equal((html.match(/data-trend=/g) ?? []).length, 6);
  assert.equal((html.match(/class="walnut-quarter-reveal"/g) ?? []).length, 7);
  const charts = [...html.matchAll(/<svg [^>]*aria-label="([^"]+ by quarter)"[^>]*>(.*?)<\/svg>/gs)];
  assert.equal(charts.length, 7);
  for (const [, , svg] of charts) {
    assert.equal((svg.match(/<circle /g) ?? []).length, 8);
    assert.equal(svg.match(/<polyline .*?points="([^"]+)"/)?.[1].split(" ").length, 8);
  }
  assert.ok(html.indexOf("Recurring manager trends") < html.indexOf("Top managers by 13F value"));
  assert.match(html, /Reported 13F value by quarter/);
  assert.match(html, /Share position value by quarter/);
  assert.match(html, /Largest share increase by value/);
  assert.match(html, /Most widely held/);
  assert.match(html, /[+]0\.57% vs Q2 2026/);
  assert.match(html, /-0\.03% vs Q2 2026/);
  assert.match(html, /[+]2\.89% vs Q2 2026/);
  assert.ok(charts.find((item) => item[1] === "Price effect by quarter")[2].includes('stroke-dasharray="3 4"'));
  for (const q of history.quarters) {
    assert.ok(html.includes(q.period + " · $" + q.value.toLocaleString("en-US")));
    for (const cents of [q.quantity, q.price]) {
      assert.ok(html.includes(q.period + " · " + (cents / 100).toLocaleString("en-US", {
        style: "currency", currency: "USD", minimumFractionDigits: 0, maximumFractionDigits: 2,
      })));
    }
  }
  assert.match(html, /651,810/);
  assert.doesNotMatch(html, /unresolved|unallocated|unattributed|reconciliation|Q2 2026 analysis|Q2 exceptions|Check the eight quarterly totals|Exact dollar changes/i);
  assert.doesNotMatch(html, /Walnut manager profiles|Recent filings and leading holdings|Open manager profiles|Managers with position details|Morrissey|0001867057|2026-12-15/i);
  assert.match(html, /Reported value change by quarter/);
  assert.match(html, /568,075/);
  assert.match(html, /href="\/ticker\/NVDA"/);
  assert.match(html, /Sector exposure/);
  assert.doesNotMatch(html, /351,132|317,586|154\.7B|SPLG|\/ticker\/PS"|\/ticker\/EQR"|NaN|undefined%/);
  for (const row of history.quarters) {
    assert.ok(html.includes(row.up.toLocaleString("en-US")));
    assert.ok(html.includes(row.down.toLocaleString("en-US")));
  }
});

test("drift, stale assignments and broken reconciliations suppress the entire comparison", () => {
  for (const mutate of [
    h => h.q2_review.totals.price++, h => h.quarters[6].boundary++, h => h.q2_review.groups.sparse.net++, h => h.quarters.reverse(), h => h.quarters.pop(), h => h.quarters[1].managers++,
    h => h.quarters[0].membership="wrong", h => h.quarters[4].quantity++,
    h => h.quarters[3].up--, h => h.quarters[5].sectors.Energy++, h => h.baseline.value++,
    h => h.widely[0].symbol="SPLG", h => h.decreases[0].quantity++, h => h.increases[0].shares=-1,
  ]) {
    const copy = structuredClone(realPanel);
    mutate(copy.fixed_history);
    const html = render(copy);
    assert.match(html,/Position analysis is unavailable/);
    assert.equal((html.match(/class="walnut-quarter-reveal"/g) ?? []).length, 1);
    assert.match(html, /Reported 13F value by quarter/);
    assert.doesNotMatch(html, /Largest share increase by value|Share position value by quarter/);
    assert.doesNotMatch(html,/data-trend|Top increased positions|Net reported value change|recurring managers/);
  }
  assert.doesNotMatch(render({...realPanel,locked:true}),/recurring managers|data-trend|SPYM|sec.gov/);
});
