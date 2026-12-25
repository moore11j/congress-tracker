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
    return require("../components/profiles/EnhancedProfileDashboards.tsx").EnhancedInstitutionDashboard;
  } finally {
    Module._resolveFilename = original;
    for (const ext of [".ts", ".tsx"]) {
      if (previous[ext]) require.extensions[ext] = previous[ext];
      else delete require.extensions[ext];
    }
  }
}

const Dashboard = component();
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
    assert.ok(html.includes("6,360 managers"));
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
    assert.doesNotMatch(render(copy), /Largest reporting managers/);
  }
  assert.doesNotMatch(render(filings, "Q2 2026"), /Largest reporting managers/);
});
test("a locked report never renders SEC values, sample portfolios or rankings", () => {
  const html = render({ ...filings, locked: true });
  assert.match(html, /Unlock institutional holdings/);
  assert.doesNotMatch(html, /sec.gov|Sample filer|BlackRock|<table|<svg|[$][0-9]/);
});
