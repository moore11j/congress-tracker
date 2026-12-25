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
