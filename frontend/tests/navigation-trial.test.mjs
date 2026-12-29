import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import vm from "node:vm";
import ts from "typescript";

const read = path => fs.readFileSync(path, "utf8");
const source = ts.transpileModule(read("lib/navigationTrial.ts"), {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 }
}).outputText;

function trial({ date = "2026-12-29T08:00:00Z", internal = false, production = true, consent = true, blocked = false } = {}) {
  const events = [], ga = [], exports = {};
  vm.runInNewContext(source, {
    exports, Date: class extends Date { static now() { return Date.parse(date); } },
    require: name => ({
      "./api": { recordProductEvent(event) { if (blocked) throw Error("blocked"); events.push(event); } },
      "./analyticsEnvironment": { isProductionAnalyticsHost: () => production },
      "./analyticsContext": { analyticsConsent: () => consent, analyticsIdentity: () => ({ is_internal: internal }) },
      "./googleAnalytics": { recordGoogleAnalyticsEvent: (name, props) => ga.push([name, props]) },
    }[name])
  });
  return { ...exports, events, ga };
}

test("28 Vancouver days exclude known admins, previews and denied consent in both sinks", () => {
  for (const options of [{ date: "2026-12-29T07:59:59.999Z" }, { date: "2027-01-26T08:00:00Z" },
    { production: false }, { internal: true }, { consent: false }]) {
    const t = trial(options);
    t.trackNavigation("tool", "/screener");
    t.trackPanel("news", "selected");
    t.trackPanel("news", "empty");
    assert.equal(t.events.length + t.ga.length, 0);
  }
  for (const date of ["2026-12-29T08:00:00Z", "2027-01-26T07:59:59.999Z"]) {
    const t = trial({ date });
    t.trackNavigation("main", "/?mode=all");
    t.trackNavigation("tool", "/retirement-calculator");
    t.trackNavigation("tool", "/options-calculator");
    t.trackSavedScreen("apply");
    t.trackPanel("ownership", "selected");
    t.trackPanel("ownership", "locked");
    assert.deepEqual(t.events.map(e => e.properties.feature), ["feed", "retirement_calculator", "options_calculator", "apply", "ownership", "ownership"]);
    assert.equal(t.events[4].event_name, "navigation_selected");
    assert.equal(t.events[5].event_name, "ticker_panel_result");
    assert.equal(t.events[5].properties.action, "locked");
    assert.deepEqual(t.ga, t.events.map(e => [e.event_name, e.properties]));
    assert.doesNotMatch(JSON.stringify(t.events), /mode=|page_view|user_id/);
  }
});

test("tracking failures do not block navigation and inputs do not leak query strings", () => {
  const t = trial({ blocked: true });
  t.trackNavigation("tool", "/screener?private=redacted");
  t.trackNavigation("tool", "/ticker/ABC");
  assert.equal(t.ga.length, 1);
  assert.doesNotMatch(JSON.stringify(t.ga), /redacted|ABC/);
});

test("old mixer URLs lead to Backtesting without a redirect loop", () => {
  assert.match(read("app/signal-mixer/page.tsx"), /permanentRedirect\("\/backtesting"\)/);
  assert.match(read("app/backtesting/page.tsx"), /"mixer"\) redirect\("\/backtesting"\)/);
  assert.doesNotMatch(read("app/backtesting/page.tsx"), /signal-mixer/);
  assert.doesNotMatch(read("lib/api.ts"), /runSignalMixer|getTickerValuation|updateStrategySubscription/);
});

test("old ticker links stay usable and direct visits do not count as selections", () => {
  const card = read("components/ticker/TickerContextCard.tsx");
  assert.match(card, /valuation: "financials", valuations: "financials"/);
  assert.match(card, /consensus: "overview", analysts: "overview"/);
  assert.match(card, /setAnalystsOpen\(hash === "consensus" \|\| hash === "analysts"\)/);
  assert.doesNotMatch(card.slice(card.indexOf("const selectLinkedTab"), card.indexOf("function selectTab")), /trackPanel\(/);
  assert.match(card, /pendingSelection.current !== panel \|\| !result/);
  assert.match(card, /if \(activeTab === tab && !analystsOpen\) return/);
});
