import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import ts from "typescript";
import { insiderPanelQueue } from "../lib/serialRequestQueue.ts";
import { INSIDER_PERFORMANCE_DAYS } from "../lib/insider.ts";

// Execute the component's actual hook/effect code without rendering child charts.
// Browser layout, authentication transport and real-source acceptance remain separate.
const source = readFileSync("components/insider/InsiderAnalyticsClient.tsx", "utf8");
const ast = ts.createSourceFile("client.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
const names = new Set(["RECENT_TRADES_PAGE_SIZE", "ACTIVITY_TREND_LOOKBACK_DAYS", "TREND_TRADES_LIMIT", "DEFAULT_PERFORMANCE_LOOKBACK"]);
const definitions = ast.statements.filter(node =>
  ts.isVariableStatement(node) && node.declarationList.declarations.some(d => names.has(d.name.getText(ast))) ||
  ts.isFunctionDeclaration(node) && ["fallbackInsiderAlphaSummary", "fallbackInsiderTrades"].includes(node.name?.text)
).map(node => node.getText(ast));
const component = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === "InsiderAnalyticsClient");
assert.ok(component);
const prefix = component.getText(ast).split("  const recentTradesLimit");
assert.equal(prefix.length, 2);
const code = ts.transpileModule([...definitions, prefix[0].replace(/^export /, "") + "return null; }"].join("\n"), {
  compilerOptions: { target: ts.ScriptTarget.ES2022 },
}).outputText;
const tick = () => new Promise(resolve => setImmediate(resolve));

function mount() {
  const effects = [], states = [], calls = [], pending = [];
  const request = (...args) => {
    calls.push(args);
    return new Promise((resolve, reject) => pending.push({resolve, reject}));
  };
  const context = vm.createContext({ AbortController, insiderPanelQueue, INSIDER_PERFORMANCE_DAYS,
    useState: initial => {
      const index = states.length; states.push(typeof initial === "function" ? initial() : initial);
      return [states[index], value => { states[index] = value; }];
    },
    useEffect: fn => effects.push(fn),
    getInsiderSummary: (...args) => request("summary", ...args),
    getInsiderTrades: (...args) => request("trades", ...args),
    getInsiderAlphaSummary: (...args) => request("alpha", ...args),
    getInsiderStockChart: (...args) => request("chart", ...args),
  });
  vm.runInContext(code, context);
  context.InsiderAnalyticsClient({ reportingCik: "0001480981", lookback: "90", lookbackDays: 90,
    issuer: "TEST.A", stockSymbol: "TEST.A", recentTradesPage: 2, summary: {} });
  assert.equal(effects.length, 5);
  const cleanup = effects.map(fn => fn());
  return { calls, pending, states, cleanup };
}

test("remount waits for the previous chart and cancels an intermediate profile", async t => {
  globalThis.document = {};
  t.after(() => { delete globalThis.document; });
  const old = mount();
  await tick();
  assert.equal(old.calls[0][0], "chart");
  old.cleanup.forEach(fn => fn());
  const skipped = mount();
  skipped.cleanup.forEach(fn => fn());
  const next = mount();
  await tick();
  assert.equal(next.calls.length, 0);
  old.pending[0].resolve({ obsolete: true });
  await tick();
  assert.equal(skipped.calls.length, 0);
  assert.equal(next.calls.length, 1);
  assert.equal(next.calls[0][0], "chart");
  assert.equal(old.states.some(v => v?.obsolete), false);
  assert.equal(next.states.some(v => v?.obsolete), false);
  next.cleanup.forEach(fn => fn());
  next.pending[0].resolve({});
  await tick();
});

test("server renders and different documents have independent queues", t => {
  assert.notEqual(insiderPanelQueue(), insiderPanelQueue());
  globalThis.document = {};
  t.after(() => { delete globalThis.document; });
  const first = insiderPanelQueue();
  assert.equal(first, insiderPanelQueue());
  globalThis.document = {};
  assert.notEqual(first, insiderPanelQueue());
});

test("SSR only fetches the alpha seed the performance panel can use", async () => {
  const page = readFileSync("app/insider/[slug]/page.tsx", "utf8");
  const seed = page.slice(page.indexOf("const initialAlphaSummary ="), page.indexOf("const initialTrades ="));
  const calls = [];
  for (const lookbackDays of [30, 90, 180, 365, 1095]) {
    const result = await vm.runInNewContext("(async () => { " + seed + " return initialAlphaSummary; })()", {
      INSIDER_PERFORMANCE_DAYS, lookbackDays, normalizedIssuer: "TEST", reportingCik: "1", publicStalePageCache: false,
      getInsiderAlphaSummary: async (_, opts) => { calls.push(opts.lookback_days); return opts.lookback_days; },
    });
    assert.equal(result, lookbackDays === 365 ? 365 : undefined);
  }
  assert.deepEqual(calls, [365]);
});

test("actual insider effects preserve panel scope while serializing all five API calls", async () => {
  const h = mount();
  for (let i = 0; i < 5; i++) {
    await tick(); assert.equal(h.calls.length, i + 1);
    assert.equal(h.calls[i][1], "0001480981");
    const options = h.calls[i].at(-1);
    assert.ok(options.signal instanceof AbortSignal); assert.equal(options.signal.aborted, false);
    h.pending[i].resolve({ marker: i });
  }
  await tick();
  assert.deepEqual(h.calls.map(c => c[0]), ["chart", "summary", "trades", "alpha", "trades"]);
  assert.equal(h.calls[0].at(-1).symbol, "TEST.A");
  assert.equal(h.calls[0].at(-1).lookback_days, 365);
  assert.equal(h.calls[0].at(-1).source, "InsiderStockChart");
  assert.deepEqual(h.calls[2].slice(2, 5), [90, 20, "TEST.A"]);
  assert.equal(h.calls[2].at(-1).page, 2);
  assert.equal(h.calls[3].at(-1).lookback_days, 365);
  assert.equal(h.calls[3].at(-1).issuer, "TEST.A");
  assert.deepEqual(h.calls[4].slice(2, 5), [365, 200, "TEST.A"]);
  h.cleanup.forEach(fn => fn());
});

test("component cleanup cancels queued panels and ignores the obsolete active result", async () => {
  const h = mount(); await tick(); assert.equal(h.calls.length, 1);
  h.cleanup.forEach(fn => fn());
  assert.equal(h.calls[0].at(-1).signal.aborted, false); // Server work must settle before releasing the lane.
  h.pending[0].resolve({ obsolete: true }); await tick(); await tick();
  assert.equal(h.calls.length, 1);
  assert.equal(h.states.some(value => value?.obsolete), false);
});

test("one rejected panel does not prevent later component effects from completing", async () => {
  const h = mount(); await tick(); h.pending[0].reject(new Error("synthetic unavailable"));
  for (let i = 1; i < 5; i++) {
    await tick(); assert.equal(h.calls.length, i + 1); h.pending[i].resolve({ marker: i });
  }
  await tick(); assert.equal(h.calls.length, 5); h.cleanup.forEach(fn => fn());
});

test("the chart populates while the first non-chart request is still pending", async () => {
  const h = mount();
  await tick();
  assert.deepEqual(h.calls.map(c => c[0]), ["chart"]);
  const payload = { symbol: "TEST.A", points: [{ close: 123 }] };
  h.pending[0].resolve(payload);
  await tick();
  assert.equal(h.states.includes(payload), true);
  assert.deepEqual(h.calls.map(c => c[0]), ["chart", "summary"]);
  h.cleanup.forEach(fn => fn());
  h.pending[1].resolve({});
  await tick();
  assert.equal(h.calls.length, 2);
});

test("an active trend request still gates the next profile chart", async t => {
  globalThis.document = {};
  t.after(() => { delete globalThis.document; });
  const old = mount();
  for (let i = 0; i < 4; i++) { await tick(); old.pending[i].resolve({}); }
  await tick();
  assert.equal(old.calls[4].at(-1).source, "InsiderActivityTrend");
  old.cleanup.forEach(fn => fn());
  const next = mount();
  await tick();
  assert.equal(next.calls.length, 0);
  old.pending[4].resolve({ obsolete: true });
  await tick();
  assert.equal(next.calls[0][0], "chart");
  assert.equal(old.states.some(v => v?.obsolete), false);
  next.cleanup.forEach(fn => fn());
  next.pending[0].resolve({});
  await tick();
});
