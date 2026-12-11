import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import ts from "typescript";
import { createSerialRequestQueue } from "../lib/serialRequestQueue.ts";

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
  const context = vm.createContext({ AbortController, createSerialRequestQueue,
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
  assert.deepEqual(h.calls.map(c => c[0]), ["summary", "trades", "alpha", "trades", "chart"]);
  assert.deepEqual(h.calls[1].slice(2, 5), [90, 20, "TEST.A"]);
  assert.equal(h.calls[1].at(-1).page, 2);
  assert.equal(h.calls[2].at(-1).lookback_days, 365);
  assert.equal(h.calls[2].at(-1).issuer, "TEST.A");
  assert.deepEqual(h.calls[3].slice(2, 5), [365, 200, "TEST.A"]);
  assert.equal(h.calls[4].at(-1).symbol, "TEST.A");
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
