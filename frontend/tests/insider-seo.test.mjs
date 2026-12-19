import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import test from "node:test";
import { createRequire } from "node:module";
import { PassThrough } from "node:stream";
import ts from "typescript";
import React from "react";
import { renderToPipeableStream } from "react-dom/server";

const require = createRequire(import.meta.url);
const cik = "0001050047";
const slug = `john-bolduc-${cik}`;
const publicSummary = {
  reporting_cik: cik, insider_name: "BOLDUC JOHN", primary_symbol: "WHF", primary_company_name: "WhiteHorse Finance, Inc.",
  primary_role: "Director", role_contexts: [], lookback_days: 90, total_trades: 2, unique_tickers: 1,
  buy_count: 1, sell_count: 1, gross_buy_value: 100, gross_sell_value: 100, net_flow: 0,
  latest_filing_date: "2026-08-01", latest_transaction_date: "2026-07-30",
};
const trade = { symbol: "WHF", trade_type: "Purchase", filing_date: "2026-08-01", transaction_date: "2026-07-30" };

function harness({ summary = publicSummary, trades = [trade], failure, auth = false, env = "production", shortTimeout = false, timers = {}, cachePair = fn => fn, renderCache } = {}) {
  const calls = [];
  class ApiError extends Error { constructor(status) { super(`HTTP ${status}`); this.status = status; } }
  const api = {
    ApiError, PUBLIC_STALE_PAGE_REVALIDATE_SECONDS: 86400,
    getInsiderSummary: async (...args) => { calls.push(["summary", args]); if (failure) throw new ApiError(failure); return summary; },
    getInsiderTrades: async (...args) => { calls.push(["trades", args]); return { reporting_cik: cik, lookback_days: 90, total: trades.length, items: trades }; },
    getInsiderAlphaSummary: async () => undefined,
    getSeoSnapshot: async () => { throw new Error("Metadata must not trust a separate snapshot"); },
  };
  const modules = new Map();
  function load(file) {
    if (modules.has(file)) return modules.get(file);
    const exports = {}; modules.set(file, exports);
    const js = ts.transpileModule(fs.readFileSync(file, "utf8"), { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX } }).outputText;
    vm.runInNewContext(js, {
      exports, console, URL, URLSearchParams, Headers, setTimeout, clearTimeout, ...timers, process: { env: { VERCEL_ENV: env } },
      require(name) {
        if (name === "react" && renderCache) return { ...React, cache: renderCache };
        if (name === "@/lib/api") return api;
        if (name === "next/cache") return { unstable_cache: cachePair };
        if (name === "@/lib/serverTimeout" && shortTimeout) return { withServerTimeout: async () => { throw new Error("Interactive timeout"); } };
        if (name === "next/headers") return { headers: async () => new Headers() };
        if (name === "next/navigation") return { notFound: () => { throw new Error("NEXT_NOT_FOUND"); }, redirect: (url) => { throw new Error(`NEXT_REDIRECT:${url}`); } };
        if (name === "next/link") return { default: ({ children, href }) => React.createElement("a", { href }, children) };
        if (name === "@/lib/serverAuth") return {
          requestMayHavePageAuthState: () => auth,
          optionalPageAuthState: async () => ({ token: "PRIVATE_SESSION_SENTINEL", hasAuthHint: true, entitlementHint: "pro" }),
        };
        if (name === "@/lib/wikipediaHeadshot") return { resolveWikipediaHeadshot: async () => null };
        if (name.startsWith("@/components/")) return new Proxy({}, { get: (_, component) =>
          (props) => React.createElement("div", { "data-component": component }, JSON.stringify(props)),
        });
        if (name.startsWith("@/")) return load(`${name.slice(2)}.ts`);
        if (name.startsWith("./lib/")) return load(`${name.slice(2)}.ts`);
        if (name === "./tickerSeo" && file.startsWith("lib/")) return load("lib/tickerSeo.ts");
        return require(name);
      },
    });
    return exports;
  }
  return { load, calls, api };
}

const props = (searchParams = {}, routeSlug = slug) => ({ params: Promise.resolve({ slug: routeSlug }), searchParams: Promise.resolve(searchParams) });
async function html(element) {
  return new Promise((resolve, reject) => {
    const output = new PassThrough(); let text = "";
    output.on("data", (chunk) => { text += chunk; }); output.on("end", () => resolve(text));
    const stream = renderToPipeableStream(element, { onAllReady: () => stream.pipe(output), onError: reject });
  });
}
const canonical = `https://app.walnutmarkets.com/insider/${slug}`;

test("one signed-in render shares public reads without forwarding account state", async () => {
  // Model one server render. React cache keys distinguish true from false.
  const renderCache = fn => {
    const entries = new Map();
    return (...args) => {
      const key = JSON.stringify(args);
      if (!entries.has(key)) entries.set(key, fn(...args));
      return entries.get(key);
    };
  };
  for (const sp of [{}, { issuer: "whf", recent_trades_page: "2", lookback: "180" }]) {
    const { load, calls } = harness({ auth: true, renderCache });
    const page = load("app/insider/[slug]/page.tsx");
    const [meta, content] = await Promise.all([page.generateMetadata(props(sp)), page.default(props(sp))]);
    assert.equal(calls.filter(([kind]) => kind === "summary").length, 1);
    assert.equal(calls.filter(([kind]) => kind === "trades").length, 1);
    assert.doesNotMatch(JSON.stringify([calls, meta]) + await html(content), /PRIVATE_SESSION_SENTINEL/);
    assert.equal(meta.alternates.canonical, canonical);
  }
});

test("four cold public renders fit two backend slots and each resolves identity before trades", async () => {
  const { load, api } = harness();
  const profile = load("lib/insiderSeo.ts").loadPublicInsiderProfile;
  const seen = [];
  let active = 0, peak = 0;
  const serve = async (kind, id) => {
    seen.push([kind, id]);
    peak = Math.max(peak, ++active);
    try {
      if (active > 2) throw new api.ApiError(503);
      await new Promise(resolve => setImmediate(resolve));
      return kind === "summary" ? { ...publicSummary, reporting_cik: id } : { reporting_cik: id, lookback_days: 90, items: [trade] };
    } finally { active--; }
  };
  api.getInsiderSummary = id => serve("summary", id);
  api.getInsiderTrades = id => serve("trades", id);
  const ids = [cik, "0001050048", "0001050049", "0001050050"];
  const result = await Promise.all(ids.map(id => profile(id, 90, undefined, 0, true)));
  assert.deepEqual(seen.slice(0, 4), ids.map(id => ["summary", id]));
  assert.equal(peak, 2);
  result.forEach((row, i) => {
    assert.equal(row.status, "ready");
    assert.equal(row.trades.reporting_cik, ids[i]);
  });
});

test("public overlap waits for a bounded time, passes overflow to API once and releases slots on failure", async () => {
  const timers = new Set();
  const { load, api } = harness({ timers: {
    setTimeout(fn, delay) { assert.equal(delay, 2000); timers.add(fn); return fn; },
    clearTimeout(fn) { timers.delete(fn); },
  } });
  const profile = load("lib/insiderSeo.ts").loadPublicInsiderProfile;
  const started = [], reject = new Map();
  api.getInsiderSummary = id => new Promise((_, fail) => {
    started.push(id);
    reject.set(id, () => fail(new api.ApiError(503)));
  });
  const pending = ["a", "b", "c", "d", "e"].map(id => profile(id, 90, undefined, 0, true));
  assert.deepEqual(started, ["a", "b", "e"]);
  assert.equal(timers.size, 2);
  const [expire] = timers;
  timers.delete(expire);
  expire();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(started, ["a", "b", "e", "c"]);
  reject.get("a")();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(timers.size, 0);
  assert.deepEqual(started, ["a", "b", "e", "c", "d"]);
  for (const id of ["b", "c", "d", "e"]) reject.get(id)();
  for (const row of await Promise.all(pending)) assert.equal(row.retryable, true);
  assert.equal(started.length, 5);
});

test("public renders share only matching outstanding reads, including page-specific trades", async () => {
  const { load, calls } = harness();
  const profile = load("lib/insiderSeo.ts").loadPublicInsiderProfile;
  const read = (days = 90, issuer = "WHF", page = 0) => profile(cik, days, issuer, page, true);
  await Promise.all([...Array.from({ length: 12 }, () => read()), read(90, "WHF", 1), read(180), read(90, "XYZ")]);
  assert.equal(calls.filter(([kind]) => kind === "summary").length, 3);
  assert.equal(calls.filter(([kind]) => kind === "trades").length, 4);
  await read();
  assert.equal(calls.length, 9, "no results kept after settlement");
});

test("no-store reads stay parallel, isolated from public reads and from one another", async () => {
  const { load, calls } = harness();
  const profile = load("lib/insiderSeo.ts").loadPublicInsiderProfile;
  const results = [true, false, false].map(flag => profile(cik, 90, undefined, 0, flag));
  assert.deepEqual(calls.map(([kind]) => kind), ["summary", "summary", "trades", "summary", "trades"]);
  await Promise.all(results);
  assert.equal(calls.length, 6);
});

test("failed, mismatched or locked public identity never starts trades and errors are not cached", async () => {
  const { load, api, calls } = harness();
  const read = () => load("lib/insiderSeo.ts").loadPublicInsiderProfile(cik, 90, undefined, 0, true);
  const original = api.getInsiderSummary;
  for (const status of [503, 404]) {
    api.getInsiderSummary = async () => { throw new api.ApiError(status); };
    assert.equal((await read()).status, status === 503 ? "unavailable" : "missing");
  }
  for (const change of [{ reporting_cik: "0000000001" }, { locked: true }, { status: "unavailable" }]) {
    api.getInsiderSummary = async () => ({ ...publicSummary, ...change });
    assert.equal((await read()).status, "unavailable");
  }
  assert.equal(calls.length, 0);
  api.getInsiderSummary = original;
  const trades = api.getInsiderTrades;
  api.getInsiderTrades = async () => { throw new api.ApiError(503); };
  const partial = await read();
  assert.equal(partial.status, "ready");
  assert.equal(partial.trades, null);
  api.getInsiderTrades = trades;
  assert.equal((await read()).trades.items.length, 1);
});

test("public header reuses the first five trades only from the matching first page", async () => {
  for (const [page, expectedLimits] of [[0, [20]], [1, [20, 5]]]) {
    const { load, api } = harness({ summary: { ...publicSummary, primary_role: null } });
    const limits = [];
    api.getInsiderTrades = async (id, days, limit, issuer, opts) => {
      limits.push(limit);
      return { reporting_cik: id, lookback_days: days, page: opts.page ?? 0, items: [{ ...trade, role: "Director" }] };
    };
    await load("app/insider/[slug]/page.tsx").default(props({ recent_trades_page: String(page) }));
    assert.deepEqual(limits, expectedLimits);
  }
});

test("public identity reads are not discarded by the short interactive timeout", async () => {
  const { load } = harness({ shortTimeout: true });
  const metadata = await load("app/insider/[slug]/page.tsx").generateMetadata(props());
  assert.equal(metadata.robots.index, true);
  const interactive = await load("lib/insiderSeo.ts").loadPublicInsiderProfile(cik, 90, undefined, 0, false);
  assert.equal(interactive.retryable, true);
});

test("substantive clean insider metadata uses the resolved public profile and self canonical", async () => {
  const { load } = harness();
  const metadata = await load("app/insider/[slug]/page.tsx").generateMetadata(props());
  assert.equal(metadata.robots.index, true); assert.equal(metadata.robots.follow, true);
  assert.equal(metadata.alternates.canonical, canonical);
  assert.match(metadata.title, /John Bolduc Insider Trades & SEC Form 4 Activity/);
});

test("all insider query state is noindex with one clean canonical, including repeated and unknown parameters", async () => {
  const { load } = harness(); const page = load("app/insider/[slug]/page.tsx");
  for (const query of [{ lookback: "180", chart: "performance" }, { issuer: "WHF" }, { symbol: "WHF" }, { recent_trades_page: "2" }, { chart: ["stock", "performance"] }, { other_filter: "value" }]) {
    const meta = await page.generateMetadata(props(query));
    assert.equal(meta.robots.index, false); assert.equal(meta.robots.follow, true);
    assert.equal(meta.alternates.canonical, canonical);
  }
  assert.equal((await page.generateMetadata(props({ utm_source: "google" }))).robots.index, true);
});

test("thin, unresolved, mismatched and unavailable profiles cannot inherit indexability", async () => {
  for (const options of [
    { summary: { ...publicSummary, total_trades: 0, unique_tickers: 0, latest_filing_date: null, latest_transaction_date: null }, trades: [] },
    { summary: { ...publicSummary, insider_name: "Unknown Insider" } },
    { summary: { ...publicSummary, reporting_cik: "0000000001" } },
    { summary: { ...publicSummary, status: "loading" } },
  ]) {
    const metadata = await harness(options).load("app/insider/[slug]/page.tsx").generateMetadata(props());
    assert.equal(metadata.robots.index, false); assert.equal(metadata.robots.follow, true);
    assert.equal(metadata.alternates.canonical, canonical);
  }
});

test("invalid routes and genuine API 404s use missing handling while outages remain unavailable", async () => {
  await assert.rejects(harness({ failure: 503 }).load("app/insider/[slug]/page.tsx").generateMetadata(props()), /metadata temporarily unavailable/);
  await assert.rejects(harness().load("app/insider/[slug]/page.tsx").generateMetadata(props({}, "not-a-cik")), /NEXT_NOT_FOUND/);
  await assert.rejects(harness({ failure: 404 }).load("app/insider/[slug]/page.tsx").generateMetadata(props()), /NEXT_NOT_FOUND/);
  await assert.rejects(harness().load("app/insider/[slug]/page.tsx").default(props({}, "not-a-cik")), /NEXT_NOT_FOUND/);
  await assert.rejects(harness({ failure: 404 }).load("app/insider/[slug]/page.tsx").default(props()), /NEXT_NOT_FOUND/);
  const body = await html(await harness({ failure: 503 }).load("app/insider/[slug]/page.tsx").default(props()));
  assert.match(body, /Insider profile unavailable/);
  assert.doesNotMatch(body, /John Bolduc|Verified|total_trades|initialAlphaSummary/);
});

test("canonical alias redirects retain the CIK and every query value without injecting chart state", async () => {
  const page = harness().load("app/insider/[slug]/page.tsx");
  await assert.rejects(page.default(props({ lookback: "180", chart: "performance" }, `bolduc-john-${cik}`)),
    new RegExp(`NEXT_REDIRECT:/insider/${slug}\\?lookback=180&chart=performance`));
  await assert.rejects(page.default(props({}, cik)), new RegExp(`NEXT_REDIRECT:/insider/${slug}$`));
});

test("anonymous and authenticated profile HTML contain public data without session or private context", async () => {
  for (const auth of [false, true]) {
    const { load, calls } = harness({ auth });
    const body = await html(await load("app/insider/[slug]/page.tsx").default(props()));
    assert.match(body.replace(/<!--[\s\S]*?-->/g, ""), /John Bolduc Insider Activity/); assert.match(body, /WHF/);
    assert.doesNotMatch(body, /PRIVATE_SESSION_SENTINEL|entitlementHint|authToken/);
    for (const [kind, args] of calls) {
      const options = args[kind === "summary" ? 3 : 4];
      assert.equal(options.authToken, undefined); assert.equal(options.headers, undefined);
      assert.equal(options.stalePageCache, false, "default profile cache owns both public reads, interactive reads remain uncached");
    }
  }
  const locked = harness({ summary: { ...publicSummary, locked: true, private_context: "PRIVATE_GATED_SENTINEL" } });
  const body = await html(await locked.load("app/insider/[slug]/page.tsx").default(props()));
  assert.match(body, /Insider profile unavailable/);
  assert.doesNotMatch(body, /PRIVATE_GATED_SENTINEL|initialSummary/);
});

test("production allows insider crawl including parameters; preview robots remain blocked", async () => {
  const { NextRequest } = require("next/server");
  const request = (path) => new NextRequest(`https://app.walnutmarkets.com${path}`, { headers: { host: "app.walnutmarkets.com", "user-agent": "Googlebot" } });
  const middleware = harness().load("middleware.ts").middleware;
  const body = await (await middleware(request("/robots.txt"))).text();
  assert.match(body, /Allow: \//); assert.doesNotMatch(body, /Disallow:.*insider|Disallow:.*\?/);
  assert.equal((await middleware(request(`/insider/${slug}`))).headers.get("x-robots-tag"), null);
  assert.equal((await middleware(request(`/insider/${slug}?lookback=180&chart=performance`))).headers.get("x-robots-tag"), "noindex, follow");
  const preview = await harness({ env: "preview" }).load("middleware.ts").middleware(request("/robots.txt"));
  assert.equal(await preview.text(), "User-agent: *\nDisallow: /\n");
});

test("insider sitemap filters thin, malformed and duplicate candidates and reconstructs identity-safe paths", () => {
  const { insiderSitemapPages } = harness().load("lib/insiderSeo.ts");
  const candidate = { indexable: true, entity_type: "insider", entity_key: cik, canonical_path: "/insider/wrong-0000000001?chart=x", data_as_of: "2026-08-01", payload: { reporting_cik: cik, insider_name: "BOLDUC JOHN", recent_activity: [{ ...trade, transaction_type: "P" }] } };
  const pages = insiderSitemapPages([candidate, candidate, { ...candidate, indexable: false }, { ...candidate, payload: { ...candidate.payload, recent_activity: [null] } }, { ...candidate, payload: { ...candidate.payload, locked: true } }, { ...candidate, payload: { ...candidate.payload, recent_activity: [] } }, { ...candidate, payload: { ...candidate.payload, reporting_cik: "0000000001" } }]);
  assert.equal(pages.length, 1); assert.equal(pages[0].path, `/insider/${slug}`);
});

test("default public refresh owns both uncached reads and persists only a complete pair", async () => {
  const stored = new Map();
  const { api, load, calls } = harness({
    cachePair(fn, keys, options) {
      assert.equal(keys.length, 1);
      assert.equal(options.revalidate, 86400);
      return async (...args) => {
        assert.deepEqual(args, [cik]);
        if (!stored.has(cik)) stored.set(cik, await fn(...args));
        return stored.get(cik);
      };
    },
  });
  const profile = load("lib/insiderSeo.ts").loadPublicInsiderProfile;
  const read = () => profile(cik, 90, undefined, 0, true);
  const trades = api.getInsiderTrades;
  api.getInsiderTrades = async () => { throw new api.ApiError(503); };
  const partial = await read();
  assert.equal(partial.summary.reporting_cik, cik);
  assert.equal(partial.trades, null);
  assert.equal(stored.size, 0);
  api.getInsiderTrades = trades;
  const valid = await read();
  assert.equal(stored.size, 1);
  assert.equal(await read(), valid);
  assert.deepEqual(calls.map(([kind, args]) => [kind, args.at(-1).stalePageCache]),
    [["summary", false], ["summary", false], ["trades", false]]);
  await profile(cik, 90, undefined, 0, false);
  await profile(cik, 90, "WHF", 0, true);
  await profile(cik, 180, undefined, 0, true);
  await profile(cik, 90, undefined, 1, true);
  assert.deepEqual(calls.slice(3).map(([, args]) => args.at(-1).stalePageCache),
    [false, false, true, true, true, true, true, true]);
});

test("a stale public pair refresh waits for summary and preserves the last good pair on failure", async () => {
  let refresh, stored;
  const { load, api } = harness({ cachePair: fn => async (...args) => {
    if (!stored) return stored = await fn(...args);
    refresh = fn(...args).then(next => stored = next, () => undefined);
    return stored;
  } });
  const read = () => load("lib/insiderSeo.ts").loadPublicInsiderProfile(cik, 90, undefined, 0, true);
  const previous = await read();
  let resolveSummary;
  const starts = [];
  api.getInsiderSummary = () => new Promise(resolve => { starts.push("summary"); resolveSummary = resolve; });
  api.getInsiderTrades = async () => { starts.push("trades"); throw new api.ApiError(503); };
  assert.equal(await read(), previous);
  assert.deepEqual(starts, ["summary"]);
  resolveSummary(publicSummary);
  await refresh;
  assert.deepEqual(starts, ["summary", "trades"]);
  assert.equal(stored, previous);
});

test("public cache ignores incomplete and mismatched results", async () => {
  let persisted = 0;
  const { load, api } = harness({ cachePair: fn => async (...args) => {
    const result = await fn(...args);
    persisted++;
    return result;
  } });
  const read = () => load("lib/insiderSeo.ts").loadPublicInsiderProfile(cik, 90, undefined, 0, true);
  for (const override of [{ reporting_cik: "0001050048" }, { lookback_days: 30 }, { page: 1 }, { items: null }]) {
    api.getInsiderTrades = async () => ({ reporting_cik: cik, lookback_days: 90, page: 0, items: [trade], ...override });
    assert.equal((await read()).trades, null);
  }
  api.getInsiderSummary = async () => { throw new api.ApiError(404); };
  assert.equal((await read()).status, "missing");
  assert.equal(persisted, 0);
});
