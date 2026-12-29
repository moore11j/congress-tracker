import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import test from "node:test";
import ts from "typescript";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
function load(file, env = { ...process.env, VERCEL_ENV: "production" }) {
  const exports = {};
  const source = fs.readFileSync(file, "utf8");
  const js = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 } }).outputText;
  vm.runInNewContext(js, { exports, process: { env }, URL, URLSearchParams, Headers, Response, console, require: (name) => {
    if (name.startsWith("@/")) return load(`${name.slice(2)}.ts`, env);
    if (name.startsWith("./")) return load(path.join(path.dirname(file), `${name}.ts`), env);
    return require(name);
  } });
  return exports;
}
const seo = load("lib/tickerSeo.ts");
const content = load("lib/homepageContent.ts").homepageContent;

test("public homepage uses the filing-specific title without changing default titles", () => {
  assert.equal(content.hero.title, "Know What You’re Buying.");
  assert.equal(content.metadata.title, "Walnut Markets — Stock Research from SEC Filings, Insider Trades & 13F Holdings");
  const { walnutMarketingMetadata: home, WALNUT_MARKETING_TITLE } = load("lib/marketingMetadata.ts");
  assert.equal(home.title, content.metadata.title);
  assert.equal(home.openGraph.title, home.title);
  assert.equal(home.twitter.title, home.title);
  assert.equal(WALNUT_MARKETING_TITLE, "Stock Analysis & Research Tools | Walnut Markets");
  assert.equal(home.robots.index, true);
  assert.equal(new URL(home.alternates.canonical).href, "https://walnutmarkets.com/");
  assert.ok(content.metadata.description.length <= 165);
  assert.match(content.hero.description, /insider trades and institutional holdings agree or conflict/);
  assert.match(content.hero.description, /financials, price trends/);
});

test("ticker fallback rejects unavailable, mismatched and undated public snapshots", () => {
  const snapshot = {
    entity_type: "ticker", indexable: true,
    data_as_of: "2026-09-01T00:00:00Z",
    payload: { symbol: "AAPL", company_name: "Apple Inc.", sections: [{ heading: "Public data", body: "Test fixture" }] },
  };
  assert.equal(seo.usablePublicTickerSnapshot(snapshot, "AAPL"), true);
  for (const invalid of [null, { ...snapshot, indexable: false }, { ...snapshot, data_as_of: null }, { ...snapshot, data_as_of: "invalid" }, { ...snapshot, payload: { ...snapshot.payload, sections: [] } }]) {
    assert.equal(seo.usablePublicTickerSnapshot(invalid, "AAPL"), false);
  }
  assert.equal(seo.usablePublicTickerSnapshot(snapshot, "MSFT"), false);
  assert.equal(seo.hasResolvedTickerProfile({ ticker: { symbol: "AAPL", identity_status: "loading" } }), false);
  assert.equal(seo.hasResolvedTickerProfile(null), false);
});

test("ticker metadata distinguishes companies and avoids unavailable dataset claims in snapshot mode", () => {
  assert.match(seo.tickerSeoDescription("AAPL", "Apple Inc."), /Apple Inc\. \(AAPL\)/);
  assert.notEqual(seo.tickerSeoTitle("AAPL"), seo.tickerSeoTitle("MSFT"));
  assert.match(seo.tickerSeoDescription("AAPL", "Apple Inc.", true), /temporarily unavailable/);
  assert.doesNotMatch(seo.tickerSeoDescription("AAPL", "Apple Inc.", true), /fundamentals|technicals|institutional holdings/);
});

test("robots and redirects preserve production indexing while excluding previews", async () => {
  const { middleware } = load("middleware.ts");
  const { NextRequest } = require("next/server");
  const request = (host, path) => new NextRequest(`https://${host}${path}`, { headers: { host } });
  const robots = await middleware(request("walnutmarkets.com", "/robots.txt"));
  assert.match(await robots.text(), /Allow: \/\n/);
  const preview = await middleware(request("walnut-preview.vercel.app", "/robots.txt"));
  assert.equal(await preview.text(), "User-agent: *\nDisallow: /\n");
  const local = await middleware(request("localhost", "/landing"));
  assert.equal(local.headers.get("x-robots-tag"), "noindex, nofollow");
  const homepage = await middleware(request("walnutmarkets.com", "/"));
  assert.equal(homepage.headers.get("x-robots-tag"), null);
  const previewMiddleware = load("middleware.ts", { VERCEL_ENV: "preview" }).middleware;
  const previewDeployment = await previewMiddleware(request("walnutmarkets.com", "/robots.txt"));
  assert.equal(await previewDeployment.text(), "User-agent: *\nDisallow: /\n");
  assert.equal(previewDeployment.headers.get("x-robots-tag"), "noindex, nofollow");
  const alias = await middleware(request("walnutmarkets.com", "/landing?utm_source=test"));
  assert.equal(alias.status, 308);
  assert.equal(alias.headers.get("location"), "https://walnutmarkets.com/?utm_source=test");
  const sitemap = fs.readFileSync("public/sitemap.xml", "utf8");
  assert.match(sitemap, /<loc>https:\/\/app\.walnutmarkets\.com\/leaderboards<\/loc>/);
  assert.doesNotMatch(sitemap, /<loc>[^<]*\/(watchlists|screener|monitoring)<\/loc>/);
});


test("reserved ticker placeholders stop before any public API call", async () => {
  // The harness has no fetch implementation. No lookup may run here.
  const { middleware } = load("middleware.ts");
  const { NextRequest } = require("next/server");
  const host = "app.walnutmarkets.com";
  for (const symbol of ["NONE", "None", "null", "UNKNOWN", "symbol", "NotAvailable"]) {
    const response = await middleware(new NextRequest(`https://${host}/ticker/${symbol}?side=all`, {
      headers: { host, "user-agent": "Walnut public page check" },
    }));
    assert.equal(response.status, 404);
    assert.match(response.headers.get("cache-control"), /no-store/);
    assert.match(response.headers.get("x-robots-tag"), /noindex/);
    assert.match(await response.text(), /No verified stock profile/);
  }
  for (const symbol of ["NONEA", "NA", "BRK-B"]) {
    const response = await middleware(new NextRequest(`https://${host}/ticker/${symbol}`, {
      headers: { host, "user-agent": "Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 Chrome/145.0.0.0 Safari/537.36" },
    }));
    assert.notEqual(response.status, 404);
  }
});

test("retired Reddit campaign sends bookmarks to the public home with only campaign parameters", async () => {
  const { middleware } = load("middleware.ts");
  const { NextRequest } = require("next/server");
  for (const host of ["walnutmarkets.com", "app.walnutmarkets.com", "www.walnutmarkets.com"]) {
    for (const path of ["/reddit/stock-research", "/reddit/stock-research/"]) {
      const query = "?utm_source=reddit&utm_campaign=old%20ad&return_to=https://example.org&token=unwanted";
      const response = await middleware(new NextRequest(`https://${host}${path}${query}`, { headers: { host } }));
      assert.equal(response.status, 308);
      assert.equal(response.headers.get("location"), "https://walnutmarkets.com/?utm_source=reddit&utm_campaign=old+ad");
    }
  }
});
