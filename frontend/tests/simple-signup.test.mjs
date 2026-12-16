import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import test from "node:test";
import { createRequire } from "node:module";
import ts from "typescript";

const require = createRequire(import.meta.url);
function load(file, modules, globals = {}) {
  const exports = {};
  const js = ts.transpileModule(fs.readFileSync(file, "utf8"), { compilerOptions: { module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX } }).outputText;
  vm.runInNewContext(js, { exports, URL, URLSearchParams, require: name => modules[name] ?? require(name), ...globals });
  return exports;
}
const paths = load("lib/returnPaths.ts", {});
const authRecovery = load("lib/authRecovery.ts", { "./returnPaths": paths }, { setTimeout, clearTimeout });
function harness(returnTo, notice = null) {
  const effects = [];
  let cursor = 0;
  const states = [], calls = [], navigation = [], events = [];
  const react = {
    useState(initial) { const i = cursor++; if (!(i in states)) states[i] = initial; return [states[i], value => { states[i] = typeof value === "function" ? value(states[i]) : value; }]; },
    useMemo: fn => fn(), useRef: value => ({ current: value }), useEffect(fn) { effects.push(fn); },
  };
  const { LoginRegisterPanel } = load("components/auth/LoginRegisterPanel.tsx", {
    react, "next/link": { default: () => null },
    "next/navigation": { useRouter: () => ({ replace: path => navigation.push(path), refresh() {} }), useSearchParams: () => new URLSearchParams("mode=register") },
    "@/lib/api": { getMarketingNotice: async () => ({ notice }), getMe: async () => ({ user: null }), ApiError: class extends Error {}, register: async body => { calls.push(body); return {}; }, verifyAuthenticatedSession: async () => ({}), recordProductEvent() {}, getGoogleAuthUrl: async (path, marketingNotice) => { calls.push({ google: path, marketingNotice }); return { authorization_url: "https://example.com/oauth" }; } },
    "@/lib/returnPaths": paths, "@/lib/campaignAttribution": { campaignParamKeys: [] },
    "@/lib/authRecovery": authRecovery,
    "@/lib/productAnalytics": { trackEvent: name => events.push(name) },
  }, { window: { location: { origin: "https://app.walnutmarkets.com" } }, document: { referrer: "" } });
  const nodes = tree => tree == null || typeof tree !== "object" ? [] : Array.isArray(tree) ? tree.flatMap(nodes) : [tree, ...nodes(tree.props?.children)];
  const render = () => { cursor = 0; return nodes(LoginRegisterPanel({ returnTo })); };
  const set = (predicate, value) => render().find(predicate).props.onChange({ target: { value } });
  const mount = async () => {
    render();
    for (const effect of effects.splice(0)) effect();
    await new Promise(resolve => setImmediate(resolve));
  };
  return { render, mount, set, calls, navigation, events };
}

test("only affirmative registration includes the exact marketing notice for password or Google", async () => {
  const notice = { version: "a".repeat(64), label: "Optional offers", details: "Test notice" };
  for (const google of [true, false]) {
    for (const choice of [true, false]) {
      const h = harness("/pricing", notice);
      await h.mount();
      const box = h.render().find(n => n.props?.type === "checkbox");
      assert.equal(box.props.checked, false);
      assert.ok(h.render().some(n => n.props?.children === notice.details));
      if (choice) box.props.onChange({ target: { checked: true } });
      if (google) {
        await h.render().find(n => n.type === "button" && Array.isArray(n.props.children) && n.props.children.includes("Continue with Google")).props.onClick();
        assert.equal(h.calls[0].marketingNotice, choice ? notice.version : undefined);
      } else {
        h.set(n => n.props?.autoComplete === "email", "reader@example.com");
        h.set(n => n.props?.autoComplete === "new-password", "Password123!");
        await h.render().find(n => n.type === "form").props.onSubmit({ preventDefault() {} });
        assert.equal(h.calls[0].marketing_notice, choice ? notice.version : undefined);
      }
    }
  }
  const off = harness();
  await off.mount();
  assert.ok(!off.render().some(n => n.props?.type === "checkbox"));
});

test("registration sends only email/password and opens the stock starting page", async () => {
  const h = harness();
  const fields = h.render().filter(n => n.type === "input" && n.props.autoComplete);
  assert.deepEqual(fields.map(n => n.props.autoComplete), ["email", "new-password"]);
  h.set(n => n.props?.autoComplete === "email", " reader@example.com ");
  h.set(n => n.props?.autoComplete === "new-password", "Password123!");
  h.render().find(n => n.type === "button" && n.props.children === "Show password").props.onClick();
  assert.equal(h.render().find(n => n.props?.autoComplete === "new-password").props.type, "text");
  await h.render().find(n => n.type === "form").props.onSubmit({ preventDefault() {} });
  assert.deepEqual(JSON.parse(JSON.stringify(h.calls)), [{ email: "reader@example.com", password: "Password123!" }]);
  assert.deepEqual(h.navigation, ["/welcome"]);
  assert.ok(h.events.includes("signup_submitted"));
});

test("validation blocks submission and both auth methods preserve ticker follow intent", async () => {
  const returnTo = "/ticker/NVDA?follow=1&utm_source=reddit";
  const h = harness(returnTo);
  await h.render().find(n => n.type === "form").props.onSubmit({ preventDefault() {} });
  assert.equal(h.calls.length, 0);
  assert.ok(h.events.includes("signup_validation_failed"));
  h.set(n => n.props?.autoComplete === "email", "reader@example.com");
  h.set(n => n.props?.autoComplete === "new-password", "Password123!");
  await h.render().find(n => n.type === "form").props.onSubmit({ preventDefault() {} });
  assert.deepEqual(h.navigation, [`/welcome?return_to=${encodeURIComponent(returnTo)}`]);
  const google = harness(returnTo);
  await google.render().find(n => n.type === "button" && Array.isArray(n.props.children) && n.props.children.includes("Continue with Google")).props.onClick();
  assert.equal(google.calls[0].google, `/welcome?return_to=${encodeURIComponent(returnTo)}`);
});

const { default: WelcomePage } = load("app/welcome/page.tsx", {
  "next/link": { default: "a" },
  "@/components/auth/TopIdeasOptIn": { TopIdeasOptIn: () => null },
  "@/lib/returnPaths": paths,
});
const { renderToStaticMarkup } = require("react-dom/server");
test("welcome resumes the selected stock and preserves follow, attribution and tab intent", async () => {
  for (const ticker of ["NVDA", "BRK.B", "BRK-B"]) {
    const target = `/ticker/${ticker}?follow=1&utm_source=reddit#research`;
    const html = renderToStaticMarkup(await WelcomePage({searchParams: Promise.resolve({return_to: target})}));
    assert.ok(html.includes(`Continue to ${ticker}`));
    assert.ok(html.includes(`href="/ticker/${ticker}?follow=1&amp;utm_source=reddit#research"`));
    assert.match(html, /finish saving it to your watchlist/);
    assert.match(html, /Watchlist emails may be sent when enabled/);
    assert.match(html, /<details[^>]*><summary[^>]*>Research a different stock/);
    assert.doesNotMatch(html, /<details[^>]* open/);
  }
});
test("welcome retains discovery and rejects external return destinations", async () => {
  for (const target of [undefined, "//evil.example/ticker/NVDA", "/\\evil.example/ticker/NVDA", "https://evil.example/ticker/NVDA"]) {
    const html = renderToStaticMarkup(await WelcomePage({searchParams: Promise.resolve({return_to: target})}));
    assert.match(html, /Which stock are you considering/);
    assert.match(html, /Find a stock/);
    assert.doesNotMatch(html, /evil.example/);
  }
  const html = renderToStaticMarkup(await WelcomePage({searchParams: Promise.resolve({return_to: "/ticker/ANET#financials"})}));
  assert.match(html, /use Follow to save ANET/);
  assert.doesNotMatch(html, /finish saving/);
});
