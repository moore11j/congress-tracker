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
test("registration links the terms and privacy notice separately from an optional marketing choice", async () => {
  for (const notice of [null, { label: "Offers", details: "Example notice", version: "test" }]) {
    const h = harness("/", notice);
    await h.mount();
    const nodes = h.render();
    const disclosure = nodes.find(n => n.type === "p" && Array.isArray(n.props.children)
      && n.props.children.includes("Marketing emails are optional."));
    assert.ok(disclosure);
    assert.deepEqual(Array.from(disclosure.props.children).filter(child => child?.props?.href)
      .map(child => child.props.href), ["/terms", "/privacy"]);
    assert.equal(nodes.filter(n => n.props?.type === "checkbox").length, notice ? 1 : 0);
    assert.equal(h.calls.length, 0);
  }
  const modules = {
    "@/components/landing/LegalPageShell": load("components/landing/LegalPageShell.tsx", {}),
    "@/lib/marketingMetadata": {appPageMetadata: () => ({})},
    "@/components/CookieSettingsButton": {CookieSettingsButton: () => null},
  };
  for (const page of ["terms", "privacy"]) {
    const html = renderToStaticMarkup(await load("app/" + page + "/page.tsx", modules).default());
    assert.match(html, /existing business relationship/);
    assert.match(html, /stop marketing emails at any time in Account Settings/);
    if (page === "terms") assert.match(html, /Accepting these Terms.*does not opt you in/);
  }
});

test("a member can decline relationship-based marketing without previously opting in", async () => {
  let cursor = 0;
  const state = [], effects = [], saves = [];
  const preference = {account_id: 2, verified: true, opted_in: false, notice: null, revision: 0, can_opt_out: true};
  const { MarketingEmailPreference } = load("components/auth/MarketingEmailPreference.tsx", {
    react: {
      useState(initial) {
        const i = cursor++;
        if (!(i in state)) state[i] = initial;
        return [state[i], value => { state[i] = value; }];
      },
      useEffect(fn) { effects.push(fn); },
    },
    "@/lib/api": {
      getMarketingPreference: async () => preference,
      saveMarketingPreference: async (current, enabled) => {
        saves.push([current.account_id, enabled]);
        return {...current, can_opt_out: false, revision: 1};
      },
    },
  });
  const render = () => { cursor = 0; return MarketingEmailPreference(); };
  assert.equal(render(), null);
  effects[0]();
  await new Promise(resolve => setImmediate(resolve));
  const panel = render();
  assert.doesNotMatch(renderToStaticMarkup(panel), /checkbox/);
  const button = panel.props.children.find(child => child?.type === "div").props.children.find(child => child?.type === "button");
  assert.equal(button.props.children, "Do not send me marketing emails");
  button.props.onClick();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(saves, [[2, false]]);
  const html = renderToStaticMarkup(render());
  assert.match(html, /unsubscribed from marketing emails/);
  assert.doesNotMatch(html, /<button/);
});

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
