import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";

const root = process.cwd();
const read = (relativePath) => fs.readFileSync(path.join(root, relativePath), "utf8");

const page = read("app/ticker/[symbol]/page.tsx");
const card = read("components/ticker/TickerContextCard.tsx");
const api = read("lib/api.ts");
const decisionTrend = read("components/ticker/DecisionTrendChart.tsx");
const decisionPanels = read("components/ticker/TickerDecisionPanels.tsx");

test("ticker overview renders the approved decision layer structure", () => {
  assert.match(api, /export type TickerDecisionLayer/);
  assert.match(api, /decision_layer\?: TickerDecisionLayer \| null/);
  assert.match(page, /decisionLayer=\{contextBundle\?\.decision_layer \?\? null\}/);
  assert.match(page, /30-DAY CONFIRMATION/);
  assert.match(page, /TickerDecisionPanels layer=\{layer\}/);
  assert.match(decisionPanels, /WHAT CHANGED \(30D\)/);
  assert.match(decisionPanels, /CATALYSTS/);
  assert.match(decisionPanels, /RISKS/);
  assert.match(decisionPanels, /WHAT TO WATCH NEXT/);
  assert.match(decisionTrend, /Score history unavailable/);
});

test("ticker confirmation trend is animated and supports direct inspection", () => {
  assert.match(decisionTrend, /linearGradient/);
  assert.match(decisionTrend, /requestAnimationFrame/);
  assert.match(decisionTrend, /onPointerMove/);
  assert.match(decisionTrend, /onPointerDown/);
  assert.match(decisionTrend, /ArrowLeft/);
  assert.match(decisionTrend, /touchAction: "pan-y"/);
  assert.match(decisionTrend, /createPortal/);
  assert.match(decisionTrend, /z-\[9999\]/);
});

test("ticker overview keeps one confirmation score and removes old watch sentence", () => {
  assert.match(page, /<span className="text-2xl text-slate-500">\/ 100<\/span>/);
  assert.doesNotMatch(page, /Signal conviction is reinforcing this move\./);
});

test("ticker overview does not label neutral scores as exceptional neutral", () => {
  assert.match(page, /function confirmationSignalLabel/);
  assert.match(page, /return confirmationLabel\(score, direction, band\)/);
  assert.doesNotMatch(page, /\$\{capitalizeWord\(bundle\.band\)\} \$\{confirmationDirectionDisplay\(bundle\.direction\)\}/);
});

test("macro positioning is a real lazy ticker tab", () => {
  assert.match(card, /const MORE_TABS:[\s\S]*key: "macro", label: "Macro Positioning"/);
  assert.match(card, /MORE_TABS\.find\([\s\S]*if \(item\) selectTab\(item\.key\)/);
  assert.match(card, /if \(activeTab !== "macro"\)[\s\S]*return;[\s\S]*getTickerMacroPositioning/);
  assert.match(card, /getTickerMacroPositioning\(symbol/);
  assert.match(card, /activeTab === "macro"/);
});

test("macro positioning presents coherent regime counts in a compact responsive factor layout", () => {
  assert.match(card, /How the current market environment affects \{symbol\}/);
  assert.match(card, /Bullish factor/);
  assert.match(card, /Bearish factor/);
  assert.match(card, /Neutral factor/);
  assert.match(card, /What it means for \{symbol\}/);
  assert.match(card, /What to watch next/);
  assert.match(card, /xl:grid-cols-3/);
  assert.doesNotMatch(card, /lg:col-span-2/);
  assert.match(api, /regime_label\?: string/);
  assert.match(api, /ticker_impact\?:/);
  assert.match(api, /overall_state\?:/);
});
