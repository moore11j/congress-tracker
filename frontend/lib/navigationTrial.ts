"use client";

import { recordProductEvent } from "./api";
import { analyticsConsent, analyticsIdentity } from "./analyticsContext";
import { isProductionAnalyticsHost } from "./analyticsEnvironment";
import { recordGoogleAnalyticsEvent } from "./googleAnalytics";

// 28 full Vancouver days. Both sinks use the same inclusive start and exclusive end.
const start = Date.parse("2026-12-29T00:00:00-08:00");
const end = Date.parse("2027-01-26T00:00:00-08:00");
export type PanelResult = "shown" | "available" | "empty" | "locked" | "unavailable";
type Surface = "main" | "profile" | "tool" | "ticker" | "screener";

function record(surface: Surface, feature: string, action: PanelResult | "selected") {
  try {
    const now = Date.now();
    if (now < start || now >= end || !isProductionAnalyticsHost() || !analyticsConsent()) return;
    if (analyticsIdentity().is_internal === true || !/^[a-z_]{1,30}$/.test(feature)) return;
    const properties = { surface, feature, action };
    const name = action === "selected" ? "navigation_selected" : "ticker_panel_result";
    // Fixed categories only. Never include ticker symbols, query strings or saved research.
    try { recordProductEvent({ event_name: name, path: "/events/" + name, properties }); } catch {}
    recordGoogleAnalyticsEvent(name, properties);
  } catch { /* Optional analytics must never interrupt navigation. */ }
}

export function trackPanel(feature: string, action: PanelResult | "selected") {
  record("ticker", feature, action);
}

export function trackNavigation(surface: Exclude<Surface, "ticker" | "screener">, href: string) {
  const feature = href.split(/[?#]/, 1)[0].slice(1).replaceAll("-", "_") || "feed";
  record(surface, feature, "selected");
}

export function trackSavedScreen(feature: "apply" | "save") {
  record("screener", feature, "selected");
}
