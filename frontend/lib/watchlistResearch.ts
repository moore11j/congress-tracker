import { hasGlobalPrivacyControl, readPrivacyConsent } from "./privacyConsent";
import { isProductionAnalyticsHost } from "./analyticsEnvironment";

type Visit = { token: string; symbol: string; expires: number };
const storageKey = "walnut:watchlist-return:v1";
let pending: Promise<boolean> | null = null;
let current: Visit | null = null;

function allowed() {
  const local = process.env.NEXT_PUBLIC_WATCHLIST_LAB === "1" &&
    ["localhost", "127.0.0.1"].includes(window.location.hostname);
  return (local || isProductionAnalyticsHost()) && !hasGlobalPrivacyControl() &&
    readPrivacyConsent()?.analytics === true;
}

async function send(visit: Visit, stage: string, panel = "") {
  try {
    if (!allowed() || Date.now() >= visit.expires || visit !== current) return false;
    const response = await fetch("/api/analytics/watchlist-research", {
      method: "POST", credentials: "same-origin", keepalive: true, referrerPolicy: "no-referrer",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token: visit.token, symbol: visit.symbol, stage, panel }),
    });
    return response.status === 204;
  } catch { return false; }
}

// Keep the reference out of requests, referrers, Google Analytics and copied URLs.
// Session-only handoff lets a visitor sign in and resume the same stock in this tab.
export function resolveAlert(symbol: string, hash: string) {
  const match = /^(events|insiders|contracts|congress)~([a-zA-Z0-9_-]{32})$/.exec(hash);
  const tab = match?.[1] ?? hash;
  try {
    if (match) window.history.replaceState(window.history.state, "", "#" + tab);
    if (!allowed()) {
      current = null;
      window.sessionStorage.removeItem(storageKey);
      return { tab, direct: !!match };
    }
    let visit: Visit | null = null;
    if (match) {
      visit = { token: match[2], symbol, expires: Date.now() + 30 * 60 * 1000 };
      try { window.sessionStorage.setItem(storageKey, JSON.stringify(visit)); } catch {}
    } else {
      visit = JSON.parse(window.sessionStorage.getItem(storageKey) || "null");
    }
    if (visit && visit.symbol === symbol && /^[a-zA-Z0-9_-]{32}$/.test(visit.token) &&
        visit.expires > Date.now() && visit.expires <= Date.now() + 1800000) {
      current = visit;
      pending = send(visit, "landing");
    } else {
      current = null;
      pending = null;
      window.sessionStorage.removeItem(storageKey);
    }
  } catch { current = null; pending = null; }
  return { tab, direct: !!match };
}

export function alertResearch(symbol: string, panel: string, result: string) {
  const visit = current;
  if (visit && visit.symbol === symbol && ["shown","available"].includes(result)) {
    void pending?.then(ok => ok && send(visit, "research", panel));
  }
}
