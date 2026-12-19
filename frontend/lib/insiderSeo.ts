import { cache } from "react";
import { unstable_cache } from "next/cache";
import { PUBLIC_STALE_PAGE_REVALIDATE_SECONDS } from "@/lib/api";
import { ApiError, getInsiderSummary, getInsiderTrades, type InsiderSummary, type SeoEntitySnapshot } from "@/lib/api";
import { getInsiderDisplayName, insiderSlug, reportingCikFromInsiderSlug } from "@/lib/insider";
import { appPageMetadata } from "@/lib/marketingMetadata";
import { hasNonCanonicalSearchParams, insiderHasIndexableContent } from "@/lib/seoQuality";
import { withServerTimeout } from "@/lib/serverTimeout";

export type InsiderPublicProfile = {
  status: "ready" | "unavailable" | "missing";
  summary: InsiderSummary | null;
  trades: Awaited<ReturnType<typeof getInsiderTrades>> | null;
  retryable?: boolean;
};

// Smooth short bursts from this server without changing API admission. At
// most two more pages wait here. On overflow or timeout the original API
// guard still decides, with no retries or synthetic successful responses.
let publicReads = 0;
const waiting: Array<() => void> = [];
async function dispatchPublicRead<T>(start: () => Promise<T>): Promise<T> {
  if (publicReads < 2) {
    publicReads++;
  } else {
    if (waiting.length >= 2) return start();
    const reserved = await new Promise<boolean>((resolve) => {
      const take = () => { clearTimeout(timer); resolve(true); };
      const timer = setTimeout(() => {
        waiting.splice(waiting.indexOf(take), 1);
        resolve(false);
      }, 2000);
      waiting.push(take);
    });
    if (!reserved) return start();
  }
  try {
    return await start();
  } finally {
    const next = waiting.shift();
    if (next) next();
    else publicReads--;
  }
}

// React cache only covers one render. Overlapping public renders on the
// same server can also share an outstanding read. Never retain its result,
// share interactive reads or pass any caller's session into this map.
function sharePublicRead<T>() {
  const pending = new Map<string, Promise<T>>();
  return (key: string, start: () => Promise<T>) => {
    const current = pending.get(key);
    if (current) return current;
    if (pending.size >= 64) return dispatchPublicRead(start);
    const request = dispatchPublicRead(start).finally(() => pending.delete(key));
    pending.set(key, request);
    return request;
  };
}

const publicSummary = sharePublicRead<InsiderSummary>();
const publicTrades = sharePublicRead<Awaited<ReturnType<typeof getInsiderTrades>>>();

// Share exactly the public data used in the rendered profile with metadata.
// No request cookies, session tokens, entitlement hints or private endpoints.
async function readProfile(
  reportingCik: string, lookbackDays: number, issuer: string | undefined, page: number, stalePageCache: boolean,
  paired = false,
): Promise<InsiderPublicProfile> {
  const summaryRequest = () => getInsiderSummary(reportingCik, lookbackDays, issuer, { source: "InsiderPublicProfile", stalePageCache: stalePageCache && !paired });
  const tradesRequest = () => getInsiderTrades(reportingCik, lookbackDays, 20, issuer, { page, source: "InsiderPublicTrades", stalePageCache: stalePageCache && !paired });
  const publicRender = stalePageCache && typeof window === "undefined";
  const key = JSON.stringify([reportingCik, lookbackDays, issuer, paired]);

  // One cold public page used to occupy both API slots. Resolve its identity
  // before requesting trades. Keep the parallel interactive timeout unchanged.
  const [summary, interactiveTrades] = await Promise.allSettled([
    publicRender ? publicSummary(key, summaryRequest) : withServerTimeout(summaryRequest(), "Insider summary"),
    publicRender ? null : withServerTimeout(tradesRequest(), "Insider trades"),
  ]);
  if (summary.status === "rejected") {
    const missing = summary.reason instanceof ApiError && summary.reason.status === 404;
    return { status: missing ? "missing" : "unavailable", summary: null, trades: null, retryable: !missing };
  }
  if (summary.value.reporting_cik !== reportingCik) return { status: "unavailable", summary: null, trades: null };
  const availability = summary.value as InsiderSummary & { locked?: boolean; status?: string; availability_status?: string };
  if (availability.locked || /loading|unavailable|unresolved|error|locked|auth_required/i.test(`${availability.status ?? ""} ${availability.availability_status ?? ""}`)) {
    return { status: "unavailable", summary: null, trades: null };
  }
  const trades = publicRender
    ? await publicTrades(JSON.stringify([key, page]), tradesRequest).catch(() => null)
    : interactiveTrades.status === "fulfilled" ? interactiveTrades.value : null;
  return {
    status: "ready",
    summary: summary.value,
    trades: trades?.reporting_cik === reportingCik ? trades : null,
  };
}

// A stale fetch can return immediately while Next refreshes it in the
// background. Two independent fetch caches can therefore start both API
// calls together even when the render awaits the summary first. Refresh
// the default public page as one unit. Never persist a failed or partial pair.
class IncompleteProfile extends Error {
  // Next logs failed background refreshes. Keep the partial response out of logs.
  readonly #profile: InsiderPublicProfile;
  constructor(profile: InsiderPublicProfile) {
    super("Incomplete public insider profile");
    this.#profile = profile;
  }
  get profile() { return this.#profile; }
}

const defaultPublicProfile = unstable_cache(async (cik: string) => {
  const result = await readProfile(cik, 90, undefined, 0, true, true);
  if (result.status !== "ready" || !result.summary || !result.trades ||
      result.summary.lookback_days !== 90 || result.trades.lookback_days !== 90 ||
      (result.trades.page ?? 0) !== 0 || !Array.isArray(result.trades.items)) {
    const mismatch = result.summary && result.summary.lookback_days !== 90;
    throw new IncompleteProfile(mismatch
      ? { status: "unavailable", summary: null, trades: null }
      : { ...result, trades: null });
  }
  return result;
}, ["insider-public-profile-90-first-v1"], { revalidate: PUBLIC_STALE_PAGE_REVALIDATE_SECONDS });

export const loadPublicInsiderProfile = cache(async (
  reportingCik: string, lookbackDays: number, issuer: string | undefined, page: number, stalePageCache: boolean,
): Promise<InsiderPublicProfile> => {
  if (stalePageCache && typeof window === "undefined" && lookbackDays === 90 &&
      issuer === undefined && page === 0 && /^[0-9]{10}$/.test(reportingCik)) {
    try {
      return await defaultPublicProfile(reportingCik);
    } catch (error) {
      if (error instanceof IncompleteProfile) return error.profile;
      throw error;
    }
  }
  return readProfile(reportingCik, lookbackDays, issuer, page, stalePageCache);
});

export function resolvedInsiderName(summary: InsiderSummary | null): string | null {
  const name = getInsiderDisplayName(summary?.insider_name);
  return name && !/^(unknown(?: insider)?|insider|loading|unavailable|n\/a)$/i.test(name) ? name : null;
}

export function insiderCanonicalSlug(slug: string, profile: InsiderPublicProfile): string {
  const cik = reportingCikFromInsiderSlug(slug);
  const name = profile.status === "ready" && profile.summary?.reporting_cik === cik ? resolvedInsiderName(profile.summary) : null;
  return (name && insiderSlug(name, cik)) || slug.replace(/\/+$/, "");
}

export function insiderProfileMetadata(slug: string, sp: Record<string, string | string[] | undefined>, profile: InsiderPublicProfile) {
  if (profile.retryable) throw new Error("Public insider metadata temporarily unavailable");
  const cik = reportingCikFromInsiderSlug(slug);
  const name = profile.status === "ready" && profile.summary?.reporting_cik === cik ? resolvedInsiderName(profile.summary) : null;
  const substantive = Boolean(name && insiderHasIndexableContent(profile.summary, profile.trades?.items));
  const canonicalPath = `/insider/${encodeURIComponent(insiderCanonicalSlug(slug, profile))}`;
  return appPageMetadata(canonicalPath, {
    title: name ? `${name} Insider Trades & SEC Form 4 Activity | Walnut` : "Insider Profile Unavailable | Walnut",
    description: substantive
      ? `Track ${name}'s disclosed insider transactions, SEC Form 4 activity and reported company relationships on Walnut Markets.`
      : name ? `View ${name}'s public insider profile on Walnut Markets. Substantive transaction history is currently unavailable.`
        : "Public insider profile data is currently unavailable. Search for another insider or try again later on Walnut Markets.",
    robots: { index: substantive && !hasNonCanonicalSearchParams(sp), follow: true },
    openGraph: { type: "profile" },
  });
}

// Existing materialized sitemap candidates only; no per-request fan-out over
// thousands of profiles. Require public identity and dated filing detail.
export function insiderSitemapPages(items: readonly SeoEntitySnapshot[]) {
  const pages = new Map<string, { type: "insider"; path: string; lastmod: string; rationale: string }>();
  for (const item of items) {
    if (!item.indexable || item.entity_type !== "insider" || !/^\d{10}$/.test(item.entity_key) || /^0+$/.test(item.entity_key)) continue;
    const payload = item.payload;
    if (payload.reporting_cik !== item.entity_key || typeof payload.insider_name !== "string") continue;
    if (payload.locked || /loading|unavailable|unresolved|error|locked|auth_required/i.test(`${payload.status ?? ""} ${payload.availability_status ?? ""}`)) continue;
    const name = getInsiderDisplayName(payload.insider_name);
    if (!name || /^(insider|unknown(?: insider)?|loading|unavailable|n\/a)$/i.test(name)) continue;
    const activity = payload.recent_activity;
    if (!Array.isArray(activity) || !activity.some((row) =>
      row && typeof row.symbol === "string" && /^[A-Z][A-Z0-9.-]*$/.test(row.symbol)
      && typeof row.transaction_type === "string" && row.transaction_type.trim()
      && typeof (row.filing_date ?? row.transaction_date) === "string"
      && Number.isFinite(Date.parse(String(row.filing_date ?? row.transaction_date))),
    )) continue;
    const stamp = item.data_as_of ?? item.updated_at;
    if (!stamp || !Number.isFinite(Date.parse(stamp))) continue;
    const slug = insiderSlug(name, item.entity_key);
    if (!slug) continue;
    const path = `/insider/${encodeURIComponent(slug)}`;
    const lastmod = new Date(stamp).toISOString().slice(0, 10);
    if (!pages.has(path) || pages.get(path)!.lastmod < lastmod) {
      pages.set(path, { type: "insider", path, lastmod, rationale: "Public insider identity with dated disclosure activity." });
    }
  }
  return [...pages.values()];
}
