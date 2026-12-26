import { getGoogleAnalyticsContext, type GoogleAnalyticsContext } from "@/lib/googleAnalytics";
import type {
  ConfirmationMonitoringEventsResponse,
  ConfirmationMonitoringClearResponse,
  ConfirmationMonitoringRefreshResponse,
  ConfirmationScoreBundle,
  FeedResponse,
  InsightsNewsResponse,
  InsightsOverviewResponse,
  MacroSnapshotResponse,
  MemberProfile,
  MonitoringCounts,
  MonitoringInboxResponse,
  MonitoringSourcesResponse,
  NewsItem,
  PressReleasesResponse,
  SavedScreen,
  SavedScreenEventsResponse,
  SavedScreensResponse,
  SecFilingsResponse,
  TickerProfile,
  TickerProfilesMap,
  WatchlistDetail,
  WatchlistSummary,
} from "@/lib/types";
import { defaultEntitlements, entitlementTierStorageKey, storedEntitlementTier, type Entitlements } from "@/lib/entitlements";
import { hasPrivacyConsent } from "@/lib/privacyConsent";
import { isProductionAnalyticsHost } from "@/lib/analyticsEnvironment";
import { acquisitionProperties, analyticsSessionId, setAnalyticsIdentity } from "@/lib/analyticsContext";
import { identifyHeyCatchUser, resetHeyCatchIdentity } from "@/lib/heycatch";
import { trackEvent } from "@/lib/productAnalytics";
import { normalizeTickerSymbol } from "@/lib/ticker";

const legacyAuthTokenStorageKey = "ct:authToken";
const legacyServerSessionSyncStorageKey = "ct:serverSessionToken";
export const backendSessionCookieName = "ct_session";
export const authHintCookieName = "ct_auth_hint";
export const entitlementHintCookieName = "ct_entitlement_hint";

export function clearLegacyAuthStorage() {
  if (typeof window === "undefined") return;
  window.localStorage.removeItem(legacyAuthTokenStorageKey);
  window.sessionStorage.removeItem(legacyServerSessionSyncStorageKey);
}

export function hasClientAuthHint() {
  if (typeof window === "undefined") return false;
  clearLegacyAuthStorage();
  const hasCookieHint = document.cookie
    .split(";")
    .map((part) => part.trim())
    .includes(`${authHintCookieName}=1`);
  return hasCookieHint;
}

function notifyAuthChanged() {
  if (typeof window === "undefined") return;
  window.dispatchEvent(new Event("ct:auth-updated"));
}

export const API_BASE =
  process.env.NEXT_PUBLIC_API_BASE_URL ??
  process.env.NEXT_PUBLIC_API_BASE ??
  process.env.API_BASE_URL ??
  process.env.API_BASE ??
  "https://congress-tracker-api.fly.dev";

type QueryValue = string | number | null | undefined;

type QueryParams = Record<string, QueryValue>;
type QueryParamsWithRequestOptions = Record<string, QueryValue | AbortSignal | boolean | undefined> & {
  authToken?: string;
  mode?: string;
  requestSource?: ApiRequestInit["requestSource"];
  routeFamily?: string;
  signal?: AbortSignal;
  source?: string;
  stalePageCache?: boolean;
};
type ApiRequestInit = RequestInit & {
  source?: string;
  component?: string;
  next?: { revalidate?: number };
  route?: string;
  routeFamily?: string;
  requestSource?: "ssr" | "client" | "prefetch" | "visibility" | "idle";
};

export const PUBLIC_STALE_PAGE_REVALIDATE_SECONDS = 60 * 60 * 24;
// Keep Vercel's long-lived anonymous ticker-page fetch cache aligned with the
// backend Context payload contract. Bump this alongside bundle fields.
// Version both SSR paths when selected provider semantics change. Next data caches survive deployments.
const TICKER_CONTEXT_BUNDLE_CACHE_VERSION = 14;

function tickerPageFetchInit(enabled?: boolean): Pick<ApiRequestInit, "cache" | "next"> {
  return enabled
    ? { cache: "force-cache", next: { revalidate: 300 } }
    : { cache: "no-store", next: { revalidate: 0 } };
}

// Source corrections must not remain in anonymous member pages for a day.
// Version the request to retire caches created before the direct-feed cutover.
const MEMBER_ACTIVITY_CACHE_VERSION = 1;

function memberActivityFetchInit(enabled?: boolean): Pick<ApiRequestInit, "cache" | "next"> {
  return enabled
    ? { cache: "force-cache", next: { revalidate: 300 } }
    : { cache: "no-store", next: { revalidate: 0 } };
}

function publicStalePageFetchInit(enabled?: boolean): Pick<ApiRequestInit, "cache" | "next"> {
  return enabled
    ? { cache: "force-cache", next: { revalidate: PUBLIC_STALE_PAGE_REVALIDATE_SECONDS } }
    : { cache: "no-store", next: { revalidate: 0 } };
}

export const EVENTS_API_MAX_LIMIT = 1000;
const CLIENT_CACHE_TTL_MS = 30_000;
const SEARCH_CACHE_TTL_MS = 20 * 60_000;
const EVENTS_CACHE_TTL_MS = 5_000;
const EVENT_CALENDAR_CACHE_TTL_MS = 7 * 24 * 60 * 60_000;

export class ApiError extends Error {
  status: number;
  statusText: string;
  url: string;
  body: string;
  detail: unknown;

  constructor({
    status,
    statusText,
    url,
    body,
  }: {
    status: number;
    statusText: string;
    url: string;
    body: string;
  }) {
    const detail = parseApiErrorDetail(body);
    super(apiErrorMessage(status, statusText, detail, body));
    this.name = "ApiError";
    this.status = status;
    this.statusText = statusText;
    this.url = url;
    this.body = body;
    this.detail = detail;
  }
}

function parseApiErrorDetail(body: string): unknown {
  if (!body) return null;
  try {
    const parsed = JSON.parse(body) as { detail?: unknown; message?: unknown };
    return parsed.detail ?? parsed.message ?? parsed;
  } catch {
    return body;
  }
}

function structuredDetailMessage(item: unknown) {
  if (!item || typeof item !== "object") return "";
  const detail = item as { msg?: unknown; message?: unknown; loc?: unknown };
  const message = typeof detail.msg === "string" ? detail.msg : typeof detail.message === "string" ? detail.message : "";
  if (!message.trim()) return "";
  if (!Array.isArray(detail.loc)) return message.trim();
  const field = detail.loc
    .filter((part) => typeof part === "string" || typeof part === "number")
    .map(String)
    .filter((part) => part !== "body")
    .join(".");
  return field ? `${field}: ${message.trim()}` : message.trim();
}

function apiErrorMessage(status: number, statusText: string, detail: unknown, body: string) {
  if (typeof detail === "string" && detail.trim()) return detail.trim();
  if (Array.isArray(detail)) {
    const messages = detail.map(structuredDetailMessage).filter(Boolean);
    if (messages.length) return messages.join(" ");
  }
  if (detail && typeof detail === "object" && "message" in detail) {
    const message = (detail as { message?: unknown }).message;
    if (typeof message === "string" && message.trim()) return message.trim();
  }
  if (body && !body.trim().startsWith("{")) return body.trim().slice(0, 300);
  return `Request failed (${status} ${statusText}).`;
}

export type NormalizedEventType =
  | "congress_trade"
  | "congress_treasury_trade"
  | "congress_crypto_trade"
  | "insider_trade"
  | "institutional_buy"
  | "institutional_accumulation"
  | "institutional_distribution"
  | "new_institutional_position"
  | "major_holder_reduction"
  | "major_holder_exit"
  | "cluster_accumulation"
  | "cluster_distribution"
  | "smart_money_confirmation"
  | "crowded_long"
  | "contrarian_accumulation"
  | "government_contract";

export type ProfileMetric = {
  label: string;
  value: number | null;
  previous_value?: number | null;
  change_pct?: number | null;
  format?: "number" | "currency" | string;
};

export type ProfileActivityItem = {
  id: number | string;
  time?: string | null;
  type: "Congress" | "Insider" | "Institution" | "Department" | string;
  profile: string;
  profile_href?: string | null;
  symbol?: string | null;
  company?: string | null;
  ticker_href?: string | null;
  activity?: string | null;
  value?: number | null;
  metric?: number | null;
};

export type ProfileSummaryCard = {
  kind: "congress" | "insiders" | "institutions" | "departments" | string;
  title: string;
  description: string;
  href: string;
  locked?: boolean;
  required_plan?: string | null;
  comparison_label?: string | null;
  metrics: ProfileMetric[];
  trend?: {
    metric_label: string;
    value_format?: "number" | "currency" | string;
    cadence?: string;
    points: Array<{ label: string; value: number }>;
  } | null;
};

export type ProfileActivityByTypePeriod = {
  period: string;
  Congress: number;
  Insider: number;
  Institution: number;
  Department: number;
};

export type ProfileSectorMover = {
  sector: string;
  current_value: number;
  previous_value: number;
  change: number;
  segments: Array<{ type: string; value: number }>;
};

export type ProfileActivityMixItem = {
  type: "Congress" | "Insider" | "Institution" | "Department" | string;
  value: number;
};

export type ProfileDirectoryItem = {
  label: string;
  href?: string | null;
  value?: number | null;
  value_format?: "number" | "currency" | string;
  detail?: string | null;
};

export type ProfileDirectory = {
  kind: "congress" | "insiders" | "institutions" | "departments" | string;
  title: string;
  description: string;
  href: string;
  locked?: boolean;
  message?: string | null;
  metrics: ProfileMetric[];
  primary_title: string;
  primary_items: ProfileDirectoryItem[];
  secondary_title: string;
  secondary_items: ProfileDirectoryItem[];
  cta_label: string;
};

export type ProfilesSummaryResponse = {
  status: string;
  cards: ProfileSummaryCard[];
  directories?: ProfileDirectory[];
  activity: ProfileActivityItem[];
  activity_mix?: ProfileActivityMixItem[];
  activity_by_profile_type?: ProfileActivityByTypePeriod[];
  top_moving_sectors?: ProfileSectorMover[];
};

export type ProfileSectorSegment = {
  label: string;
  value: number;
  percent: number;
};

export type ProfileSectorPeriod = {
  period: string;
  segments: ProfileSectorSegment[];
};

export type InstitutionalActivityPeriod = {
  comparison_managers?: number;
  matched_portfolio_value?: number;
  period: string;
  position_increase_value: number | null;
  position_decrease_value: number | null;
  position_increase_count?: number | null;
  position_decrease_count?: number | null;
  net_value_change?: number | null;
  total_positions: number;
  tracked_institutions?: number | null;
  portfolio_value?: number | null;
};

export type CongressOverviewResponse = {
  status: string;
  period_days: number;
  chamber: string;
  summary: ProfileMetric[];
  monthly_activity: Array<{ period: string; trades: number; buy_value: number; sell_value: number; active_members: number; average_trade_size: number | null }>;
  snapshot?: Record<string, unknown>;
  top_members: Array<Record<string, unknown>>;
  most_traded_stocks: Array<Record<string, unknown>>;
  sector_exposure: ProfileSectorPeriod[];
  sector_activity?: Array<{ sector: string; current_value: number; previous_value: number; current_activity_value: number; previous_activity_value: number; change_pct: number | null; buy_value: number; sell_value: number; trades: number; trade_percent: number; trend: Array<{ label: string; value: number }> }>;
  chamber_mix?: Array<{ label: string; value: number }>;
  top_moving_sectors?: Array<{ sector: string; current_value: number; previous_value: number; current_activity_value: number; previous_activity_value: number; change_pct: number | null; buy_value: number; sell_value: number; trades: number; trade_percent: number; trend: Array<{ label: string; value: number }> }>;
  top_buyers: Array<Record<string, unknown>>;
  top_sellers: Array<Record<string, unknown>>;
  recent_disclosures: ProfileActivityItem[];
  largest_recent_trades: ProfileActivityItem[];
  recent_notable_trades?: ProfileActivityItem[];
  note?: string;
};

export type InsidersOverviewResponse = {
  status: string;
  period_days: number;
  sector: string;
  summary: ProfileMetric[];
  top_insiders: Array<Record<string, unknown>>;
  most_traded_stocks: Array<Record<string, unknown>>;
  monthly_activity?: Array<{ period: string; net_value: number; buy_value: number; sell_value: number; trades: number; active_insiders?: number; average_trade_size?: number | null }>;
  sector_activity: ProfileSectorPeriod[];
  sector_net_activity?: Array<{ sector: string; current_value: number; buy_value: number; sell_value: number; trades: number }>;
  role_mix?: Array<{ label: string; value: number; percent: number }>;
  top_moving_sectors?: Array<{ sector: string; current_value: number; previous_value: number; current_activity_value: number; previous_activity_value: number; change_pct: number | null; buy_value: number; sell_value: number; trades: number; trend: Array<{ label: string; value: number }> }>;
  recent_purchases: ProfileActivityItem[];
  recent_notable_trades?: ProfileActivityItem[];
  largest_buys: ProfileActivityItem[];
  cluster_buying: Array<Record<string, unknown>>;
};

export type SecQuarter = {
  period: string;
  value: number;
  reporters: number;
  reconciled: number;
  reconciled_value: number;
  leaders: Array<{ cik: string; name: string; accession: string; value: number; previous: number | null; positions: number }>;
};

export type FixedPosition = {
  symbol: string | null; issuer: string; cusip: string; shares: number; holders: number;
  value: number; previous: number; quantity: number; price: number; unattributed: number; held: number;
};

export type FixedQuarter = {
  period: string; managers: number; membership: string; value: number; positions: number;
  up: number; down: number; flat: number; held: number; entered: number; exited: number;
  // Value and change are dollars. The three components are integer cents.
  change: number; quantity: number; price: number; unattributed: number; boundary?: number;
  sectors: Record<string, number>;
};

export type FixedHistory = {
  version: "sec-fixed-shares-v2";
  q2_review: {
    original: FixedQuarter;
    totals: Record<string, number>;
    groups: Record<string, {count: number; net: number; quantity: number; price: number}>;
  }; asOf: string; membership: string; managers: number;
  baseline: {period: string; value: number; positions: number}; quarters: FixedQuarter[];
  increases: FixedPosition[]; decreases: FixedPosition[]; widely: FixedPosition[];
};

export type InstitutionsOverviewResponse = {
  fixed_history?: FixedHistory;
  sec_full_filings?: { basis: "sec-full-13f-v1"; as_of: string; quarters: SecQuarter[] };
  status: string;
  locked?: boolean;
  required_plan?: string | null;
  message?: string | null;
  report_year?: number;
  report_quarter?: number;
  previous_report_year?: number;
  previous_report_quarter?: number;
  latest_available_report_year?: number | null;
  latest_available_report_quarter?: number | null;
  latest_available_institution_count?: number | null;
  latest_available_reference_institution_count?: number | null;
  latest_available_coverage_pct?: number | null;
  matched_institutions?: number;
  matched_coverage_pct?: number;
  mapped_comparison_institutions?: number;
  previous_value_coverage_pct?: number;
  snapshot_institutions?: number;
  holdings_as_of?: string;
  latest_available_is_comparable?: boolean;
  sector_mapping_coverage_pct?: number | null;
  previous_sector_mapping_coverage_pct?: number | null;
  sector_mapping_is_comparable?: boolean;
  summary: ProfileMetric[];
  top_institutions: Array<Record<string, unknown>>;
  position_changes: Array<Record<string, unknown>>;
  sector_exposure: ProfileSectorPeriod[];
  continuous_managers?: number;
  institutional_activity_over_time?: InstitutionalActivityPeriod[];
  most_widely_held: Array<Record<string, unknown>>;
  largest_new_positions: Array<Record<string, unknown>>;
  largest_exits: Array<Record<string, unknown>>;
  recent_filings: Array<Record<string, unknown>>;
};

export type DepartmentsOverviewResponse = {
  status: string;
  fiscal_year?: number | null;
  period_days: number;
  comparison?: {
    status?: string;
    label?: string | null;
    message?: string | null;
    coverage_ratio?: number | null;
    current_recent_rows?: number | null;
    previous_recent_rows?: number | null;
    latest_contract_date?: string | null;
    latest_action_date?: string | null;
  };
  summary: ProfileMetric[];
  top_departments: Array<Record<string, unknown>>;
  top_vendors: Array<Record<string, unknown>>;
  contract_value_over_time: ProfileSectorPeriod[];
  largest_recent_awards: Array<Record<string, unknown>>;
  fastest_growing_vendors: Array<Record<string, unknown>>;
  most_active_departments: Array<Record<string, unknown>>;
};

export type InstitutionProfileResponse = {
  status?: string;
  cik: string | null;
  holder_name?: string | null;
  latest_filing_date?: string | null;
  latest_report_year?: number | null;
  latest_report_quarter?: number | null;
  total_reported_value?: number | null;
  total_reported_value_usd?: number | null;
  holdings_count?: number | null;
  source_label?: string | null;
  availability_status?: "ok" | "pro_locked" | "unavailable" | string;
  locked?: boolean;
  required_plan?: string | null;
  message?: string | null;
  top_holdings?: InstitutionHoldingItem[];
};

export type PublicInstitutionIndexResponse = {
  items: Array<{
    cik: string;
    holder_name: string;
    latest_filing_date: string | null;
  }>;
};

export type InstitutionHoldingItem = {
  id?: number;
  cik?: string | null;
  symbol?: string | null;
  cusip?: string | null;
  issuer_name?: string | null;
  shares?: number | null;
  value_usd?: number | null;
  portfolio_weight?: number | null;
  ownership_pct?: number | null;
  report_year?: number | null;
  report_quarter?: number | null;
  filing_date?: string | null;
};

export type InstitutionActivityItem = {
  id?: number;
  symbol?: string | null;
  issuer_name?: string | null;
  action?: string | null;
  change_type?: string | null;
  direction?: string | null;
  current_value_usd?: number | null;
  prior_value_usd?: number | null;
  value_delta_usd?: number | null;
  value_delta_pct?: number | null;
  current_shares?: number | null;
  prior_shares?: number | null;
  shares_delta?: number | null;
  shares_delta_pct?: number | null;
  current_portfolio_weight?: number | null;
  prior_portfolio_weight?: number | null;
  portfolio_weight_delta?: number | null;
  current_ownership_pct?: number | null;
  prior_ownership_pct?: number | null;
  ownership_pct_delta?: number | null;
  activity_price?: number | null;
  report_price?: number | null;
  current_price?: number | null;
  price_since_report_pct?: number | null;
  current_market_value_usd?: number | null;
  filing_date?: string | null;
  report_period?: string | null;
  report_year?: number | null;
  report_quarter?: number | null;
  materiality_score?: number | null;
};

export type InstitutionPerformanceItem = {
  key?: string | null;
  label?: string | null;
  return_pct?: number | null;
  coverage_pct?: number | null;
  start_date?: string | null;
  end_date?: string | null;
  price_basis?: string | null;
  minimum_coverage_pct?: number | null;
  status?: string | null;
};

export type InstitutionPerformanceResponse = {
  status?: string;
  cik?: string | null;
  holder_name?: string | null;
  report_period?: string | null;
  report_period_end?: string | null;
  basis?: string | null;
  position_count?: number | null;
  covered_value_usd?: number | null;
  minimum_coverage_pct?: number | null;
  quality_score?: number | null;
  note?: string | null;
  items?: InstitutionPerformanceItem[];
};

export type InstitutionFilingItem = {
  id?: number;
  cik?: string | null;
  accession_number?: string | null;
  filing_date?: string | null;
  report_year?: number | null;
  report_quarter?: number | null;
  report_period_end?: string | null;
  filing_url?: string | null;
  form_type?: string | null;
  is_amendment?: boolean | null;
  processed_at?: string | null;
  holdings_count?: number | null;
  status?: string | null;
};

export type InstitutionCollectionResponse<T> = {
  items: T[];
  page?: number;
  limit?: number;
  has_next?: boolean;
  locked?: boolean;
  availability_status?: string;
  required_plan?: string | null;
  message?: string | null;
};

export const INSTITUTIONAL_ACTIVITY_EVENT_TYPES = [
  "institutional_accumulation",
  "institutional_distribution",
  "new_institutional_position",
  "major_holder_reduction",
  "major_holder_exit",
  "cluster_accumulation",
  "cluster_distribution",
  "smart_money_confirmation",
  "crowded_long",
  "contrarian_accumulation",
] as const;

// The main feed renders market-activity records only. Keep this separate from
// broader event queries so news and press releases remain available to ticker
// pages and any other surface that intentionally requests them.
export const FEED_ALL_EVENT_TYPES = [
  "congress_trade",
  "congress_treasury_trade",
  "congress_crypto_trade",
  "insider_trade",
  "government_contract",
  ...INSTITUTIONAL_ACTIVITY_EVENT_TYPES,
] as const;

export function normalizeEventType(uiValue: string | null | undefined): NormalizedEventType | undefined {
  const normalized = (uiValue ?? "").trim().toLowerCase();
  if (!normalized || normalized === "all") return undefined;
  if (normalized === "congress" || normalized === "congress_trade") return "congress_trade";
  if (normalized === "congress_treasury_trade") return "congress_treasury_trade";
  if (normalized === "congress_crypto_trade") return "congress_crypto_trade";
  if (normalized === "insider" || normalized === "insider_trade") return "insider_trade";
  if (normalized === "institutional" || normalized === "institutional_activity" || normalized === "institutional_13f") return "institutional_accumulation";
  if ((INSTITUTIONAL_ACTIVITY_EVENT_TYPES as readonly string[]).includes(normalized)) return normalized as NormalizedEventType;
  if (normalized === "institutional_buy") return "institutional_buy";
  if (normalized === "government_contracts" || normalized === "government_contract") return "government_contract";
  return undefined;
}

function buildUrl(path: string, base: string, params?: QueryParams) {
  const url = new URL(path, base);
  if (params) {
    Object.entries(params).forEach(([key, value]) => {
      if (value === null || value === undefined) return;
      const stringValue = String(value).trim();
      if (!stringValue) return;
      url.searchParams.set(key, stringValue);
    });
  }
  return url.toString();
}

function buildApiUrl(path: string, params?: QueryParams) {
  const base = typeof window === "undefined" ? API_BASE : window.location.origin;
  return buildUrl(path, base, params);
}

function buildBackendApiUrl(path: string, params?: QueryParams) {
  return buildUrl(path, API_BASE, params);
}

function tickerPathSymbol(symbol: string) {
  return encodeURIComponent(normalizeTickerSymbol(symbol) ?? symbol.trim());
}

function apiDebugEnabled() {
  if (typeof window === "undefined") return false;
  if (process.env.NEXT_PUBLIC_API_DEBUG !== "1" && process.env.NEXT_PUBLIC_CT_DEBUG_FETCH !== "1") return false;
  return process.env.NODE_ENV !== "production" || process.env.NEXT_PUBLIC_APP_ENV === "staging";
}

function requestAttribution(init?: ApiRequestInit) {
  const component = (init?.component ?? init?.source ?? "unknown").trim() || "unknown";
  const route =
    init?.route ??
    (typeof window !== "undefined" ? window.location.pathname : "server");
  return { component, route };
}

function safeHeaderValue(value: string, fallback = "unknown") {
  const cleaned = value.replace(/[\r\n]+/g, " ").trim();
  return (cleaned || fallback).slice(0, 120);
}

function routeFamilyFromPath(path: string) {
  const normalized = path.toLowerCase();
  if (normalized.startsWith("/api/search")) return "search";
  if (normalized.startsWith("/api/market/quotes")) return "market_quotes";
  if (normalized.startsWith("/api/tickers/")) return "ticker";
  if (normalized.startsWith("/api/insiders/")) return "insider";
  if (normalized.startsWith("/api/members/")) return "member";
  if (normalized.startsWith("/api/institutions/")) return "institution";
  if (normalized.startsWith("/api/signals")) return "signals";
  if (normalized.startsWith("/api/screener")) return "screener";
  if (normalized.startsWith("/api/watchlists")) return "watchlists";
  if (normalized.startsWith("/api/monitoring")) return "monitoring";
  if (normalized.startsWith("/api/auth") || normalized.startsWith("/api/account")) return "auth";
  if (normalized.startsWith("/api/events") || normalized.startsWith("/api/feed")) return "feed";
  if (normalized.startsWith("/ticker/")) return "ticker";
  if (normalized.startsWith("/insider/")) return "insider";
  if (normalized.startsWith("/member/")) return "member";
  if (normalized.startsWith("/institution/")) return "institution";
  if (normalized.startsWith("/search")) return "search";
  if (normalized.startsWith("/feed")) return "feed";
  if (normalized.startsWith("/signals")) return "signals";
  if (normalized.startsWith("/screener")) return "screener";
  if (normalized.startsWith("/watchlists")) return "watchlists";
  if (normalized.startsWith("/monitoring")) return "monitoring";
  return "other";
}

function routeFamilyFromUrl(url: string) {
  try {
    return routeFamilyFromPath(new URL(url, API_BASE).pathname);
  } catch {
    return "other";
  }
}

function panelFromSource(source: string) {
  const value = source.trim();
  if (!value || value === "unknown") return "unknown";
  return safeHeaderValue(value, "unknown");
}

function requestSource(override?: ApiRequestInit["requestSource"]) {
  return override ?? (typeof window === "undefined" ? "ssr" : "client");
}

function traceApiFetch(url: string, init?: ApiRequestInit) {
  if (!apiDebugEnabled()) return;
  let route = url;
  try {
    const parsed = new URL(url);
    route = `${parsed.pathname}${parsed.search}`;
  } catch {
    // Leave route as the original URL if it is not parseable.
  }
  const stackLine = new Error().stack?.split("\n").slice(3).find((line) => line.includes("frontend"))?.trim() ?? "unknown";
  const attribution = requestAttribution(init);
  console.info("[ct-api]", { method: init?.method ?? "GET", route, url, component: attribution.component, page: attribution.route, source: stackLine });
}

function withRequestAttribution(init?: ApiRequestInit, url?: string): RequestInit {
  const { source: _source, component: _component, route: _route, routeFamily: _routeFamily, requestSource: _requestSource, ...fetchInit } = init ?? {};
  const headers = new Headers(fetchInit.headers);
  const attribution = requestAttribution(init);
  headers.set("X-Walnut-Route", safeHeaderValue(attribution.route));
  headers.set("X-Walnut-Page-Route", safeHeaderValue(attribution.route));
  headers.set("X-Walnut-Component", safeHeaderValue(attribution.component));
  headers.set("X-Walnut-Panel", panelFromSource(attribution.component));
  headers.set("X-Walnut-Route-Family", _routeFamily ? safeHeaderValue(_routeFamily) : url ? routeFamilyFromUrl(url) : routeFamilyFromPath(attribution.route));
  headers.set("X-Walnut-Request-Source", requestSource(_requestSource));
  return { ...fetchInit, headers };
}

function requestInitWithEntitlements(init?: ApiRequestInit, url?: string): RequestInit {
  const fetchInit = withRequestAttribution(init, url);
  const headers = new Headers(fetchInit.headers);
  if (typeof window !== "undefined") {
    clearLegacyAuthStorage();
    const tier = storedEntitlementTier();
    if (tier) headers.set("X-CT-Entitlement-Tier", tier);
  }
  return { ...fetchInit, credentials: fetchInit.credentials ?? "include", headers };
}

function rememberEntitlements(entitlements: Entitlements | null | undefined) {
  if (typeof window === "undefined" || !entitlements) return;
  const effectiveTier = entitlements.effective_tier ?? entitlements.tier;
  const tier = effectiveTier === "admin" || effectiveTier === "pro" || effectiveTier === "premium" ? effectiveTier : "free";
  window.localStorage.setItem(entitlementTierStorageKey, tier);
  document.cookie = `${entitlementHintCookieName}=${tier}; Path=/; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}`;
}

function rememberAuthenticatedSession() {
  if (typeof window === "undefined") return;
  clearLegacyAuthStorage();
  document.cookie = `${authHintCookieName}=1; Path=/; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}`;
  resetClientApiCaches();
  notifyAuthChanged();
}

function traceAuthClientDiagnostic(flow: string, result: string, reason: string) {
  if (!apiDebugEnabled()) return;
  console.info("[ct-auth]", { flow, result, reason, route: typeof window !== "undefined" ? window.location.pathname : "server" });
}

function forgetAuthenticatedSession() {
  if (typeof window === "undefined") return;
  clearLegacyAuthStorage();
  window.localStorage.removeItem(entitlementTierStorageKey);
  void clearFrontendSessionCookie();
  document.cookie = `${backendSessionCookieName}=; Path=/; SameSite=Lax; Max-Age=0`;
  document.cookie = `${authHintCookieName}=; Path=/; SameSite=Lax; Max-Age=0`;
  document.cookie = `${entitlementHintCookieName}=; Path=/; SameSite=Lax; Max-Age=0`;
  resetClientApiCaches();
  notifyAuthChanged();
}

function authHeaders(sessionToken?: string | null): Record<string, string> {
  if (!sessionToken || typeof window !== "undefined") return {};
  return { Cookie: `${backendSessionCookieName}=${sessionToken}` };
}

async function clearFrontendSessionCookie(): Promise<void> {
  if (typeof window === "undefined") return;
  clearLegacyAuthStorage();
  try {
    await fetch("/api/auth/session", { method: "DELETE", cache: "no-store" });
  } catch {
    // Best-effort cleanup; local auth state is still cleared below.
  }
}

let meCache: { value: MeResponse; expiresAt: number } | null = null;
let mePromise: Promise<MeResponse> | null = null;
const entitlementCache = new Map<string, { value: Entitlements; expiresAt: number }>();
const entitlementPromises = new Map<string, Promise<Entitlements>>();
let unreadCache: { value: MonitoringUnreadCountResponse; expiresAt: number } | null = null;
let unreadPromise: Promise<MonitoringUnreadCountResponse> | null = null;
const globalSearchCache = new Map<string, { value: GlobalSearchResponse; expiresAt: number }>();
const searchSuggestCache = new Map<string, { value: SearchSuggestResponse; expiresAt: number }>();
const searchSuggestPromises = new Map<string, Promise<SearchSuggestResponse>>();
const eventsCache = new Map<string, { value: EventsResponse; expiresAt: number }>();
const eventCalendarCache = new Map<string, { value: EventCalendarResponse; expiresAt: number }>();
let monitoringSourcesCache: { value: MonitoringSourcesResponse; expiresAt: number } | null = null;
let monitoringSourcesPromise: Promise<MonitoringSourcesResponse> | null = null;
const eventsPromises = new Map<string, Promise<EventsResponse>>();
const tickerDataCache = new Map<string, { value: unknown; expiresAt: number }>();
const tickerDataPromises = new Map<string, Promise<unknown>>();
const serverPublicJsonCache = new Map<string, { value: unknown; expiresAt: number }>();
const serverInflightJsonRequests = new Map<string, Promise<unknown>>();
const SERVER_PUBLIC_CACHE_TTL_MS = 30_000;
const OUTCOME_LEDGER_CACHE_TTL_MS = 5 * 60 * 1000;
const SERVER_PLAN_CONFIG_CACHE_TTL_MS = 60_000;
const SERVER_PUBLIC_CACHE_MAX_ENTRIES = 512;
const SERVER_INFLIGHT_MAX_ENTRIES = 512;

function resetClientApiCaches() {
  if (typeof window === "undefined") return;
  meCache = null;
  mePromise = null;
  entitlementCache.clear();
  entitlementPromises.clear();
  searchSuggestCache.clear();
  searchSuggestPromises.clear();
  eventsCache.clear();
  eventsPromises.clear();
  tickerDataCache.clear();
  tickerDataPromises.clear();
  unreadCache = null;
  unreadPromise = null;
}

function createAbortError(): Error {
  if (typeof DOMException !== "undefined") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const error = new Error("The operation was aborted.");
  error.name = "AbortError";
  return error;
}

function raceWithAbort<T>(request: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return request;
  if (signal.aborted) return Promise.reject(createAbortError());
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(createAbortError());
    signal.addEventListener("abort", onAbort, { once: true });
    request.then(resolve, reject).finally(() => signal.removeEventListener("abort", onAbort));
  });
}

async function clientCachedJson<T>(
  cacheKey: string,
  signal: AbortSignal | undefined,
  request: (signal?: AbortSignal) => Promise<T>,
  ttlMs = CLIENT_CACHE_TTL_MS,
): Promise<T> {
  if (typeof window === "undefined") return request(signal);
  const now = Date.now();
  const cached = tickerDataCache.get(cacheKey);
  if (cached && cached.expiresAt > now) return cached.value as T;
  const pending = tickerDataPromises.get(cacheKey) as Promise<T> | undefined;
  if (pending) return raceWithAbort(pending, signal);

  const next = request()
    .then((response) => {
      tickerDataCache.set(cacheKey, { value: response, expiresAt: Date.now() + ttlMs });
      return response;
    })
    .finally(() => {
      tickerDataPromises.delete(cacheKey);
    });
  tickerDataPromises.set(cacheKey, next);
  return raceWithAbort(next, signal);
}

async function serverCachedJson<T>(
  cacheKey: string,
  request: () => Promise<T>,
  ttlMs = SERVER_PUBLIC_CACHE_TTL_MS,
): Promise<T> {
  if (typeof window !== "undefined") return request();

  const now = Date.now();
  const cached = serverPublicJsonCache.get(cacheKey);
  if (cached && cached.expiresAt > now) return cached.value as T;

  return serverInflightJson(`server-cache:${cacheKey}`, async () => {
    // Another request may have completed after this caller missed the cache.
    const refreshed = serverPublicJsonCache.get(cacheKey);
    if (refreshed && refreshed.expiresAt > Date.now()) return refreshed.value as T;

    const response = await request();
    while (serverPublicJsonCache.size >= SERVER_PUBLIC_CACHE_MAX_ENTRIES) {
      const oldestKey = serverPublicJsonCache.keys().next().value;
      if (!oldestKey) break;
      serverPublicJsonCache.delete(oldestKey);
    }
    serverPublicJsonCache.set(cacheKey, { value: response, expiresAt: Date.now() + ttlMs });
    return response;
  });
}

async function serverInflightJson<T>(
  key: string,
  request: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  if (typeof window !== "undefined") return request();
  if (signal?.aborted) return Promise.reject(createAbortError());
  const existing = serverInflightJsonRequests.get(key) as Promise<T> | undefined;
  if (existing) return raceWithAbort(existing, signal);

  while (serverInflightJsonRequests.size >= SERVER_INFLIGHT_MAX_ENTRIES) {
    const oldestKey = serverInflightJsonRequests.keys().next().value;
    if (!oldestKey) break;
    serverInflightJsonRequests.delete(oldestKey);
  }

  const next = request().finally(() => {
    serverInflightJsonRequests.delete(key);
  });
  serverInflightJsonRequests.set(key, next);
  return raceWithAbort(next, signal);
}

async function fetchJson<T>(url: string, init?: ApiRequestInit): Promise<T> {
  let response: Response;
  traceApiFetch(url, init);

  try {
    response = await fetch(url, requestInitWithEntitlements({ cache: "no-store", ...init }, url));
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Fetch failed for ${url}: ${message}`);
  }

  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new ApiError({ status: response.status, statusText: response.statusText, url, body: text });
  }
  if (response.status === 204) {
    throw new ApiError({ status: response.status, statusText: response.statusText || "No Content", url, body: "" });
  }

  return (await response.json()) as T;
}

async function fetchPublicJson<T>(url: string, init?: ApiRequestInit): Promise<T> {
  let response: Response;
  traceApiFetch(url, init);

  try {
    response = await fetch(url, withRequestAttribution({ cache: "no-store", ...init }, url));
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Fetch failed for ${url}: ${message}`);
  }

  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new ApiError({ status: response.status, statusText: response.statusText, url, body: text });
  }
  if (response.status === 204) {
    throw new ApiError({ status: response.status, statusText: response.statusText || "No Content", url, body: "" });
  }

  return (await response.json()) as T;
}

async function fetchSearchSuggestJson<T>(url: string, init?: ApiRequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch(url, { cache: "no-store", signal: init?.signal });
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Fetch failed for ${url}: ${message}`);
  }

  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new ApiError({ status: response.status, statusText: response.statusText, url, body: text });
  }

  return (await response.json()) as T;
}

async function fetchNoContent(url: string, init?: ApiRequestInit): Promise<void> {
  let response: Response;
  traceApiFetch(url, init);

  try {
    response = await fetch(url, requestInitWithEntitlements({ cache: "no-store", ...init }, url));
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Fetch failed for ${url}: ${message}`);
  }

  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new ApiError({ status: response.status, statusText: response.statusText, url, body: text });
  }
}


export type EventItem = {
  id: number;
  event_type: string;
  ts: string;
  symbol?: string | null;
  member_name?: string | null;
  member_bioguide_id?: string | null;
  chamber?: string | null;
  party?: string | null;
  trade_type?: string | null;
  ticker?: string | null;
  source?: string | null;
  headline?: string | null;
  summary?: string | null;
  url?: string | null;
  impact_score?: number | null;
  estimated_trade_value?: number | null;
  estimated_price?: number | null;
  estimated_shares?: number | null;
  current_price?: number | null;
  display_price?: number | null;
  reported_price?: number | null;
  reported_price_currency?: string | null;
  pnl_pct?: number | null;
  gain_loss_percent?: number | null;
  gain_loss_amount?: number | null;
  gain_loss_status?: string | null;
  gain_loss_as_of?: string | null;
  return_pct?: number | null;
  pnl_source?: string | null;
  outcome_status?: string | null;
  outcome_skip_reason?: string | null;
  outcome_methodology?: string | null;
  outcome_error?: string | null;
  price_basis?: string | null;
  smart_score?: number | null;
  smart_band?: string | null;
  symbol_net_30d?: number | null;
  member_net_30d?: number | null;
  confirmation_30d?: {
    congress_active_30d: boolean;
    insider_active_30d: boolean;
    congress_trade_count_30d: number;
    insider_trade_count_30d: number;
    insider_buy_count_30d: number;
    insider_sell_count_30d: number;
    cross_source_confirmed_30d: boolean;
    repeat_congress_30d: boolean;
    repeat_insider_30d: boolean;
  } | null;
  amount_min?: number | null;
  amount_max?: number | null;
  payload?: any;
};

export type EventsResponse = {
  items: EventItem[];
  next_cursor?: string | null;
  has_more?: boolean | null;
  limit?: number | null;
  offset?: number | null;
  total?: number | null;
  status?: "ok" | "loading" | "no_data" | "unavailable" | string;
  item_count?: number;
  window_days?: number | null;
  updated_at?: string | null;
};

export type { InsightsNewsResponse, MacroSnapshotResponse, NewsItem, PressReleasesResponse, SecFilingsResponse };

type TickerContentStatus = "ok" | "loading" | "no_data" | "unavailable" | string;

function recordFromPayload(payload: unknown): Record<string, unknown> {
  return payload && typeof payload === "object" && !Array.isArray(payload) ? payload as Record<string, unknown> : {};
}

function firstArrayValue(record: Record<string, unknown>, keys: string[]): unknown[] {
  for (const key of keys) {
    const value = record[key];
    if (Array.isArray(value)) return value;
    if (value && typeof value === "object" && !Array.isArray(value)) {
      const nested = value as Record<string, unknown>;
      if (Array.isArray(nested.items)) return nested.items;
      if (Array.isArray(nested.results)) return nested.results;
    }
  }
  return [];
}

function normalizeTickerContentStatus(rawStatus: unknown, itemCount: number): TickerContentStatus {
  const status = typeof rawStatus === "string" ? rawStatus.trim().toLowerCase() : "";
  if (status === "warming" || status === "pending") return "loading";
  if (status === "empty" || status === "no-data") return "no_data";
  if (status === "ok" || status === "loading" || status === "no_data" || status === "unavailable" || status === "stale" || status === "updating") return status;
  return itemCount > 0 ? "ok" : "no_data";
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function numberValue(value: unknown, fallback: number): number {
  return isFiniteNumber(value) ? value : fallback;
}

function normalizeTickerItemsResponse<TItem>(
  payload: unknown,
  options: {
    arrayKeys: string[];
    page: number;
    limit: number;
    windowDays?: number | null;
    emptyMessage: string;
  },
): {
  items: TItem[];
  status: TickerContentStatus;
  item_count: number;
  updated_at: string | null;
  message?: string | null;
  page: number;
  limit: number;
  has_next: boolean;
  window_days?: number | null;
} {
  const record = recordFromPayload(payload);
  const rawItems = Array.isArray(payload) ? payload : firstArrayValue(record, options.arrayKeys);
  const items = rawItems as TItem[];
  const itemCount = isFiniteNumber(record.item_count) ? record.item_count : items.length;
  const status = normalizeTickerContentStatus(record.status, itemCount);
  const message = typeof record.message === "string"
    ? record.message
    : status === "no_data"
      ? options.emptyMessage
      : undefined;
  return {
    ...record,
    items,
    status,
    item_count: itemCount,
    updated_at: typeof record.updated_at === "string" ? record.updated_at : typeof record.updatedAt === "string" ? record.updatedAt : null,
    message,
    page: numberValue(record.page, options.page),
    limit: numberValue(record.limit, options.limit),
    has_next: Boolean(record.has_next ?? record.hasNext),
    ...(options.windowDays !== undefined
      ? { window_days: numberValue(record.window_days, options.windowDays ?? 0) }
      : {}),
  };
}

function normalizeEventsResponse(payload: unknown, windowDays?: number | null): EventsResponse {
  const record = recordFromPayload(payload);
  const items = (Array.isArray(payload) ? payload : firstArrayValue(record, ["items", "events", "results", "data"])) as EventItem[];
  const itemCount = isFiniteNumber(record.item_count) ? record.item_count : items.length;
  return {
    ...record,
    items,
    status: normalizeTickerContentStatus(record.status, itemCount),
    item_count: itemCount,
    window_days: isFiniteNumber(record.window_days) ? record.window_days : windowDays ?? null,
    next_cursor: typeof record.next_cursor === "string" ? record.next_cursor : null,
    has_more: typeof record.has_more === "boolean" ? record.has_more : typeof record.hasMore === "boolean" ? record.hasMore : null,
    limit: isFiniteNumber(record.limit) ? record.limit : null,
    offset: isFiniteNumber(record.offset) ? record.offset : null,
    total: isFiniteNumber(record.total) ? record.total : null,
    updated_at: typeof record.updated_at === "string" ? record.updated_at : null,
  };
}

export type AlertTriggerType =
  | "cross_source_confirmation"
  | "smart_score_threshold"
  | "large_trade_threshold"
  | "congress_activity"
  | "insider_activity"
  | "government_contract"
  | "institutional_activity"
  | "price_volume"
  | "fundamentals"
  | "event_calendar"
  | "saved_screen_entry"
  | "monitor_state"
  | "news"
  | "press_releases";

export type EventCalendarScope = "watchlist";
export type EventCalendarKind = "economic" | "earnings" | "dividend" | "ipo" | "split";

export type EventCalendarItem = {
  id: string;
  kind: EventCalendarKind;
  date: string;
  datetime?: string | null;
  symbol?: string | null;
  company?: string | null;
  title: string;
  subtitle?: string | null;
  country?: string | null;
  exchange?: string | null;
  importance?: string | null;
  payload?: Record<string, unknown>;
};

export type EventCalendarResponse = {
  items: EventCalendarItem[];
  errors?: { kind: string; reason: string }[];
  status: "ok" | "partial" | "unavailable" | string;
  scope: EventCalendarScope;
  start: string;
  end: string;
  watchlist_symbols: string[];
};

export type NotificationSubscription = {
  id: number;
  email: string;
  source_type: "watchlist" | "saved_view" | "event_calendar";
  source_id: string;
  source_name: string;
  source_payload?: Record<string, unknown> | null;
  frequency: "daily";
  only_if_new: boolean;
  active: boolean;
  alert_triggers: AlertTriggerType[];
  min_smart_score?: number | null;
  large_trade_amount?: number | null;
  last_delivered_at?: string | null;
  created_at?: string | null;
  updated_at?: string | null;
};

export type NotificationSubscriptionPayload = {
  email?: string;
  source_type: "watchlist" | "saved_view" | "event_calendar";
  source_id: string;
  source_name: string;
  source_payload?: Record<string, unknown>;
  frequency?: "daily";
  only_if_new: boolean;
  active: boolean;
  alert_triggers: AlertTriggerType[];
  min_smart_score?: number | null;
  large_trade_amount?: number | null;
};

export type AccountUser = {
  id: number;
  user_display_id?: string | null;
  user_id_display?: string | null;
  email: string;
  original_email?: string | null;
  name?: string | null;
  first_name?: string | null;
  last_name?: string | null;
  country?: string | null;
  state_province?: string | null;
  postal_code?: string | null;
  city?: string | null;
  address_line1?: string | null;
  address_line2?: string | null;
  billing_location?: BillingLocation | null;
  billing_profile_complete?: boolean;
  billing_profile_missing_fields?: string[];
  auth_provider?: string | null;
  avatar_url?: string | null;
  role: "user" | "admin" | string;
  is_admin?: boolean;
  is_super_admin?: boolean;
  super_admin?: boolean;
  plan?: "free" | "premium" | string;
  status?: string;
  admin_flag?: string;
  entitlement_tier?: "free" | "premium" | "pro" | "admin";
  manual_tier_override?: "free" | "premium" | "pro" | null;
  monthly_price_override?: number | null;
  annual_price_override?: number | null;
  override_currency?: string | null;
  override_note?: string | null;
  subscription_price_amount?: number | null;
  billing_price_amount?: number | null;
  subscription_currency?: string | null;
  subscription_interval?: "monthly" | "annual" | null;
  billing_frequency?: "monthly" | "annual" | null;
  current_plan?: "free" | "premium" | "pro" | string | null;
  billing_interval?: "monthly" | "annual" | null;
  current_plan_amount_cents?: number | null;
  current_plan_currency?: string | null;
  current_plan_display?: string | null;
  total_paid_cents?: number | null;
  total_paid_currency?: string | null;
  total_paid_display?: string | null;
  last_payment_amount_cents?: number | null;
  last_payment_currency?: string | null;
  last_payment_display?: string | null;
  billing_price_source?: "stripe" | "billing" | "override" | "plan_default" | string | null;
  billing_price_display?: string | null;
  billing_interval_display?: string | null;
  billing_frequency_display?: string | null;
  subscription_status?: string | null;
  subscription_plan?: string | null;
  subscription_cancel_at_period_end?: boolean;
  access_expires_at?: string | null;
  is_suspended?: boolean;
  deleted_at?: string | null;
  deleted_by_user?: boolean;
  deletion_reason?: string | null;
  deletion_plan?: string | null;
  reactivation_expires_at?: string | null;
  reactivation_expired?: boolean;
  current_period_end?: string | null;
  subscription_state_label?: string | null;
  is_deleted?: boolean;
  email_verified_at?: string | null;
  email_verified?: boolean;
  email_verification_required?: boolean;
  created_at?: string | null;
  last_seen_at?: string | null;
  notifications?: AccountNotificationSettings;
};

export type BillingLocation = {
  first_name?: string | null;
  last_name?: string | null;
  country?: string | null;
  state_province?: string | null;
  postal_code?: string | null;
  city?: string | null;
  address_line1?: string | null;
  address_line2?: string | null;
};

export type AccountNotificationSettings = {
  top_stock_ideas_frequency?: "off" | "weekly" | "daily";
  alerts_enabled: boolean;
  email_notifications_enabled: boolean;
  watchlist_activity_notifications: boolean;
  signals_notifications: boolean;
};

export type AuthResponse = {
  authenticated: boolean;
  user: AccountUser;
  entitlements: Entitlements;
  return_to?: string;
  is_new_user?: boolean;
  email_verification_required?: boolean;
  dev_verification_url?: string;
};

export type PasswordResetConfirmResponse = {
  ok: boolean;
  authenticated: false;
  redirect_to?: string;
};

export type MeResponse = {
  user: AccountUser | null;
  entitlements: Entitlements;
};

export type AccountSettingsResponse = {
  user: AccountUser;
  notifications: AccountNotificationSettings;
};

export type StripeConfigStatus = {
  configured: boolean;
  billing_enabled?: boolean;
  overall?: {
    ready: boolean;
    status: "ready" | "not_ready" | string;
    missing_env_vars: string[];
  };
  checkout?: {
    ready: boolean;
    status: "ready" | "not_ready" | string;
    missing_env_vars: string[];
    selected_plan?: string | null;
    selected_interval?: string | null;
    selected_price_id?: string | null;
  };
  webhooks?: {
    ready: boolean;
    status: "ready" | "not_ready" | string;
    missing_env_vars: string[];
    recommended_events?: string[];
  };
  missing_env_vars?: string[];
  missing_price_env_vars?: string[];
  missing_price_ids?: string[];
  secret_key: "configured" | "missing";
  price_id: string;
  monthly_price_id?: string;
  annual_price_id?: string;
  premium_monthly_price_id?: string;
  premium_annual_price_id?: string;
  pro_monthly_price_id?: string;
  pro_annual_price_id?: string;
  price_ids?: {
    premium_monthly: string;
    premium_annual: string;
    pro_monthly: string;
    pro_annual: string;
  };
  price_env_vars?: {
    premium_monthly: string;
    premium_annual: string;
    pro_monthly: string;
    pro_annual: string;
  };
  prices?: Record<
    string,
    {
      label: string;
      tier: string;
      billing_interval: string;
      env_name: string;
      price_id: string;
      configured: boolean;
    }
  >;
  webhook_secret: "configured" | "missing";
  portal_return_url: string;
  success_url: string;
  cancel_url: string;
  webhook_url: string;
  webhook_events?: string[];
  notes: string;
};

export type FeatureGate = {
  feature_key: string;
  required_tier: "free" | "premium" | "pro";
  description?: string | null;
};

export type PlanLimit = {
  feature_key: string;
  tier: "free" | "premium" | "pro";
  limit_value: number;
  label?: string;
  unit_singular?: string;
  unit_plural?: string;
  sort_order?: number;
};

export type PlanPrice = {
  tier: "free" | "premium" | "pro";
  billing_interval: "monthly" | "annual";
  amount_cents: number;
  currency: string;
};

export type StripeTaxReadinessCheck = {
  key: string;
  label: string;
  status: "ready" | "missing" | "optional" | string;
  detail: string;
  required: boolean;
};

export type StripeTaxSettingsPayload = {
  automatic_tax_enabled: boolean;
  require_billing_address: boolean;
  product_tax_code?: string | null;
  price_tax_behavior: "unspecified" | "exclusive" | "inclusive";
};

export type StripeTaxConfig = StripeTaxSettingsPayload & {
  configured: boolean;
  stripe_tax_status: "ready" | "not_ready" | string;
  stripe_dashboard_status: string;
  price_id: string;
  price_configured: boolean;
  secret_key: "configured" | "missing";
  webhook_secret: "configured" | "missing";
  business_support: {
    configured: boolean;
    fields: Record<string, boolean>;
  };
  readiness: {
    automatic_tax_enabled: boolean;
    requires_customer_location: boolean;
    has_required_customer_location: boolean;
    missing_fields: string[];
    should_prompt_for_location: boolean;
    can_start_checkout: boolean;
    note: string;
  };
  checks: StripeTaxReadinessCheck[];
  notes: string;
};

export type PlanConfigFeature = {
  feature_key: string;
  label: string;
  kind: "feature" | "limit" | string;
  description: string;
  required_tier: "free" | "premium" | "pro";
  unit_singular?: string;
  unit_plural?: string;
  sort_order: number;
  limits: {
    free: number;
    premium: number;
    pro: number;
  };
};

export type PlanConfigTier = {
  tier: "free" | "premium" | "pro";
  name: string;
  description: string;
  limits: Record<string, number>;
  prices: Record<"monthly" | "annual", PlanPrice | undefined>;
};

export type PlanConfig = {
  tiers: PlanConfigTier[];
  features: PlanConfigFeature[];
  feature_gates: FeatureGate[];
  plan_limits: PlanLimit[];
  plan_prices: PlanPrice[];
};

export type AdminSettings = {
  stripe: StripeConfigStatus;
  stripe_tax: StripeTaxConfig;
  oauth: {
    google_client_id: string;
  };
  users: AccountUser[];
  users_limit?: number;
  users_truncated?: boolean;
  feature_gates: FeatureGate[];
  features: Record<string, { required_tier: "free" | "premium" | "pro"; description: string }>;
  plan_config: PlanConfig;
};

export type BacktestStrategyType = "watchlist" | "saved_screen" | "congress" | "insider" | "custom_tickers";
export type BacktestSourceScope = "all_congress" | "house" | "senate" | "member" | "member_list" | "all_insiders" | "insider";
export type BacktestContributionFrequency = "none" | "monthly" | "quarterly" | "annually";
export type BacktestRebalancingFrequency = "monthly" | "quarterly" | "semi_annually" | "annually";
export type BacktestBenchmarkSymbol = "SPY" | "QQQ" | "IWM" | "VT" | "SPY_TLT_60_40" | "BOGLEHEADS_3_FUND";
export type BacktestPortfolioModel = "disclosure_date" | "trade_date";

export type BacktestTickerInput = {
  symbol: string;
  allocation_pct?: number;
};

export type BacktestRunRequest = {
  strategy_type: BacktestStrategyType;
  watchlist_id?: number;
  saved_screen_id?: number;
  tickers?: string[] | BacktestTickerInput[];
  source_label?: string;
  source_scope?: BacktestSourceScope;
  member_id?: string;
  member_ids?: string[];
  insider_cik?: string;
  start_date: string;
  end_date: string;
  hold_days: 30 | 60 | 90 | 180 | 365;
  start_balance: number;
  contribution_amount: number;
  contribution_frequency: BacktestContributionFrequency;
  rebalancing_frequency: BacktestRebalancingFrequency;
  max_position_weight?: number;
  weighting: "equal";
  benchmark: BacktestBenchmarkSymbol;
  portfolio_model?: BacktestPortfolioModel;
  include_exempt_acquisitions?: boolean;
  buy_and_hold?: boolean;
};

export type BacktestSummary = {
  start_balance: number;
  ending_balance: number;
  benchmark_ending_balance: number;
  total_contributions: number;
  net_profit: number;
  strategy_return_pct: number;
  time_weighted_return_pct: number;
  benchmark_return_pct: number;
  alpha_pct: number;
  cagr_pct: number;
  sharpe_ratio: number | null;
  win_rate: number;
  max_drawdown_pct: number;
  volatility_pct: number;
  trade_count: number;
  positions_count: number;
  skipped_positions_count: number;
  skipped_reasons: string[];
  price_fallback_positions_count: number;
};

export type BacktestTimelinePoint = {
  date: string;
  strategy_value: number;
  benchmark_value: number;
  strategy_return_pct: number;
  benchmark_return_pct: number;
  active_positions: number;
  invested_pct: number;
  cash: number;
  daily_return_pct: number;
};

export type BacktestDiagnostics = {
  average_active_positions: number;
  max_active_positions: number;
  average_invested_pct: number;
  max_invested_pct: number;
  max_position_weight_observed: number;
  skipped_positions_count: number;
  skipped_reasons: string[];
  price_fallback_positions_count: number;
};

export type BacktestPosition = {
  symbol: string;
  entry_date: string;
  exit_date: string;
  entry_price: number;
  exit_price: number;
  return_pct: number;
  source_event_id?: number | null;
  source_label?: string | null;
  price_fallback_used?: boolean;
};

export type BacktestRunResponse = {
  benchmark_symbol?: BacktestBenchmarkSymbol | string;
  benchmark_label?: string;
  summary: BacktestSummary;
  timeline: BacktestTimelinePoint[];
  positions: BacktestPosition[];
  assumptions: string[];
  diagnostics?: BacktestDiagnostics | null;
};

export type BacktestPresetsResponse = {
  today: string;
  defaults: {
    benchmark: BacktestBenchmarkSymbol;
    weighting: "equal";
    hold_days: 90;
    lookback_days: number;
    start_balance: number;
    contribution_amount: number;
    contribution_frequency: BacktestContributionFrequency;
    rebalancing_frequency: BacktestRebalancingFrequency;
    max_position_weight: number;
  };
  access: {
    tier: "free" | "premium" | "pro" | "admin";
    can_run: boolean;
    signed_in: boolean;
  };
  strategy_types: { key: BacktestStrategyType; label: string }[];
  lookback_options: { days: number; label: string }[];
  hold_day_options: { days: 30 | 60 | 90 | 180 | 365; label: string }[];
  benchmark_options: { symbol: BacktestBenchmarkSymbol; label: string; components?: { symbol: string; weight: number }[] }[];
  contribution_frequency_options: { key: BacktestContributionFrequency; label: string }[];
  rebalancing_frequency_options: { key: BacktestRebalancingFrequency; label: string }[];
  source_scopes: {
    congress: { key: "all_congress" | "house" | "senate" | "member"; label: string }[];
    insider: { key: "all_insiders" | "insider"; label: string }[];
  };
  watchlists: { id: number; name: string; ticker_count: number }[];
  saved_screens: { id: number; name: string; last_refreshed_at?: string | null; updated_at?: string | null }[];
};

export type SalesLedgerPeriod =
  | "last_7_days"
  | "last_30_days"
  | "month_to_date"
  | "year_to_date"
  | "all_dates"
  | "current_month"
  | "current_quarter"
  | "current_year"
  | "last_month"
  | "last_quarter"
  | "last_year"
  | "custom";

export type BillingDocumentLinks = {
  invoice_number?: string | null;
  hosted_invoice_url?: string | null;
  invoice_pdf_url?: string | null;
  receipt_url?: string | null;
  has_stripe_document: boolean;
  fallback_message?: string | null;
};

export type BillingHistoryItem = {
  id: number;
  transaction_id: string;
  date_charged?: string | null;
  description: string;
  billing_period_type?: string | null;
  service_period_start?: string | null;
  service_period_end?: string | null;
  subtotal_amount?: number | null;
  tax_amount?: number | null;
  total_amount?: number | null;
  total_display: string;
  currency: string;
  status: string;
  refund_state: string;
  status_refund_state: string;
  documents: BillingDocumentLinks;
};

export type BillingHistoryResponse = {
  items: BillingHistoryItem[];
};

export type SalesLedgerSortBy = "date_charged" | "customer_name" | "gross_amount" | "country";
export type SalesLedgerSortDir = "asc" | "desc";

export type SalesLedgerParams = {
  period?: SalesLedgerPeriod;
  start_date?: string;
  end_date?: string;
  country?: string;
  sort_by?: SalesLedgerSortBy;
  sort_dir?: SalesLedgerSortDir;
  page?: number;
  page_size?: number;
};

export type SalesLedgerRow = {
  id: number;
  transaction_id: string;
  customer_name: string;
  date_charged?: string | null;
  description: string;
  country: string;
  state_province: string;
  net_revenue_amount: number;
  net_revenue_display: string;
  vat1_label: string;
  vat1_collected: number;
  vat1_collected_display: string;
  vat2_label: string;
  vat2_collected: number;
  vat2_collected_display: string;
  gross_amount: number;
  gross_amount_display: string;
  currency: string;
  status: string;
  refund_state: string;
  status_refund_state: string;
};

export type SalesLedgerResponse = {
  items: SalesLedgerRow[];
  page: number;
  page_size: number;
  total: number;
  total_pages: number;
  has_previous: boolean;
  has_next: boolean;
  filters: {
    period: SalesLedgerPeriod;
    start_date?: string | null;
    end_date?: string | null;
    country?: string | null;
  };
  sort: {
    sort_by: SalesLedgerSortBy;
    sort_dir: SalesLedgerSortDir;
  };
  summary: {
    net_revenue_amount: number;
    vat_collected: number;
    gross_amount: number;
  };
};

export type AdminReportsSummary = {
  active_free_users: number;
  active_premium_users: number;
  active_pro_users?: number;
  monthly_recurring_revenue: number;
  revenue_ytd: number;
  new_users_last_30_days: number;
  total_users: number;
  currency: string;
  generated_at: string;
  notes?: string[];
};

export type AdminUserPlanFilter = "all" | "free" | "premium" | "pro" | "admin";
export type AdminUserAdminFilter = "all" | "admin" | "non_admin";
export type AdminUserSortBy = "created_at" | "last_seen_at" | "email" | "name" | "country" | "plan" | "status";
export type AdminUserSortDir = "asc" | "desc";

export type AdminUsersParams = {
  search?: string;
  q?: string;
  plan?: AdminUserPlanFilter;
  status?: string;
  country?: string;
  admin?: AdminUserAdminFilter;
  sort_by?: AdminUserSortBy;
  sort_dir?: AdminUserSortDir;
  page?: number;
  page_size?: number;
};

export type AdminUsersResponse = {
  items: AccountUser[];
  page: number;
  page_size: number;
  total: number;
  total_pages: number;
  has_previous: boolean;
  has_next: boolean;
  filters: {
    plan: AdminUserPlanFilter;
    status?: string | null;
    country?: string | null;
    admin: AdminUserAdminFilter;
    search?: string | null;
  };
  sort: {
    sort_by: AdminUserSortBy;
    sort_dir: AdminUserSortDir;
  };
};

export type AdminPageAnalyticsPeriod = "24h" | "7d" | "30d";

export type AdminPageAnalyticsRow = {
  page: string;
  route_group: string;
  views: number;
  unique_users: number;
  accounts: number;
  sessions: number;
  views_without_session: number;
  authenticated_views: number;
  anonymous_views: number;
  auth_percent: number;
  paid_percent: number;
  pro_percent: number;
  mobile_percent: number;
  last_viewed_at?: string | null;
};

export type AdminPageAnalyticsResponse = {
  journey?: { sources: Array<{ source: string; sessions: number; stock_sessions: number; new_accounts: number; stock_before_signup: number; saved_accounts: number; returned_accounts: number; checkout_accounts: number; paid_accounts: number }>; attributed_new_accounts: number; unattributed_new_accounts: number; truncated: boolean; events_examined: number };
  period: AdminPageAnalyticsPeriod;
  generated_at: string;
  include_internal: boolean;
  totals: { views: number; accounts: number; sessions: number; views_without_session: number; pages: number };
  top_destinations: Array<{ page: string; views: number; accounts: number; sessions: number }>;
  event_reach: Array<{ event: string; events: number; accounts: number; sessions: number }>;
  accounts: { current_accounts: number; new_accounts: number; active_accounts: number; verified_new_accounts: number };
  payments: { live_paid_invoices: number; live_paying_accounts: number; current_accounts_with_payment: number; test_paid_invoices: number; unverified_paid_invoices: number; zero_paid_invoices: number; paid_invoices_with_refund: number; unmatched_live_paid_invoices: number };
  measurement: { production_enabled: boolean; ga4_secret_configured: boolean; heycatch_bridge_configured: boolean; excluded_account_count: number };
  top_pages: AdminPageAnalyticsRow[];
  low_usage_pages: AdminPageAnalyticsRow[];
  trend_by_day: Array<{ day: string; views: number }>;
};

export type AdminProviderUsageItem = {
  name: string;
  kind: string;
  count: number;
};

export type AdminProviderUsageEvent = {
  id?: number;
  provider: string;
  kind?: string;
  category?: string | null;
  endpoint?: string | null;
  symbol?: string | null;
  source?: string | null;
  route?: string | null;
  cache_status?: string | null;
  status_code?: string | number | null;
  success?: boolean;
  throttled?: boolean;
  error?: string | null;
  reason?: string | null;
  item_count?: number | null;
  budget_tier?: string | null;
  created_at?: string | null;
  ts?: string | null;
};

export type AdminEnrichmentQueueRow = {
  job_type: string;
  status?: string | null;
  reason?: string | null;
  error?: string | null;
  count?: number;
};

export type AdminProviderBudget = {
  plan_calls_per_minute?: number;
  soft_limit_per_minute?: number;
  hard_limit_per_minute?: number;
  throttle_limit_per_minute?: number;
  used_last_minute?: number;
  remaining_last_minute?: number;
  usage_pct?: number | null;
  soft_exceeded?: boolean;
  hard_exceeded?: boolean;
};

export type AdminProviderContentWrite = {
  category: string;
  symbol?: string | null;
  writes: number;
  items_written: number;
  latest_at?: string | null;
};

export type AdminProviderContentDiagnostic = {
  content_type: string;
  category: string;
  cache_hits: number;
  cache_misses: number;
  jobs_done: number;
  jobs_queued: number;
  jobs_failed: number;
  items_written: number;
  oldest_pending_at?: string | null;
};

export type AdminFredMacroCacheDiagnostic = {
  source: string;
  status: string;
  last_refresh_at?: string | null;
  missing_series: string[];
  stale_series: string[];
  error_series?: string[];
  error?: string | null;
  series: Array<{
    series_id: string;
    label?: string | null;
    block?: string | null;
    status?: string | null;
    cache_status?: string | null;
    last_refreshed_at?: string | null;
    latest_observation_date?: string | null;
    observation_count?: number;
    error?: string | null;
  }>;
};

export type AdminProviderUsageResponse = {
  provider: "fmp" | string;
  enabled: boolean;
  cache_mode: string;
  live_page_fetch_enabled: boolean;
  status: "ok" | "warning" | "critical";
  configured_calls_per_minute: number;
  plan_assumption?: {
    name?: string | null;
    calls_per_minute?: number | null;
  };
  calls_last_minute: number;
  calls_today: number;
  call_windows?: {
    last_1_min?: number;
    last_5_min?: number;
    last_1_hour?: number;
    last_24_hours?: number;
  };
  cache_hit_rate?: number | null;
  budget?: AdminProviderBudget;
  totals: {
    provider_calls: number;
    cache_hits: number;
    cache_misses: number;
    fallbacks: number;
    throttles: number;
    provider_errors: number;
  };
  top_routes: AdminProviderUsageItem[];
  top_categories: AdminProviderUsageItem[];
  reasons?: Array<{ reason: string; count: number }>;
  fallback_reasons?: Array<{ reason: string; count: number }>;
  content_writes?: AdminProviderContentWrite[];
  content_diagnostics?: AdminProviderContentDiagnostic[];
  fred_macro_cache?: AdminFredMacroCacheDiagnostic;
  warnings: string[];
  recommendation: string;
  recent_throttles: AdminProviderUsageEvent[];
  recent_errors: AdminProviderUsageEvent[];
  enrichment_queue?: {
    by_type_status: AdminEnrichmentQueueRow[];
    failed_by_reason: AdminEnrichmentQueueRow[];
    total_queued_count?: number;
    eligible_queued_count?: number;
    delayed_queued_count?: number;
    oldest_pending_job?: {
      id: number;
      job_type: string;
      symbol?: string | null;
      status: string;
      source?: string | null;
      reason?: string | null;
      created_at?: string | null;
      updated_at?: string | null;
    } | null;
    oldest_eligible_job?: {
      id: number;
      job_type: string;
      symbol?: string | null;
      status: string;
      source?: string | null;
      reason?: string | null;
      created_at?: string | null;
      updated_at?: string | null;
    } | null;
    oldest_pending_content_job?: {
      id: number;
      job_type: string;
      symbol?: string | null;
      status: string;
      source?: string | null;
      reason?: string | null;
      created_at?: string | null;
      updated_at?: string | null;
    } | null;
    recent_successes_by_type?: Array<{ job_type: string; count: number }>;
    recent: Array<{
      id: number;
      job_type: string;
      symbol?: string | null;
      date_key?: string | null;
      window_key?: string | null;
      status: string;
      attempts: number;
      max_attempts: number;
      source?: string | null;
      reason?: string | null;
      error?: string | null;
      next_run_at?: string | null;
      updated_at?: string | null;
    }>;
  };
  cache_coverage?: {
    fundamentals_rows?: number;
    fundamentals_ok_rows?: number;
    fundamentals_avg_volume_rows?: number;
    technical_price_history_symbols?: number;
  };
};

export type AdminDeleteUserResponse = {
  status: string;
  user_id: number;
  stripe_cleanup?: {
    status?: string | null;
    subscriptions_cancelled?: number;
    customer_deleted?: boolean;
    customer_retained?: boolean;
  };
};

export type AdminAiMarketingMode =
  | "ticker_thread_assist"
  | "congress_trade_angle"
  | "insider_buying_angle"
  | "unusual_signal_angle"
  | "pain_point_tool_alternative"
  | "manual_url_review"
  | "manual_research_input"
  | "x_chart_drop"
  | "reddit_research_thread"
  | "article_reactive_x"
  | "scheduled_x_campaign"
  | "x_reply_campaign";

export type AdminAiMarketingPlatform = "reddit" | "web_search_reddit" | "x_stub" | "x" | "linkedin" | "manual" | "other";
export type AdminAiMarketingRecency = "any" | "day" | "week" | "month" | string;
export type AdminAiMarketingStatus =
  | "new"
  | "draft"
  | "needs_review"
  | "emailed"
  | "opened"
  | "copied"
  | "approved"
  | "posted_manually"
  | "archived"
  | "rejected"
  | "dismissed"
  | "regeneration_needed"
  | "quality_failed";

export type AdminAiMarketingConfig = {
  openai_configured: boolean;
  openai_model: string;
  ai_growth_email_tone?: string | null;
  ai_growth_voice_characteristics?: string | null;
  openai_credits_left_usd?: number | null;
  openai_credits_starting_balance_usd?: number | null;
  openai_credits_spent_usd?: number | null;
  openai_credits_last_response_cost_usd?: number | null;
  openai_credits_last_model?: string | null;
  openai_credits_low_watermark_usd?: number | null;
  openai_credits_status?: "ok" | "low" | "missing" | "unavailable" | string;
  openai_credits_label?: string | null;
  openai_credits_source?: string | null;
  openai_credits_error?: string | null;
  fmp_articles_configured?: boolean;
  fmp_articles_status?: "missing" | "configured" | string;
  fmp_articles_missing?: string[];
  fmp_articles_provider?: string | null;
  reddit_configured: boolean;
  reddit_status?: "pending" | "missing" | "configured" | string;
  reddit_missing: string[];
  web_search_reddit_configured?: boolean;
  web_search_reddit_status?: "missing" | "configured" | string;
  web_search_reddit_provider?: string | null;
  web_search_reddit_missing?: string[];
  openai_web_search_configured?: boolean;
  openai_web_search_status?: "enabled" | "disabled" | string;
  openai_web_search_provider?: string | null;
  openai_web_search_missing?: string[];
  manual_text_status?: "available" | string;
  x_configured?: boolean;
  x_status: string;
  x_oauth_configured?: boolean;
  x_connected?: boolean;
  x_missing?: string[];
  x_handle?: string | null;
  x_posting_status?: "approve_posts_to_x" | "approval_only" | string;
  warnings: string[];
  recipient: string;
  settings?: Record<string, AdminAiMarketingSetting>;
};

export type AdminAiMarketingSetting = {
  key: string;
  label: string;
  is_secret: boolean;
  configured: boolean;
  source: "admin_settings" | "server_env" | "default" | "missing" | string;
  source_label: string;
  required_for: string;
  masked_value?: string | null;
  value?: string | null;
  updated_at?: string | null;
  deprecated_admin_setting?: boolean;
};

export type AdminAiMarketingSettingsResponse = {
  items: AdminAiMarketingSetting[];
  config: AdminAiMarketingConfig;
};

export type AdminAiMarketingSettingsTestResponse = {
  ok: boolean;
  message: string;
  model?: string;
  status_code?: number;
};

export type AdminAiMarketingCampaign = {
  id: number;
  name: string;
  display_name?: string;
  enabled: boolean;
  status?: "active" | "paused" | string;
  mode: AdminAiMarketingMode;
  campaign_type?: string;
  content_type?: string;
  schedule_config?: Record<string, unknown>;
  weekdays_only?: boolean;
  run_time?: string | null;
  timezone?: string;
  recipient_email?: string | null;
  source_type?: string | null;
  source_reference_id?: string | null;
  filters?: Record<string, unknown>;
  output_preferences?: Record<string, unknown>;
  created_by?: number | null;
  updated_by?: number | null;
  last_run_at?: string | null;
  next_run_at?: string | null;
  last_status?: string | null;
  recent_runs?: Array<{
    id: number;
    campaign_id: number;
    campaign_type: string;
    run_at?: string | null;
    status: string;
    candidates_considered: number;
    drafts_generated: number;
    emails_sent: number;
    failure_reason?: string | null;
    payload?: Record<string, unknown>;
  }>;
  legacy?: boolean;
  platforms: AdminAiMarketingPlatform[];
  keywords: string[];
  tickers: string[];
  subreddits: string[];
  query_templates: string[];
  minimum_relevance_score: number;
  max_items_per_run: number;
  max_drafts_per_day?: number;
  recency: AdminAiMarketingRecency;
  default_destination_page: string;
  include_disclosure: boolean;
  scheduled_digest_enabled: boolean;
  created_at?: string | null;
  updated_at?: string | null;
};

export type AdminAiMarketingCampaignPayload = Omit<AdminAiMarketingCampaign, "id" | "created_at" | "updated_at">;

export type AdminAiMarketingSuggestion = {
  id: number;
  opportunity_id: number;
  campaign_id?: number | null;
  model: string;
  relevance_score: number;
  spam_risk_score: number;
  detected_tickers: string[];
  intent: "question" | "complaint" | "trade_idea" | "tool_search" | "news_reaction" | "other";
  campaign_type?: string;
  content_type?: string;
  platform?: string;
  audience?: string;
  recommended_action: "reply" | "skip" | "monitor" | "draft_post" | "draft_ad";
  reply_angle:
    | "margin_analysis"
    | "ticker_context"
    | "congress_activity"
    | "insider_activity"
    | "government_contracts"
    | "screener_tool"
    | "general_market_context"
    | "other";
  content_angle?: string;
  value_added_insight: string;
  walnut_feature_to_mention: string;
  suggested_destination_url: string;
  suggested_reply: string;
  suggested_post?: string;
  suggested_ad_variants?: string[];
  alternate_hooks?: string[];
  title_options?: string[];
  disclosure_text?: string;
  assets?: AdminAiGrowthAsset[];
  alternate_reply_more_direct: string;
  short_reason: string;
  compliance_notes: string;
  prompt_version: string;
  created_at?: string | null;
};

export type AdminAiMarketingOpportunity = {
  id: number;
  campaign_id?: number | null;
  campaign_type?: string;
  content_type?: string;
  platform: AdminAiMarketingPlatform | string;
  source_platform?: string | null;
  source_provider?: string | null;
  source_id?: string | null;
  source_url: string;
  title: string;
  excerpt?: string | null;
  author?: string | null;
  community?: string | null;
  source_score?: number | null;
  comment_count?: number | null;
  source_created_at?: string | null;
  status: AdminAiMarketingStatus;
  ticker_theme?: string | null;
  recommended_action?: string | null;
  matched_keywords: string[];
  matched_tickers: string[];
  fit_score?: number | null;
  relevance_score?: number | null;
  spam_risk_score?: number | null;
  intent?: string | null;
  suggested_destination_url?: string | null;
  short_reason?: string | null;
  compliance_notes?: string | null;
  generated_content?: string | null;
  full_markdown?: string | null;
  alternate_versions?: Record<string, unknown>;
  quality_scores?: Record<string, number>;
  source_notes?: string[];
  missing_data_notes?: string[];
  assets?: AdminAiGrowthAsset[];
  posting_links?: Record<string, string | null>;
  metadata?: Record<string, unknown>;
  created_at?: string | null;
  updated_at?: string | null;
  last_seen_at?: string | null;
  emailed_at?: string | null;
  opened_at?: string | null;
  copied_at?: string | null;
  posted_manually_at?: string | null;
  suggestion?: AdminAiMarketingSuggestion | null;
};

export type AdminAiGrowthAsset = {
  title?: string;
  asset_type?: "image" | "chart" | "csv" | "pdf" | "screenshot" | "report" | string;
  url?: string;
  path?: string;
  reference?: string;
  thumbnail_url?: string;
  download_url?: string;
  suggested_caption?: string;
  source_data_notes?: string;
  template?: string;
  card_type?: string;
  tone?: string;
  card_spec?: Record<string, unknown>;
  width?: number;
  height?: number;
};

export type AdminAiMarketingCampaignsResponse = {
  items: AdminAiMarketingCampaign[];
  config: AdminAiMarketingConfig;
};

export type AdminAiMarketingOpportunitiesResponse = {
  items: AdminAiMarketingOpportunity[];
  config: AdminAiMarketingConfig;
};

export type AdminAiMarketingRunResponse = {
  status?: string;
  created: number;
  deduped: number;
  suggested: number;
  drafts_generated?: number;
  emails_sent?: number;
  candidates_considered?: number;
  articles_considered?: number;
  errors?: string[];
  warnings: string[];
  opportunities: AdminAiMarketingOpportunity[];
};

export type AdminAiMarketingManualResponse = {
  opportunity: AdminAiMarketingOpportunity;
  warning?: string | null;
};

export type AdminAiGrowthDraftPayload = {
  campaign_type: string;
  content_type?: string | null;
  source_platform?: string | null;
  title?: string | null;
  text?: string | null;
  ticker_theme?: string | null;
  destination_url?: string | null;
  audience?: string | null;
  tone?: string | null;
  assets?: AdminAiGrowthAsset[];
  inputs?: Record<string, unknown>;
  generate?: boolean;
};

export type AdminAiMarketingEmailDigestResponse = {
  to_email?: string;
  subject?: string;
  body_text?: string;
  body_html?: string;
  count: number;
  items: AdminAiMarketingOpportunity[];
  delivery?: AdminEmailDelivery;
  email_log?: {
    id: number;
    delivery_id?: number | null;
    to_email: string;
    subject: string;
    opportunity_ids: string[];
    status: string;
    created_at?: string | null;
    sent_at?: string | null;
  };
};

export type RedditAdDraftStatus = "draft" | "needs_review" | "approved" | "rejected" | "archived";

export type RedditAdVariation = {
  headline: string;
  primary_text: string;
  cta: string;
};

export type RedditAdGeneratedDraft = {
  headline: string;
  primary_text: string;
  short_description: string;
  cta: string;
  destination_url: string;
  suggested_subreddit_interests: string[];
  suggested_image_concept: string;
  optional_disclosure: string;
  variations: RedditAdVariation[];
  prompt_version?: string;
};

export type RedditAdComplianceWarning = {
  status: string;
  severity: "error" | "warning" | string;
  message: string;
};

export type RedditAdDraft = {
  id: number;
  status: RedditAdDraftStatus;
  campaign_objective: string;
  audience: string;
  geography: string;
  product_angle: string;
  plan: string;
  tone: string;
  destination: string;
  destination_url: string;
  ticker_symbols: string[];
  research_urls: string[];
  input_settings?: Record<string, unknown>;
  generated_draft: RedditAdGeneratedDraft;
  final_draft: RedditAdGeneratedDraft;
  compliance_warnings: RedditAdComplianceWarning[];
  creative_reference?: Record<string, unknown>;
  approver_email?: string | null;
  approved_at?: string | null;
  created_at?: string | null;
  updated_at?: string | null;
  reddit_ads_manager_url?: string;
  extension_open_url?: string;
};

export type RedditAdsOptions = {
  campaign_objectives: string[];
  audiences: string[];
  geographies: string[];
  product_angles: string[];
  plans: string[];
  tones: string[];
  destinations: string[];
  approved_walnut_domains: string[];
  reddit_ads_manager_url: string;
  official_logo: {
    path: string;
    sha256: string;
    extension_asset: string;
  };
};

export type RedditAdDraftPayload = {
  campaign_objective: string;
  audience: string;
  geography: string;
  custom_geography?: string;
  product_angle: string;
  plan: string;
  tone: string;
  destination: string;
  destination_url?: string;
  ticker_symbols?: string[];
  research_urls?: string[];
  creative_reference?: Record<string, unknown>;
  generate?: boolean;
};

export type AdminEmailTemplate = {
  id: number;
  template_key: string;
  name: string;
  category: string;
  from_name: string;
  from_email: string;
  reply_to?: string | null;
  subject: string;
  preheader?: string | null;
  body_text: string;
  body_html?: string | null;
  variables: string[];
  variables_json: string;
  enabled: boolean;
  created_at?: string | null;
  updated_at?: string | null;
};

export type AdminEmailTemplateUpdatePayload = Partial<{
  name: string;
  category: string;
  from_name: string;
  from_email: string;
  reply_to: string | null;
  subject: string;
  preheader: string | null;
  body_text: string;
  body_html: string | null;
  variables_json: string;
  enabled: boolean;
}>;

export type AdminEmailRendered = {
  subject: string;
  body_text: string;
  body_html?: string | null;
};

export type AdminEmailTemplatePreviewResponse = {
  template: AdminEmailTemplate;
  rendered: AdminEmailRendered;
};

export type AdminEmailDelivery = {
  id: number;
  user_id?: number | null;
  to_email: string;
  from_email?: string | null;
  template_key?: string | null;
  category?: string | null;
  subject?: string | null;
  provider?: string | null;
  provider_message_id?: string | null;
  status: string;
  idempotency_key?: string | null;
  error?: string | null;
  payload?: Record<string, unknown> | null;
  created_at?: string | null;
  sent_at?: string | null;
};

export type AdminDigestSendTestPayload = {
  user_id?: number | null;
  email?: string | null;
  watchlist_id?: number | null;
  since?: string | null;
  lookback_days?: number;
  force?: boolean;
};

export type AdminBillingStatementSendTestPayload = {
  user_id?: number | null;
  email?: string | null;
  period_start?: string | null;
  period_end?: string | null;
  force?: boolean;
};

export type AdminDigestSendResult = AdminEmailDelivery & {
  item_count?: number;
  items_count?: number;
  candidate_count?: number;
  qualified_count?: number;
  excluded_count?: number;
  excluded_reasons?: Record<string, number>;
  skip_reason?: string | null;
  window_start?: string | null;
  window_end?: string | null;
  rendered_preview?: {
    summary?: string;
    items_count?: number;
    sample_items?: Record<string, unknown>[];
    diagnostics?: {
      candidate_count?: number;
      qualified_count?: number;
      excluded_count?: number;
      excluded_reasons?: Record<string, number>;
    };
  };
};

export type AdminDigestRunNowPayload = {
  kind: "monitoring";
  lookback_days?: number;
  limit?: number;
  force?: boolean;
  dry_run?: boolean;
};

export type AdminDigestRunNowResponse = {
  kind: "monitoring";
  dry_run: boolean;
  force: boolean;
  lookback_days: number;
  limit: number;
  summary: {
    total: number;
    sent: number;
    log_only: number;
    queued: number;
    failed: number;
    skipped: number;
    would_send: number;
    item_count: number;
    candidate_count?: number;
    qualified_count?: number;
    excluded_count?: number;
    excluded_reasons?: Record<string, number>;
  };
  items: AdminDigestSendResult[];
};

export type AdminIntradayRunNowPayload = {
  lookback_minutes?: number;
  limit?: number;
  dry_run?: boolean;
  market_hours_only?: boolean;
};

export type AdminIntradayRunNowResponse = {
  dry_run: boolean;
  lookback_minutes: number;
  limit: number;
  market_hours_only: boolean;
  summary: {
    candidate_count: number;
    sent_count: number;
    skipped_count: number;
    would_send_count: number;
    failed_count: number;
    skip_reasons: Record<string, number>;
  };
  items: AdminDigestSendResult[];
};

export type AdminEmailDeliveriesResponse = {
  items: AdminEmailDelivery[];
  page: number;
  page_size: number;
  total: number;
  total_pages: number;
  filters?: {
    recipient?: string;
    status?: string;
    template_key?: string;
    date_window?: string;
  };
};

export async function getEntitlements(authToken?: string, options?: { source?: string }): Promise<Entitlements> {
  const cacheKey = authToken ? `token:${authToken}` : "cookie";
  if (typeof window !== "undefined") {
    const cached = entitlementCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) return cached.value;
    const pending = entitlementPromises.get(cacheKey);
    if (pending) return pending;
  }

  const request = (async () => {
    try {
      const entitlements = await fetchJson<Entitlements>(buildApiUrl("/api/entitlements"), {
        headers: authHeaders(authToken),
        source: options?.source ?? "unknown",
      });
      rememberEntitlements(entitlements);
      if (typeof window !== "undefined") {
        entitlementCache.set(cacheKey, { value: entitlements, expiresAt: Date.now() + CLIENT_CACHE_TTL_MS });
      }
      return entitlements;
    } catch (error) {
      if (error instanceof ApiError && (error.status === 500 || error.status === 503)) {
        return { ...defaultEntitlements, status: "temporarily_unavailable" };
      }
      throw error;
    } finally {
      if (typeof window !== "undefined") entitlementPromises.delete(cacheKey);
    }
  })();

  if (typeof window !== "undefined") entitlementPromises.set(cacheKey, request);
  return request;
}

export async function getBacktestPresets(authToken?: string): Promise<BacktestPresetsResponse> {
  return fetchJson<BacktestPresetsResponse>(buildApiUrl("/api/backtests/presets"), {
    headers: authHeaders(authToken),
    cache: "no-store",
    next: { revalidate: 0 },
  });
}

export async function runBacktest(payload: BacktestRunRequest, authToken?: string): Promise<BacktestRunResponse> {
  return fetchJson<BacktestRunResponse>(buildApiUrl("/api/backtests/run"), {
    method: "POST",
    headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
    body: JSON.stringify(payload),
  });
}

export async function login(payload: { email: string; password?: string; name?: string; admin_token?: string }): Promise<AuthResponse> {
  const response = await fetchJson<AuthResponse>(buildApiUrl("/api/auth/login"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  rememberAuthenticatedSession();
  rememberEntitlements(response.entitlements);
  setAnalyticsIdentity(response.user);
  identifyHeyCatchUser(response.user);
  trackEvent("signin_completed", { method: "password" });
  return response;
}

export async function verifyAuthenticatedSession(source = "auth-login"): Promise<MeResponse> {
  resetClientApiCaches();
  const response = await getMe({ force: true, source });
  if (!response.user) {
    forgetAuthenticatedSession();
    traceAuthClientDiagnostic(source, "unauthenticated", "post_login_auth_me_failed");
    throw new Error("We couldn't keep you signed in. Please try again.");
  }
  traceAuthClientDiagnostic(source, "authenticated", "post_login_auth_me_ok");
  rememberAuthenticatedSession();
  rememberEntitlements(response.entitlements);
  return response;
}

export type MarketingNotice = { label: string; details: string; version: string };
export type MarketingPreference = {
  account_id: number;
  notice: MarketingNotice | null;
  opted_in: boolean;
  can_opt_out: boolean;
  verified: boolean;
  revision: number;
};

export function getMarketingNotice() {
  return fetchJson<{ notice: MarketingNotice | null }>(buildApiUrl("/api/marketing/email-notice"), { cache: "no-store" });
}

export function getMarketingPreference() {
  return fetchJson<MarketingPreference>(buildApiUrl("/api/account/marketing-email"), { cache: "no-store" });
}

export function saveMarketingPreference(current: MarketingPreference, optedIn: boolean) {
  return fetchJson<MarketingPreference>(buildApiUrl("/api/account/marketing-email"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ account_id: current.account_id, opted_in: optedIn, revision: current.revision, version: optedIn ? current.notice?.version : null }),
  });
}

export async function register(payload: {
  marketing_notice?: string;
  first_name?: string;
  last_name?: string;
  email: string;
  password: string;
  country?: string;
  state_province?: string;
  postal_code?: string;
  city?: string;
  address_line1?: string;
  address_line2?: string;
}): Promise<AuthResponse> {
  const response = await fetchJson<AuthResponse>(buildApiUrl("/api/auth/register"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  rememberAuthenticatedSession();
  rememberEntitlements(response.entitlements);
  setAnalyticsIdentity(response.user);
  identifyHeyCatchUser(response.user);
  trackEvent(response.is_new_user === false ? "signin_completed" : "signup_completed", { method: "password" });
  return response;
}

export async function getGoogleAuthUrl(returnTo = "/?mode=all", marketingNotice?: string): Promise<{ authorization_url: string; state: string }> {
  if (marketingNotice) {
    return fetchJson(buildApiUrl("/api/auth/google/start"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ return_to: returnTo, marketing_notice: marketingNotice }),
    });
  }
  return fetchJson<{ authorization_url: string; state: string }>(
    buildApiUrl("/api/auth/google/start", { return_to: returnTo }),
  );
}

export async function completeGoogleSignIn(payload: {
  code: string;
  state: string;
  redirect_uri?: string;
}): Promise<AuthResponse> {
  const response = await fetchJson<AuthResponse>(buildApiUrl("/api/auth/google/callback"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  rememberAuthenticatedSession();
  rememberEntitlements(response.entitlements);
  setAnalyticsIdentity(response.user);
  identifyHeyCatchUser(response.user);
  trackEvent((response.is_new_user ? "signup_completed" : "signin_completed"), { method: "google" });
  return response;
}

export async function getMe(options?: { force?: boolean; source?: string }): Promise<MeResponse> {
  if (typeof window !== "undefined") {
    if (mePromise) return mePromise;
    if (!options?.force && meCache && meCache.expiresAt > Date.now()) return meCache.value;
  }

  const request = fetchJson<MeResponse>(buildApiUrl("/api/auth/me"), { source: options?.source ?? "unknown" })
    .then((response) => {
      rememberEntitlements(response.entitlements);
      if (typeof window !== "undefined") {
        setAnalyticsIdentity(response.user);
        if (response.user) identifyHeyCatchUser(response.user);
        meCache = { value: response, expiresAt: Date.now() + CLIENT_CACHE_TTL_MS };
        entitlementCache.set("cookie", { value: response.entitlements, expiresAt: Date.now() + CLIENT_CACHE_TTL_MS });
      }
      return response;
    })
    .finally(() => {
      if (typeof window !== "undefined") mePromise = null;
    });

  if (typeof window !== "undefined") mePromise = request;
  return request;
}

export async function logout(): Promise<void> {
  try {
    await fetchJson<{ status: string }>(buildApiUrl("/api/auth/logout"), { method: "POST" });
  } finally {
    forgetAuthenticatedSession();
    setAnalyticsIdentity(null);
    resetHeyCatchIdentity();
  }
}

export async function getAccountSettings(): Promise<AccountSettingsResponse> {
  return fetchJson<AccountSettingsResponse>(buildApiUrl("/api/account/settings"));
}

export async function updateAccountProfile(payload: {
  first_name: string;
  last_name: string;
  country: string;
  state_province?: string;
  postal_code: string;
  city: string;
  address_line1: string;
  address_line2?: string;
}): Promise<AccountUser> {
  return fetchJson<AccountUser>(buildApiUrl("/api/account/profile"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function updateAccountPassword(payload: {
  current_password: string;
  new_password: string;
  confirm_password: string;
}): Promise<{ status: string }> {
  return fetchJson<{ status: string }>(buildApiUrl("/api/account/password"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function updateAccountNotifications(
  payload: AccountNotificationSettings,
): Promise<AccountNotificationSettings> {
  return fetchJson<AccountNotificationSettings>(buildApiUrl("/api/account/notifications"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function updateTopIdeasPreference(frequency: "off" | "weekly" | "daily"): Promise<{frequency: string}> {
  return fetchJson(buildApiUrl("/api/account/top-ideas"), {
    method: "PATCH", headers: {"Content-Type": "application/json"}, body: JSON.stringify({frequency}),
  });
}

export async function deleteAccount(confirmation: string): Promise<{
  status: string;
  deleted_at?: string | null;
  reactivation_expires_at?: string | null;
  current_period_end?: string | null;
  is_paid?: boolean;
}> {
  const response = await fetchJson<{
    status: string;
    deleted_at?: string | null;
    reactivation_expires_at?: string | null;
    current_period_end?: string | null;
    is_paid?: boolean;
  }>(buildApiUrl("/api/account/delete"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirmation }),
  });
  forgetAuthenticatedSession();
  return response;
}

export async function reactivateAccount(token: string): Promise<{
  status: "reactivated" | "already_active";
  email?: string | null;
  subscription_plan?: string | null;
  subscription_cancel_at_period_end?: boolean;
  current_period_end?: string | null;
  entitlement_tier?: string | null;
}> {
  const response = await fetchPublicJson<{
    status: "reactivated" | "already_active";
    email?: string | null;
    subscription_plan?: string | null;
    subscription_cancel_at_period_end?: boolean;
    current_period_end?: string | null;
    entitlement_tier?: string | null;
  }>(
    buildApiUrl("/api/account/reactivate"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token }),
    },
  );
  resetClientApiCaches();
  notifyAuthChanged();
  return response;
}

export async function requestPasswordReset(email: string): Promise<{ status: string; message: string }> {
  return fetchJson(buildApiUrl("/api/auth/password-reset/request"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email }),
  });
}

export async function confirmPasswordReset(payload: { token: string; password: string; confirm_password: string }): Promise<PasswordResetConfirmResponse> {
  const response = await fetchJson<PasswordResetConfirmResponse>(buildApiUrl("/api/auth/password-reset/confirm"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  forgetAuthenticatedSession();
  return response;
}

export async function createCheckoutSession(
  billingInterval: "monthly" | "annual" = "monthly",
  plan: "premium" | "pro" = "premium",
  returnTo?: string | null,
  foundingMember = false,
): Promise<{ id?: string | null; url?: string | null }> {
  const response = await fetchJson<{ id?: string | null; url?: string | null }>(buildApiUrl("/api/billing/checkout-session"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ interval: billingInterval, plan, returnTo: returnTo || undefined, founding_member: foundingMember }),
  });
  if (response.url) trackEvent("checkout_started", { target_plan: plan, billing_interval: billingInterval, ...(foundingMember ? { placement: "founding_pricing" } : {}) }, await getGoogleAnalyticsContext());
  return response;
}

export async function createCustomerPortalSession(): Promise<{ url?: string | null }> {
  return fetchJson(buildApiUrl("/api/billing/customer-portal"), { method: "POST" });
}

export type BillingRefreshResponse = {
  status: string;
  message?: string;
  user?: AccountUser;
};

export async function refreshBillingSubscription(): Promise<BillingRefreshResponse> {
  const response = await fetchJson<BillingRefreshResponse>(
    buildApiUrl("/api/billing/refresh-subscription"),
    { method: "POST" },
  );
  resetClientApiCaches();
  notifyAuthChanged();
  return response;
}

export async function verifyEmail(token: string): Promise<{ status: "verified" | "already_verified" | string; email: string; email_verified_at?: string | null }> {
  const response = await fetchJson<{ status: "verified" | "already_verified" | string; email: string; email_verified_at?: string | null }>(
    buildApiUrl("/api/account/verify-email"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token }),
    },
  );
  resetClientApiCaches();
  notifyAuthChanged();
  return response;
}

export async function resendVerificationEmail(email?: string): Promise<{ status: string; message: string; email_verification_required?: boolean }> {
  return fetchJson(buildApiUrl("/api/account/resend-verification"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(email ? { email } : {}),
  });
}

export async function getAccountBillingHistory(limit = 25): Promise<BillingHistoryResponse> {
  return fetchJson<BillingHistoryResponse>(buildApiUrl("/api/account/billing/history", { limit }));
}

export async function getAdminSettings(): Promise<AdminSettings> {
  return fetchJson<AdminSettings>(buildApiUrl("/api/admin/settings", { include_users: 0 }), { source: "AdminSettings" });
}

export type StrategyPerformanceSnapshot = {
  period: string;
  asOfDate?: string | null;
  totalReturnPct?: number | null;
  cagrPct?: number | null;
  benchmarkReturnPct?: number | null;
  benchmarkCagrPct?: number | null;
  alphaCagrPct?: number | null;
  beta?: number | null;
  sharpe?: number | null;
  sortino?: number | null;
  maxDrawdownPct?: number | null;
  annualizedVolatilityPct?: number | null;
  winRatePct?: number | null;
  tradeCount?: number | null;
  independentSignalCount?: number | null;
  avgHoldings?: number | null;
  turnoverEvents?: number | null;
  rolling12mBeatingSpyPct?: number | null;
  walnutStrategyScore?: number | null;
  metrics?: Record<string, unknown>;
};

export type StrategyRunSummary = {
  id: number;
  runKey: string;
  runType: string;
  status: string;
  startedAt?: string | null;
  completedAt?: string | null;
  backtestStartDate?: string | null;
  backtestEndDate?: string | null;
  benchmark: string;
  methodologyVersion: string;
  codeVersion?: string | null;
  datasetVersions?: Record<string, unknown>;
  parameters?: Record<string, unknown>;
  universeHash?: string | null;
  universe?: Record<string, unknown>;
  executionTiming?: string | null;
  feesBpsPerSide?: number | null;
  slippageBpsPerSide?: number | null;
  metrics?: Record<string, unknown>;
  diagnostics?: Record<string, unknown>;
  walnutStrategyScore?: number | null;
  dataQualityConfidence: string;
  error?: string | null;
};

export type StrategyHolding = {
  symbol: string;
  companyName?: string | null;
  sector?: string | null;
  rank?: number | null;
  weightPct?: number | null;
  entryDate?: string | null;
  lastPrice?: number | null;
  returnPct?: number | null;
  sourceSignalCount?: number | null;
  sourceSignals?: Array<Record<string, unknown>>;
  payload?: Record<string, unknown>;
  asOfDate?: string | null;
  entryPrice?: number | null;
  priceAsOfDate?: string | null;
  priceStatus?: string;

};

export type StrategyEquityPoint = {
  date: string;
  strategyValue: number;
  benchmarkValue?: number | null;
  drawdownPct?: number | null;
  activeHoldings?: number | null;
  activeLots?: number | null;
  cash?: number | null;
};

export type StrategyDefinitionPayload = {
  id: number;
  slug: string;
  name: string;
  category: string;
  family?: string | null;
  status: string;
  accessTier: string;
  access?: {
    requiredTier: string;
    userTier: string;
    canAccess: boolean;
    locked: boolean;
  };
  isFeatured: boolean;
  sortOrder: number;
  shortDescription?: string | null;
  walnutTake?: string | null;
  methodology?: string | null;
  methodologyVersion: string;
  dataQualityConfidence: string;
  rule?: Record<string, unknown>;
  parameters?: Record<string, unknown>;
  universe?: Record<string, unknown>;
  tags?: string[];
  riskNotes?: string[];
  prospectiveActive?: boolean;
  publishedAt?: string | null;
  updatedAt?: string | null;
  latestRun?: StrategyRunSummary | null;
  performance?: StrategyPerformanceSnapshot | null;
};

export type StrategyDetailPayload = StrategyDefinitionPayload & {
  modelChart?: {
    source: string; status: string; startedOn?: string | null; through?: string | null;
    expectedThrough?: string | null; updatedAt?: string | null; assumptions?: string;
    staleMarkCount?: number; skippedRebalanceCount?: number; unfilledSymbolCount?: number; missingPriceCount?: number; points: StrategyEquityPoint[]; performance?: StrategyPerformanceSnapshot;
  } | null;
  monitoring?: { lastEvaluatedDate: string | null; lastExecutedAt: string | null; status: string; maxPositions: number | null; historicalPerformanceThrough: string | null };
  equityCurve?: StrategyEquityPoint[];
  currentHoldings?: StrategyHolding[];
  currentHoldingsCount?: number;
  currentHoldingsTotal?: number;
  currentHoldingsOffset?: number;
  holdingsSource?: "prospective_monitor" | "historical_backtest" | string;
  transactionHistory?: Array<{
    recordType: string;
    symbol?: string | null;
    tickerAtTime?: string | null;
    action?: string | null;
    status?: string | null;
    effectiveDate?: string | null;
    entryDate?: string | null;
    exitDate?: string | null;
    entryPrice?: number | null;
    exitPrice?: number | null;
    returnPct?: number | null;
    weightPct?: number | null;
    exitReason?: string | null;
    sourceType?: string | null;
    confidence?: string | null;
  }>;
  transactionHistoryTotal?: number;
  transactionHistoryOffset?: number;
  transactionHistoryStartDate?: string | null;
  reportedHoldings?: {
    status: "ok" | "unavailable" | string;
    memberId: string;
    source: string;
    reason?: string | null;
    report?: {
      documentId: string;
      filingYear: number;
      filingType?: string | null;
      filingDate?: string | null;
      reportUrl?: string | null;
    } | null;
    total: number;
    offset: number;
    visibleSymbols?: string[];
    valueLowerBound?: number | null;
    valueUpperBound?: number | null;
    estimatedNetWorth?: number | null;
    estimatedNetWorthIsConservative?: boolean;
    estimatedNetWorthMethod?: string | null;
    items: Array<{
      assetName: string;
      symbol?: string | null;
      owner?: string | null;
      assetType?: string | null;
      valueRange?: string | null;
      valueMin?: number | null;
      valueMax?: number | null;
    }>;
  } | null;
  strategyAccess?: {
    canViewCurrentHoldings: boolean;
    canFollow: boolean;
    requiredTier: "premium" | "pro" | string;
  };
};

export type StrategyVersionPayload = {
  id: number;
  strategyId: number;
  version: number;
  status: string;
  rules: Record<string, unknown>;
  parameters: Record<string, unknown>;
  universe: Record<string, unknown>;
  methodology?: string | null;
  effectiveFrom?: string | null;
  effectiveTo?: string | null;
  createdBy?: string | null;
  createdAt?: string | null;
};

export type StrategyVersionPreview = {
  strategyId: number;
  version: StrategyVersionPayload;
  mode: "dry_run";
  evaluationDate: string;
  availableAt: string;
  source: string;
  universeCount: number;
  qualifyingCount: number;
  candidates: Array<{
    symbol: string;
    weightPct: number;
    score?: number | null;
    sourceCount?: number | null;
    entryPrice?: number | null;
    qualificationSnapshot: Record<string, unknown>;
  }>;
};

export type StrategySchedulerStatus = {
  enabled: boolean;
  maxStrategiesPerRun: number;
  lastRun?: {
    status?: string;
    scheduledFor?: string;
    processed?: number;
    failed?: number;
    reason?: string;
  } | null;
};

export type StrategySubscription = {
  id: number;
  strategyId: number;
  isActive: boolean;
  emailEnabled: boolean;
  deliveryMode: "realtime" | "daily" | string;
  eventTypes: string[];
  createdAt?: string | null;
  updatedAt?: string | null;
};

export type StrategyEventDeliveryPayload = {
  id: number;
  strategySlug: string;
  strategyName: string;
  eventType: string;
  symbol?: string | null;
  recipientEmail: string;
  status: string;
  attempts: number;
  error?: string | null;
};

export type StrategyDeliveryWorkerStatus = {
  enabled: boolean;
  strategyEnabled: boolean;
  providerEnabled: boolean;
  maxAttempts: number;
  lastRun?: { status?: string; reason?: string } | null;
};

export type StrategyListResponse = {
  metadata: {
    period: string;
    sort: string;
    category?: string | null;
    includeDrafts?: boolean;
    categoryCounts?: Record<string, number>;
    count: number;
    storage: string;
  };
  items: StrategyDefinitionPayload[];
};

export async function getStrategies(params?: {
  category?: string;
  period?: string;
  sort?: string;
  authToken?: string | null;
}): Promise<StrategyListResponse> {
  return fetchJson<StrategyListResponse>(
    buildApiUrl("/api/strategies", {
      category: params?.category,
      period: params?.period,
      sort: params?.sort,
    }),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      headers: authHeaders(params?.authToken ?? undefined),
      source: "StrategiesDirectory",
    },
  );
}

export async function getStrategy(
  slug: string,
  params?: { period?: string; equityLimit?: number; holdingsOffset?: number; holdingsLimit?: number; historyOffset?: number; historyLimit?: number; reportedOffset?: number; reportedLimit?: number; authToken?: string | null },
): Promise<StrategyDetailPayload> {
  return fetchJson<StrategyDetailPayload>(
    buildApiUrl(`/api/strategies/${encodeURIComponent(slug)}`, {
      period: params?.period,
      equity_limit: params?.equityLimit,
      holdings_offset: params?.holdingsOffset,
      holdings_limit: params?.holdingsLimit,
      history_offset: params?.historyOffset,
      history_limit: params?.historyLimit,
      reported_offset: params?.reportedOffset,
      reported_limit: params?.reportedLimit,
    }),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      headers: authHeaders(params?.authToken ?? undefined),
      source: "StrategyDetail",
    },
  );
}

export async function getStrategySubscription(slug: string): Promise<{ subscription: StrategySubscription | null }> {
  return fetchJson<{ subscription: StrategySubscription | null }>(
    buildApiUrl(`/api/strategies/${encodeURIComponent(slug)}/subscription`),
    { cache: "no-store", source: "StrategyFollow" },
  );
}

export async function updateStrategySubscription(
  slug: string,
  payload: { email_enabled: boolean; delivery_mode: "daily"; event_types: string[] },
): Promise<{ subscription: StrategySubscription }> {
  return fetchJson<{ subscription: StrategySubscription }>(
    buildApiUrl(`/api/strategies/${encodeURIComponent(slug)}/subscription`),
    {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      source: "StrategyFollow",
    },
  );
}

export async function deleteStrategySubscription(slug: string): Promise<void> {
  return fetchNoContent(buildApiUrl(`/api/strategies/${encodeURIComponent(slug)}/subscription`), {
    method: "DELETE",
    source: "StrategyFollow",
  });
}

export async function getAdminStrategies(params?: {
  category?: string;
  period?: string;
  sort?: string;
  signal?: AbortSignal;
}): Promise<StrategyListResponse> {
  return fetchJson<StrategyListResponse>(
    buildApiUrl("/api/admin/strategies", {
      category: params?.category,
      period: params?.period,
      sort: params?.sort,
    }),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "AdminStrategies",
    },
  );
}

export async function getAdminStrategy(
  slug: string,
  params?: { period?: string; equityLimit?: number; signal?: AbortSignal },
): Promise<StrategyDetailPayload> {
  return fetchJson<StrategyDetailPayload>(
    buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}`, {
      period: params?.period,
      equity_limit: params?.equityLimit,
    }),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "AdminStrategyDetail",
    },
  );
}

export async function setAdminStrategyPublication(
  slug: string,
  published: boolean,
): Promise<StrategyDetailPayload> {
  return fetchJson<StrategyDetailPayload>(buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/publication`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ published }),
    source: "AdminStrategyPublication",
  });
}

export async function getAdminStrategyVersions(slug: string): Promise<{ strategyId: number; items: StrategyVersionPayload[] }> {
  return fetchJson<{ strategyId: number; items: StrategyVersionPayload[] }>(
    buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/versions`),
    { cache: "no-store", source: "AdminStrategyVersions" },
  );
}

export async function createAdminStrategyVersion(
  slug: string,
  payload: { rules: Record<string, unknown>; parameters?: Record<string, unknown>; universe?: Record<string, unknown>; methodology?: string | null; effective_from?: string | null },
): Promise<StrategyVersionPayload> {
  return fetchJson<StrategyVersionPayload>(buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/versions`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminStrategyVersions",
  });
}

export async function approveAdminStrategyVersion(slug: string, versionId: number): Promise<StrategyVersionPayload> {
  return fetchJson<StrategyVersionPayload>(buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/versions/${versionId}/approve`), {
    method: "POST",
    source: "AdminStrategyVersions",
  });
}

export async function activateAdminStrategyVersion(slug: string, versionId: number): Promise<StrategyVersionPayload> {
  return fetchJson<StrategyVersionPayload>(buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/versions/${versionId}/activate`), {
    method: "POST",
    source: "AdminStrategyVersions",
  });
}

export async function previewAdminStrategyVersion(slug: string, versionId: number, evaluationDate: string): Promise<StrategyVersionPreview> {
  return fetchJson<StrategyVersionPreview>(
    buildApiUrl(`/api/admin/strategies/${encodeURIComponent(slug)}/versions/${versionId}/preview`, { evaluation_date: evaluationDate }),
    { cache: "no-store", source: "AdminStrategyVersions" },
  );
}

export async function getAdminStrategySchedulerStatus(): Promise<StrategySchedulerStatus> {
  return fetchJson<StrategySchedulerStatus>(buildApiUrl("/api/admin/strategy-scheduler/status"), {
    cache: "no-store",
    source: "AdminStrategyScheduler",
  });
}

export async function getAdminStrategyDeliveries(slug?: string): Promise<{ items: StrategyEventDeliveryPayload[]; worker: StrategyDeliveryWorkerStatus }> {
  return fetchJson<{ items: StrategyEventDeliveryPayload[]; worker: StrategyDeliveryWorkerStatus }>(
    buildApiUrl("/api/admin/strategy-deliveries", { strategy_slug: slug, limit: 50 }),
    { cache: "no-store", source: "AdminStrategyDeliveries" },
  );
}

export async function runAdminStrategyOperation(operation: "evaluate" | "queue" | "deliver", limit = 50): Promise<{ operation: string; result: Record<string, unknown> }> {
  return fetchJson(buildApiUrl("/api/admin/strategy-operations/run"), { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ operation, limit }), source: "AdminStrategyOperations" });
}

export async function getAdminSalesLedger(params: SalesLedgerParams): Promise<SalesLedgerResponse> {
  return fetchJson<SalesLedgerResponse>(buildApiUrl("/api/admin/reports/sales-ledger", params));
}

export async function getAdminReportsSummary(): Promise<AdminReportsSummary> {
  return fetchJson<AdminReportsSummary>(buildApiUrl("/api/admin/reports/summary"));
}

export async function getAdminPageAnalytics(params: { period?: AdminPageAnalyticsPeriod; limit?: number; include_internal?: boolean }): Promise<AdminPageAnalyticsResponse> {
  return fetchJson<AdminPageAnalyticsResponse>(buildApiUrl("/api/admin/reports/page-analytics", {
    ...params, include_internal: params.include_internal ? "true" : "false",
  }));
}

export async function getAdminProviderUsageFmp(): Promise<AdminProviderUsageResponse> {
  return fetchJson<AdminProviderUsageResponse>(buildApiUrl("/api/admin/provider-usage/fmp"));
}

export async function getAdminAiMarketingCampaigns(): Promise<AdminAiMarketingCampaignsResponse> {
  return fetchJson<AdminAiMarketingCampaignsResponse>(buildApiUrl("/api/admin/ai-marketing/campaigns"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminAiMarketing",
  });
}

/** Uses the same session-aware API transport as all other internal Growth tools. */
export async function growthVideoRequest<T>(path = "", method = "GET", payload?: unknown): Promise<T> {
  return fetchJson<T>(buildApiUrl(`/api/admin/ai-growth/video${path}`), {
    method,
    cache: "no-store",
    source: "AdminAiMarketing",
    ...(payload === undefined ? {} : { headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) }),
  });
}

export async function getAdminAiMarketingSettings(): Promise<AdminAiMarketingSettingsResponse> {
  return fetchJson<AdminAiMarketingSettingsResponse>(buildApiUrl("/api/admin/ai-marketing/settings"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminAiMarketing",
  });
}

export async function updateAdminAiMarketingSettings(payload: {
  updates?: Record<string, string | null>;
  clear?: string[];
}): Promise<AdminAiMarketingSettingsResponse> {
  return fetchJson<AdminAiMarketingSettingsResponse>(buildApiUrl("/api/admin/ai-marketing/settings"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ updates: {}, clear: [], ...payload }),
    source: "AdminAiMarketing",
  });
}

export async function testAdminAiMarketingOpenAI(): Promise<AdminAiMarketingSettingsTestResponse> {
  return fetchJson<AdminAiMarketingSettingsTestResponse>(
    buildApiUrl("/api/admin/ai-marketing/settings/test-openai"),
    { method: "POST", source: "AdminAiMarketing" },
  );
}

export async function testAdminAiMarketingReddit(): Promise<AdminAiMarketingSettingsTestResponse> {
  return fetchJson<AdminAiMarketingSettingsTestResponse>(
    buildApiUrl("/api/admin/ai-marketing/settings/test-reddit"),
    { method: "POST", source: "AdminAiMarketing" },
  );
}

export async function createAdminAiMarketingCampaign(
  payload: AdminAiMarketingCampaignPayload,
): Promise<AdminAiMarketingCampaign> {
  return fetchJson<AdminAiMarketingCampaign>(buildApiUrl("/api/admin/ai-marketing/campaigns"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminAiMarketing",
  });
}

export async function updateAdminAiMarketingCampaign(
  campaignId: number,
  payload: Partial<AdminAiMarketingCampaignPayload>,
): Promise<AdminAiMarketingCampaign> {
  return fetchJson<AdminAiMarketingCampaign>(
    buildApiUrl(`/api/admin/ai-marketing/campaigns/${campaignId}`),
    {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      source: "AdminAiMarketing",
    },
  );
}

export async function deleteAdminAiMarketingCampaign(campaignId: number): Promise<{ ok: boolean; id: number }> {
  return fetchJson<{ ok: boolean; id: number }>(
    buildApiUrl(`/api/admin/ai-marketing/campaigns/${campaignId}`),
    { method: "DELETE", source: "AdminAiMarketing" },
  );
}

export async function runAdminAiMarketingCampaign(campaignId: number): Promise<AdminAiMarketingRunResponse> {
  return fetchJson<AdminAiMarketingRunResponse>(
    buildApiUrl(`/api/admin/ai-marketing/campaigns/${campaignId}/run`),
    { method: "POST", source: "AdminAiMarketing" },
  );
}

export async function getAdminAiMarketingOpportunities(params: {
  status?: string;
  campaign_id?: number;
  limit?: number;
} = {}): Promise<AdminAiMarketingOpportunitiesResponse> {
  return fetchJson<AdminAiMarketingOpportunitiesResponse>(
    buildApiUrl("/api/admin/ai-marketing/opportunities", params),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      source: "AdminAiMarketing",
    },
  );
}

export async function updateAdminAiMarketingOpportunity(
  opportunityId: number,
  payload: { status?: AdminAiMarketingStatus },
): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(
    buildApiUrl(`/api/admin/ai-marketing/opportunities/${opportunityId}`),
    {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      source: "AdminAiMarketing",
    },
  );
}

export async function analyzeAdminAiMarketingManualUrl(payload: {
  url?: string | null;
  text?: string | null;
  title?: string | null;
  source_platform?: string | null;
  ticker_theme?: string | null;
  desired_output_type?: string | null;
  destination_url?: string | null;
  campaign_type?: string | null;
  content_type?: string | null;
  campaign_id?: number | null;
  generate?: boolean;
}): Promise<AdminAiMarketingManualResponse> {
  return fetchJson<AdminAiMarketingManualResponse>(buildApiUrl("/api/admin/ai-marketing/manual-url"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminAiMarketing",
  });
}

export async function regenerateAdminAiMarketingSuggestion(opportunityId: number): Promise<AdminAiMarketingSuggestion> {
  return fetchJson<AdminAiMarketingSuggestion>(
    buildApiUrl(`/api/admin/ai-marketing/suggestions/${opportunityId}/regenerate`),
    { method: "POST", source: "AdminAiMarketing" },
  );
}

export async function sendAdminAiMarketingEmailDigest(payload: {
  send?: boolean;
  opportunity_ids?: number[] | null;
  statuses?: string[] | null;
  limit?: number;
}): Promise<AdminAiMarketingEmailDigestResponse> {
  return fetchJson<AdminAiMarketingEmailDigestResponse>(
    buildApiUrl("/api/admin/ai-marketing/email-digest"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      source: "AdminAiMarketing",
    },
  );
}

export async function getAdminUsers(params: AdminUsersParams): Promise<AdminUsersResponse> {
  return fetchJson<AdminUsersResponse>(buildApiUrl("/api/admin/users", params));
}

export function recordPageView(payload: { path: string; referrer_path?: string | null; title?: string | null }): void {
  sendAnalytics("page-view", { ...payload, properties: acquisitionProperties() });
}

export function recordProductEvent(payload: { ga_context?: GoogleAnalyticsContext; event_name: string; path?: string | null; properties?: Record<string, string | number | boolean | null> }): void {
  sendAnalytics("event", { ...payload, path: payload.path ?? (typeof window !== "undefined" ? window.location.pathname : "/") });
}

function sendAnalytics(kind: "page-view" | "event", payload: object): void {
  try {
    if (typeof window === "undefined" || !isProductionAnalyticsHost() || !hasPrivacyConsent("analytics")) return;
    const url = buildApiUrl(`/api/analytics/${kind}`);
    const body = JSON.stringify({ ...payload, session_id: analyticsSessionId(), event_id: window.crypto.randomUUID() });
    if (navigator.sendBeacon && navigator.sendBeacon(url, new Blob([body], { type: "application/json" }))) return;
    void fetch(url, { method: "POST", body, keepalive: true, credentials: "include", headers: { "Content-Type": "application/json" } }).catch(() => undefined);
  } catch { /* Analytics and optional browser storage must never block a workflow. */ }
}

export async function getAdminEmailTemplates(): Promise<{ items: AdminEmailTemplate[] }> {
  return fetchJson<{ items: AdminEmailTemplate[] }>(buildApiUrl("/api/admin/email/templates"));
}

export async function getAdminEmailTemplate(templateKey: string): Promise<AdminEmailTemplate> {
  return fetchJson<AdminEmailTemplate>(buildApiUrl(`/api/admin/email/templates/${encodeURIComponent(templateKey)}`));
}

export async function adminUpdateEmailTemplate(
  templateKey: string,
  payload: AdminEmailTemplateUpdatePayload,
): Promise<AdminEmailTemplate> {
  return fetchJson<AdminEmailTemplate>(buildApiUrl(`/api/admin/email/templates/${encodeURIComponent(templateKey)}`), {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function adminResetEmailTemplateDefault(templateKey: string): Promise<AdminEmailTemplate> {
  return fetchJson<AdminEmailTemplate>(
    buildApiUrl(`/api/admin/email/templates/${encodeURIComponent(templateKey)}/reset-default`),
    {
      method: "POST",
    },
  );
}

export async function adminResetEmailTemplateDefaults(templateKeys?: string[]): Promise<{ items: AdminEmailTemplate[] }> {
  return fetchJson<{ items: AdminEmailTemplate[] }>(buildApiUrl("/api/admin/email/templates/reset-defaults"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ template_keys: templateKeys ?? null }),
  });
}

export async function adminPreviewEmailTemplate(
  templateKey: string,
  context: Record<string, unknown>,
): Promise<AdminEmailTemplatePreviewResponse> {
  return fetchJson<AdminEmailTemplatePreviewResponse>(
    buildApiUrl(`/api/admin/email/templates/${encodeURIComponent(templateKey)}/preview`),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ context }),
    },
  );
}

export async function adminSendTestEmailTemplate(
  templateKey: string,
  payload: { to_email?: string | null; context?: Record<string, unknown> },
): Promise<AdminEmailDelivery> {
  return fetchJson<AdminEmailDelivery>(
    buildApiUrl(`/api/admin/email/templates/${encodeURIComponent(templateKey)}/send-test`),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ context: {}, ...payload }),
    },
  );
}

export async function adminSendDigestTest(
  kind: "watchlist_activity" | "monitoring" | "signals",
  payload: AdminDigestSendTestPayload,
): Promise<AdminDigestSendResult> {
  const pathByKind = {
    watchlist_activity: "/api/admin/email/digests/watchlist-activity/send-test",
    monitoring: "/api/admin/email/digests/monitoring/send-test",
    signals: "/api/admin/email/digests/signals/send-test",
  };
  return fetchJson<AdminDigestSendResult>(buildApiUrl(pathByKind[kind]), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function adminRunEmailDigestsNow(payload: AdminDigestRunNowPayload): Promise<AdminDigestRunNowResponse> {
  return fetchJson<AdminDigestRunNowResponse>(buildApiUrl("/api/admin/email/digests/run-now"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function adminRunIntradayEmailAlertsNow(
  payload: AdminIntradayRunNowPayload,
): Promise<AdminIntradayRunNowResponse> {
  return fetchJson<AdminIntradayRunNowResponse>(buildApiUrl("/api/admin/email/intraday/run-now"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function adminSendMonthlyStatementTest(
  payload: AdminBillingStatementSendTestPayload,
): Promise<AdminDigestSendResult> {
  return fetchJson<AdminDigestSendResult>(buildApiUrl("/api/admin/email/billing/monthly-statement/send-test"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function getAdminEmailDeliveries(params: {
  status?: string;
  template_key?: string;
  recipient?: string;
  date_window?: string;
  page?: number;
  page_size?: number;
} = {}): Promise<AdminEmailDeliveriesResponse> {
  return fetchJson<AdminEmailDeliveriesResponse>(buildApiUrl("/api/admin/email/deliveries", params));
}

export async function downloadAdminSalesLedger(
  format: "xlsx" | "pdf",
  params: SalesLedgerParams,
): Promise<{ blob: Blob; filename: string }> {
  const response = await fetch(
    buildApiUrl(`/api/admin/reports/sales-ledger/export.${format}`, params),
    requestInitWithEntitlements({ cache: "no-store" }),
  );
  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new Error(`Export failed with HTTP ${response.status}${text ? `: ${text.slice(0, 500)}` : ""}`);
  }
  const disposition = response.headers.get("Content-Disposition") ?? "";
  const match = disposition.match(/filename="?([^";]+)"?/i);
  return {
    blob: await response.blob(),
    filename: match?.[1] ?? `sales-ledger.${format}`,
  };
}

export async function downloadFeedExport(
  format: "csv" | "xlsx" | "pdf", rows: string[][],
): Promise<{ blob: Blob; filename: string }> {
  const response = await fetch(buildApiUrl(`/api/events/export.${format}`), requestInitWithEntitlements({
    method: "POST", cache: "no-store",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ rows }),
  }));
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new Error(typeof body?.detail === "string" ? body.detail : "Export failed. Please try again.");
  }
  return { blob: await response.blob(), filename: `walnut-feed-${new Date().toISOString().slice(0, 10)}.${format}` };
}

export async function downloadAdminUsers(
  format: "xlsx" | "pdf",
  params: AdminUsersParams,
): Promise<{ blob: Blob; filename: string }> {
  const response = await fetch(
    buildApiUrl(`/api/admin/users/export.${format}`, params),
    requestInitWithEntitlements({ cache: "no-store" }),
  );
  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new Error(`Export failed with HTTP ${response.status}${text ? `: ${text.slice(0, 500)}` : ""}`);
  }
  const disposition = response.headers.get("Content-Disposition") ?? "";
  const match = disposition.match(/filename="?([^";]+)"?/i);
  return {
    blob: await response.blob(),
    filename: match?.[1] ?? `admin-users.${format}`,
  };
}

export async function downloadScreenerCsv(
  params: Record<string, string | number | null | undefined>,
  filenamePrefix = "screener",
): Promise<{ blob: Blob; filename: string; rowCap: number | null; exportedRows: number | null }> {
  const exportParams: QueryParams = { filename_prefix: filenamePrefix };
  Object.entries(params).forEach(([key, value]) => {
    if (key === "page" || key === "page_size") return;
    exportParams[key] = value;
  });
  const response = await fetch(buildApiUrl("/api/screener/export.csv", exportParams), requestInitWithEntitlements({ cache: "no-store" }));
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const detail = body?.detail;
    if (typeof detail?.message === "string") {
      throw new Error(detail.message);
    }
    if (typeof detail === "string") {
      throw new Error(detail);
    }
    const text = await response.text().catch(() => "");
    throw new Error(`Export failed with HTTP ${response.status}${text ? `: ${text.slice(0, 500)}` : ""}`);
  }
  const disposition = response.headers.get("Content-Disposition") ?? "";
  const match = disposition.match(/filename="?([^";]+)"?/i);
  const rowCapHeader = response.headers.get("X-Screener-Export-Row-Cap");
  const exportedRowsHeader = response.headers.get("X-Screener-Exported-Rows");
  return {
    blob: await response.blob(),
    filename: match?.[1] ?? "screener.csv",
    rowCap: rowCapHeader ? Number(rowCapHeader) : null,
    exportedRows: exportedRowsHeader ? Number(exportedRowsHeader) : null,
  };
}

export async function adminUpdateOAuthSettings(googleClientId: string): Promise<{ google_client_id: string }> {
  return fetchJson<{ google_client_id: string }>(buildApiUrl("/api/admin/settings/oauth"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ google_client_id: googleClientId }),
  });
}

export async function adminUpdateStripeTaxSettings(payload: StripeTaxSettingsPayload): Promise<StripeTaxConfig> {
  return fetchJson<StripeTaxConfig>(buildApiUrl("/api/admin/settings/stripe-tax"), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function getPlanConfig(): Promise<PlanConfig> {
  const url = buildApiUrl("/api/plan-config");
  return serverCachedJson(
    `plan-config:${url}`,
    () => fetchPublicJson<PlanConfig>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      headers: { "Cache-Control": "no-cache" },
      source: "PlanConfig",
      routeFamily: "plan-config",
    }),
    SERVER_PLAN_CONFIG_CACHE_TTL_MS,
  );
}

export type AdminPlanPriceMode = "default" | "custom" | "free_admin_grant";

export type AdminPlanPricePayload = {
  price_mode?: AdminPlanPriceMode | null;
  custom_price?: {
    amount_cents: number;
    currency: string;
    interval: "month" | "year" | "monthly" | "annual";
  } | null;
};

export async function adminSetPremium(userId: number, tier: "free" | "premium" | "pro" | null, price?: AdminPlanPricePayload): Promise<AccountUser> {
  return fetchJson<AccountUser>(buildApiUrl(`/api/admin/users/${userId}/premium`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ tier, ...(price || {}) }),
  });
}

export async function adminSuspendUser(userId: number, suspended: boolean): Promise<AccountUser> {
  return fetchJson<AccountUser>(buildApiUrl(`/api/admin/users/${userId}/suspend`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ suspended }),
  });
}

export async function adminSendPasswordReset(userId: number): Promise<{ status: string }> {
  return fetchJson<{ status: string }>(buildApiUrl(`/api/admin/users/${userId}/send-password-reset`), {
    method: "POST",
  });
}

export async function adminDeleteUser(userId: number, deleteStripeCustomer = true): Promise<AdminDeleteUserResponse> {
  return fetchJson<AdminDeleteUserResponse>(buildApiUrl(`/api/admin/users/${userId}`, { delete_stripe_customer: deleteStripeCustomer ? "true" : "false" }), { method: "DELETE" });
}

export async function adminUpdateFeatureGate(featureKey: string, requiredTier: "free" | "premium" | "pro"): Promise<FeatureGate> {
  return fetchJson<FeatureGate>(buildApiUrl(`/api/admin/feature-gates/${featureKey}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ required_tier: requiredTier }),
  });
}

export async function adminUpdatePlanLimit(featureKey: string, tier: "free" | "premium" | "pro", limitValue: number): Promise<PlanLimit> {
  return fetchJson<PlanLimit>(buildApiUrl(`/api/admin/plan-limits/${featureKey}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ tier, limit_value: limitValue }),
  });
}

export async function adminUpdatePlanPrice(
  tier: "free" | "premium" | "pro",
  billingInterval: "monthly" | "annual",
  amountCents: number,
  currency = "USD",
): Promise<PlanPrice> {
  return fetchJson<PlanPrice>(buildApiUrl(`/api/admin/plan-prices/${tier}/${billingInterval}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ amount_cents: amountCents, currency }),
  });
}

export type PriceOverridePayload = {
  monthly_price_override?: number | null;
  annual_price_override?: number | null;
  override_currency?: string | null;
  override_note?: string | null;
};

export async function adminSetUserPriceOverride(userId: number, payload: PriceOverridePayload): Promise<AccountUser> {
  return fetchJson<AccountUser>(buildApiUrl(`/api/admin/users/${userId}/price-override`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function adminClearUserPriceOverride(userId: number): Promise<AccountUser> {
  return fetchJson<AccountUser>(buildApiUrl(`/api/admin/users/${userId}/price-override`), {
    method: "DELETE",
  });
}

export async function adminBatchUpdateUsers(payload: {
  user_ids: number[];
  tier?: "free" | "premium" | "pro" | null;
  suspended?: boolean | null;
  price_override?: PriceOverridePayload | null;
  clear_price_override?: boolean;
  price_mode?: AdminPlanPriceMode | null;
  custom_price?: AdminPlanPricePayload["custom_price"];
}): Promise<{ status: string; updated: number; items: AccountUser[] }> {
  return fetchJson(buildApiUrl("/api/admin/users/batch"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}


export type SymbolSuggestion = {
  symbol: string;
  name?: string | null;
  type?: "ticker" | "government_agency";
  id?: string | null;
  label?: string | null;
  subtitle?: string | null;
  route?: string | null;
};

export type SymbolSuggestResponse = {
  items: SymbolSuggestion[];
};

export type SearchSuggestKind = "ticker" | "member" | "insider" | "agency" | "institution" | "event";

export type SeoSnapshotEntityType = "ticker" | "member" | "insider";
export type SeoSnapshotLink = { label: string; href: string };
export type SeoSnapshotSection = { heading: string; body: string };
export type SeoEntitySnapshot = {
  entity_type: SeoSnapshotEntityType;
  entity_key: string;
  canonical_path: string;
  title: string;
  meta_description: string;
  indexable: boolean;
  payload: Record<string, unknown> & {
    sections?: SeoSnapshotSection[];
    links?: SeoSnapshotLink[];
    recent_activity?: Record<string, unknown>[];
  };
  content_hash?: string | null;
  schema_version: number;
  data_as_of?: string | null;
  generated_at?: string | null;
  updated_at?: string | null;
};
export type SeoSnapshotResponse = {
  status: "ok" | "missing";
  entity_type: SeoSnapshotEntityType;
  entity_key: string;
  snapshot: SeoEntitySnapshot | null;
};
export type SeoSnapshotIndexResponse = {
  status: "ok";
  entity_type: SeoSnapshotEntityType;
  items: SeoEntitySnapshot[];
};

export type SearchSuggestResult = {
  kind: SearchSuggestKind;
  id: string;
  symbol?: string | null;
  label: string;
  subtitle?: string | null;
  href: string;
};

export type SearchSuggestResponse = {
  items: SearchSuggestResult[];
  results?: SearchSuggestResult[];
  query?: string;
};

export type SuggestResponse = {
  items: string[];
};

export type MemberInsiderSuggestion = {
  label: string;
  value: string;
  category: "congress" | "insider";
  bioguide_id?: string | null;
  party?: string | null;
  state?: string | null;
  chamber?: string | null;
  reporting_cik?: string | null;
  symbol?: string | null;
  company_name?: string | null;
  role?: string | null;
};

export type MemberInsiderSuggestResponse = {
  items: MemberInsiderSuggestion[];
};

export type FeedNameSuggestion = Omit<MemberInsiderSuggestion, "category"> & {
  category: "congress" | "insider" | "department" | "institution";
  route?: string | null;
  subtitle?: string | null;
  institution_cik?: string | null;
};

export type FeedNameSuggestResponse = {
  items: FeedNameSuggestion[];
};

export type GlobalSearchResult = {
  type: "ticker" | "member" | "insider" | "government_agency" | "institution" | "event";
  id: string;
  label: string;
  subtitle?: string | null;
  symbol?: string | null;
  route: string;
  score?: number | null;
};

export type GlobalSearchResponse = {
  results: GlobalSearchResult[];
};

export type TickerPriceHistoryPoint = {
  date: string;
  close: number;
};

export type TickerPriceHistoryResponse = {
  symbol: string;
  days: number;
  start_date: string;
  end_date: string;
  points: TickerPriceHistoryPoint[];
};

export type TickerChartMarkerKind =
  | "congress"
  | "insider"
  | "signals"
  | "government_contract"
  | "institutional"
  | "analyst";

export type TickerChartMarkerMeta = {
  agency?: string | null;
  amount?: number | null;
  description?: string | null;
  event_subtype?: string | null;
  report_date?: string | null;
  modification_number?: string | null;
  action_type?: string | null;
  transaction_date?: string | null;
  filing_date?: string | null;
  shares?: number | null;
  value?: number | null;
  price?: number | null;
  signal_score?: number | null;
  signal_label?: string | null;
  source_event_id?: number | null;
  grading_company?: string | null;
  analyst_name?: string | null;
  previous_grade?: string | null;
  new_grade?: string | null;
  provider_action?: string | null;
  published_date?: string | null;
};

export type TickerChartMarker = {
  id: string;
  event_id?: number | null;
  kind: TickerChartMarkerKind;
  date: string;
  actor: string;
  action: string;
  side?: "buy" | "sell" | string | null;
  amount_min?: number | null;
  amount_max?: number | null;
  detail?: string | null;
  score?: number | null;
  band?: string | null;
  label?: string | null;
  meta?: TickerChartMarkerMeta | null;
};

export type TickerChartQuote = {
  market_session?: "regular" | "pre_market" | "after_hours" | "closed" | null;
  previous_close_date?: string | null;
  regular_session_price?: number | null;
  regular_session_date?: string | null;
  extended_hours_change?: number | null;
  extended_hours_change_pct?: number | null;
  is_delayed?: boolean | null;
  delay_minutes?: number | null;
  price_kind?: string | null;
  current_price: number | null;
  latest_close?: number | null;
  previous_close?: number | null;
  day_change: number | null;
  day_change_pct: number | null;
  market_cap: number | null;
  day_volume: number | null;
  average_volume: number | null;
  trailing_pe: number | null;
  beta: number | null;
  asof?: string | null;
  source_freshness?: {
    price_source?: string | null;
    latest_date?: string | null;
  } | null;
};

/** Lightweight public cached quote, separate from completed daily chart bars. */
export async function getTickerMarketQuote(symbol: string, signal?: AbortSignal): Promise<import("./tickerHeaderPrice").MarketQuote | null> {
  const response = await fetchPublicJson<{ items?: import("./tickerHeaderPrice").MarketQuote[] }>(
    buildApiUrl(`/api/market/quotes?symbols=${encodeURIComponent(symbol)}`),
    { cache: "no-store", signal, source: "TickerPriceHeader" },
  );
  return Array.isArray(response.items) ? response.items.find((quote) => quote.symbol === symbol) ?? null : null;
}

export type TickerChartVolumePoint = {
  date: string;
  volume: number;
};

export type TickerChartCandlePoint = {
  date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume?: number | null;
};

export type TickerChartFreshness = {
  status: "ok" | "stale" | "unavailable" | string;
  is_stale: boolean;
  latest_date: string | null;
  expected_latest_date: string | null;
  refresh_attempted?: boolean;
  message?: string | null;
};

export type TickerChartBundle = {
  symbol: string | null;
  company_name?: string | null;
  resolution: "daily" | "1min";
  days: number;
  status?: "ok" | "loading" | "no_data" | "unavailable" | "stale" | "updating" | string;
  start_date: string | null;
  end_date: string | null;
  points?: TickerPriceHistoryPoint[];
  point_count?: number;
  requested_days?: number;
  updated_at?: string | null;
  prices: TickerPriceHistoryPoint[];
  volumes?: TickerChartVolumePoint[];
  candles?: TickerChartCandlePoint[];
  benchmark: {
    symbol: string;
    label: string;
    points: TickerPriceHistoryPoint[];
  };
  markers: TickerChartMarker[];
  quote: TickerChartQuote;
  freshness?: TickerChartFreshness;
  benchmark_freshness?: TickerChartFreshness;
  analystConsensusHistory?: TickerAnalystConsensusHistoryResponse | null;
  analystConsensusEvents?: TickerAnalystConsensusEventsResponse | null;
  message?: string | null;
  available_symbols?: string[];
};

export type TickerHydrationState = "ok" | "missing" | "loading" | "unavailable" | string;

export type TickerHydrationStatus = {
  symbol: string;
  critical: {
    profile: TickerHydrationState;
    quote: TickerHydrationState;
    chart_30d: TickerHydrationState;
    chart_365d: TickerHydrationState;
    fundamentals: TickerHydrationState;
    technicals: TickerHydrationState;
  };
  optional: {
    news: TickerHydrationState;
    financials: TickerHydrationState;
    press_releases: TickerHydrationState;
    sec_filings: TickerHydrationState;
  };
  missing_sections?: string[];
  should_request_hydration?: boolean;
  queued_jobs_count?: number;
  queued_jobs: Array<{
    id?: number;
    job_type: string;
    symbol?: string | null;
    status?: string;
    window_key?: string | null;
    priority?: number;
    reason?: string | null;
    updated_at?: string | null;
  }>;
  updated_at: string;
  enqueued_jobs?: Array<{ job_type: string; symbol: string; window_key?: string | null }>;
  jobs_enqueued_by_type?: Record<string, number>;
  already_pending_count?: number;
  skipped_invalid_count?: number;
  status?: string;
  refreshed?: {
    attempted: boolean;
    reason: string;
    calls: number;
    refreshed: string[];
  };
};

export type TickerFinancialsPoint = {
  periodStart?: string | null;
  currency?: string | null;
  period: string;
  date?: string | null;
  revenue?: number | null;
  netIncome?: number | null;
  eps?: number | null;
  grossMargin?: number | null;
  operatingMargin?: number | null;
  freeCashFlow?: number | null;
  operatingCashFlow?: number | null;
  capex?: number | null;
};

export type TickerEarningsPoint = {
  date: string;
  period: string;
  epsActual?: number | null;
  epsEstimate?: number | null;
  surprise?: number | null;
  surprisePct?: number | null;
  result: "beat" | "miss" | "inline" | "unknown" | string;
};

export type TickerFinancialForecast = {
  source?: string | null;
  estimateBasis?: string | null;
  period?: string | null;
  date?: string | null;
  revenueEstimate?: number | null;
  revenueLow?: number | null;
  revenueHigh?: number | null;
  epsEstimate?: number | null;
  epsLow?: number | null;
  epsHigh?: number | null;
  earningsEstimate?: number | null;
  earningsLow?: number | null;
  earningsHigh?: number | null;
};

export type TickerFinancialForecasts = {
  nextQuarter?: TickerFinancialForecast | null;
  nextFiscalYear?: TickerFinancialForecast | null;
};

export type TickerFinancialSubsection<T = unknown> = {
  status: "ok" | "unavailable" | "limited" | "loading" | string;
  reason_code?: string | null;
  data?: T;
};

export type TickerForwardPESource = "price_over_estimated_eps" | "implied_from_forward_peg" | null;

export type TickerValuationMetrics = {
  forward_pe?: number | null;
  forward_pe_source?: TickerForwardPESource;
  forward_peg?: number | null;
  expected_eps_growth_rate_percent?: number | null;
  as_of?: string | null;
  status?: "ok" | "unavailable" | string;
};

export type TickerValuationSection = TickerValuationMetrics & {
  trailingPE?: number | null;
  forwardPE?: number | null;
  forwardPESource?: TickerForwardPESource;
  forwardPEG?: number | null;
  expectedEpsGrowthRatePercent?: number | null;
  valuation_metrics?: TickerValuationMetrics;
};

export type TickerValuationCashFlowPoint = {
  year: string;
  actualCashFlow?: number | null;
  discountedCashFlow?: number | null;
};

export type TickerValuationAssumption = {
  label: string;
  value: number;
  key?: string;
};

export type TickerValuationMethodSignal = {
  method: string;
  signal: string;
};

export type TickerValuationResponse = {
  symbol: string;
  status: "ok" | "partial" | "unavailable" | string;
  message?: string | null;
  dcf: {
    symbol?: string | null;
    fairValue?: number | null;
    modelValue?: number | null;
    dcfValue?: number | null;
    multiplesValue?: number | null;
    sectorMultiple?: number | null;
    valuationAnchor?: number | null;
    anchorWeight?: number | null;
    bearValue?: number | null;
    bullValue?: number | null;
    currentPrice?: number | null;
    upsideDownsidePct?: number | null;
    judgment?: string | null;
    method?: string | null;
    rangeSource?: string | null;
    cashFlows?: TickerValuationCashFlowPoint[];
    assumptions?: TickerValuationAssumption[];
    methodSignals?: TickerValuationMethodSignal[];
  };
  consensus?: {
    targetConsensus?: number | null;
    targetHigh?: number | null;
    targetLow?: number | null;
    targetMedian?: number | null;
    status?: "ok" | "unavailable" | string;
  } | null;
  updatedAt?: string | null;
};

export type TickerAnalystConsensusAccess = {
  detailLevel?: "current_summary" | "full_detail" | string;
  detailsLocked?: boolean;
  requiredPlanForDetails?: "premium" | string | null;
};

export type TickerAnalystConsensusSnapshot = {
  targetSourceUpdatedAt?: string | null;
  targetObservedAt?: string | null;
  targetHorizon?: string | null;
  source?: string | null;
  symbol?: string | null;
  snapshotDate?: string | null;
  recommendationLabel?: string | null;
  totalRatingCount?: number | null;
  consensusImpliedUpsidePct?: number | null;
  medianImpliedUpsidePct?: number | null;
  availabilityStatus?: string | null;
  providerStatus?: string | null;
  ingestedAt?: string | null;
  recommendationDistribution?: {
    strongBuy?: number | null;
    buy?: number | null;
    hold?: number | null;
    sell?: number | null;
    strongSell?: number | null;
    total?: number | null;
  };
  weightedRatingValue?: number | null;
  priceTargetRange?: {
    high?: number | null;
    low?: number | null;
    median?: number | null;
    consensus?: number | null;
    average?: number | null;
    analystCount?: number | null;
  };
  currentPriceAtSnapshot?: number | null;
  currentPriceSource?: string | null;
  currentPriceAsOf?: string | null;
  impliedUpside?: {
    medianPct?: number | null;
    consensusPct?: number | null;
  };
  targetDispersionPct?: number | null;
};

export type TickerAnalystConsensusChange = {
  comparisonDate?: string | null;
  daysBetween?: number | null;
  weightedSentimentChange?: number | null;
  medianTargetChange?: number | null;
  consensusTargetChange?: number | null;
};

export type TickerAnalystConsensusTrendPoint = {
  date: string;
  consensusTarget?: number | null;
  medianTarget?: number | null;
  targetObservationCount?: number | null;
  targetSource?: string | null;
  weightedSentiment?: number | null;
  ratingCount?: number | null;
  recommendationLabel?: string | null;
  sentimentSource?: string | null;
  strongBuyCount?: number | null;
  buyCount?: number | null;
  holdCount?: number | null;
  sellCount?: number | null;
  strongSellCount?: number | null;
  buyEquivalentPct?: number | null;
  sellEquivalentPct?: number | null;
};

export type TickerAnalystConsensusGradeWindow = {
  upgrades?: number | null;
  downgrades?: number | null;
  netActions?: number | null;
};

export type TickerAnalystConsensusResponse = {
  message?: string | null;
  symbol: string;
  access?: TickerAnalystConsensusAccess;
  currentSnapshot?: TickerAnalystConsensusSnapshot | null;
  currentSummary?: {
    recommendationLabel?: string | null;
    combinedLabel?: string | null;
    trendDirection?: string | null;
    coverageLevel?: string | null;
    consensusImpliedUpsidePct?: number | null;
    medianImpliedUpsidePct?: number | null;
  } | null;
  changes?: {
    days30?: TickerAnalystConsensusChange;
    days90?: TickerAnalystConsensusChange;
  };
  trendSeries?: {
    startDate?: string | null;
    endDate?: string | null;
    points: TickerAnalystConsensusTrendPoint[];
  };
  gradeEventStats?: {
    days30?: TickerAnalystConsensusGradeWindow;
    days90?: TickerAnalystConsensusGradeWindow;
    mostRecentEvent?: {
      action?: string | null;
      publishedDate?: string | null;
      gradingCompany?: string | null;
      newGrade?: string | null;
      previousGrade?: string | null;
    } | null;
    daysSinceMostRecentEvent?: number | null;
  };
  interpretation?: {
    currentAnalystDirection?: string | null;
    trendDirection?: string | null;
    combinedLabel?: string | null;
    coverageLevel?: string | null;
    freshness?: { status?: string | null; daysOld?: number | null } | null;
    dataAvailability?: string | null;
    methodologyVersion?: string | null;
    confirms?: string[];
    contradicts?: string[];
  } | null;
  coverage?: {
    level?: string | null;
    reasons?: string[];
  } | null;
  freshness?: { status?: string | null; daysOld?: number | null } | null;
  availability?: { status?: string | null; reason?: string | null };
  providerStatus?: { status?: string | null; error?: string | null };
};

export type TickerAnalystConsensusHistoryPoint = {
  date: string;
  weightedSentiment?: number | null;
  recommendationCounts?: {
    strongBuy?: number | null;
    buy?: number | null;
    hold?: number | null;
    sell?: number | null;
    strongSell?: number | null;
    total?: number | null;
  };
  medianTarget?: number | null;
  consensusTarget?: number | null;
  highTarget?: number | null;
  lowTarget?: number | null;
  currentPriceAtSnapshot?: number | null;
  targetAnalystCount?: number | null;
  medianImpliedUpsidePct?: number | null;
  consensusImpliedUpsidePct?: number | null;
  targetDispersionPct?: number | null;
  availabilityStatus?: string | null;
};

export type TickerAnalystConsensusHistoryResponse = {
  symbol: string;
  startDate?: string | null;
  endDate?: string | null;
  maxDays?: number | null;
  points: TickerAnalystConsensusHistoryPoint[];
  availability?: { status?: string | null; reason?: string | null };
};

export type TickerAnalystGradeEvent = {
  id?: number | string | null;
  symbol?: string | null;
  gradingCompany?: string | null;
  analystName?: string | null;
  previousGrade?: string | null;
  newGrade?: string | null;
  action?: string | null;
  providerAction?: string | null;
  publishedDate?: string | null;
  source?: string | null;
  ingestedAt?: string | null;
};

export type TickerAnalystPriceTargetEvent = {
  id?: number | string | null;
  symbol?: string | null;
  analystCompany?: string | null;
  analystName?: string | null;
  priceTarget?: number | null;
  adjustedPriceTarget?: number | null;
  priceWhenPosted?: number | null;
  publishedDate?: string | null;
  publishedAt?: string | null;
  newsTitle?: string | null;
  newsPublisher?: string | null;
  newsUrl?: string | null;
  source?: string | null;
  ingestedAt?: string | null;
};

export type TickerAnalystConsensusEventsResponse = {
  symbol: string;
  limit?: number | null;
  items: TickerAnalystGradeEvent[];
  targetItems?: TickerAnalystPriceTargetEvent[];
  availability?: { status?: string | null; reason?: string | null };
};

export type TickerFinancialsResponse = {
  symbol: string;
  revenueBasis?: string | null;
  reportingCurrency?: string | null;
  reportingBasis?: string | null;
  companyName?: string | null;
  status: "ok" | "partial" | "loading" | "no_data" | "unavailable" | string;
  message?: string | null;
  sections_present?: string[];
  updated_at?: string | null;
  summary: {
    revenueTtm?: number | null;
    netIncomeTtm?: number | null;
    epsTtm?: number | null;
    trailingPE?: number | null;
    forwardPE?: number | null;
    forwardPESource?: TickerForwardPESource;
    forwardPEG?: number | null;
    expectedEpsGrowthRatePercent?: number | null;
    grossMargin?: number | null;
    operatingMargin?: number | null;
    nextEarningsDate?: string | null;
    latestQuarter?: string | null;
    freeCashFlowTtm?: number | null;
    operatingCashFlowTtm?: number | null;
    debtToEquity?: number | null;
    currentRatio?: number | null;
    assetRatio?: number | null;
    assetRatioBasis?: string | null;
  };
  annual: TickerFinancialsPoint[];
  quarterly: TickerFinancialsPoint[];
  semiannual?: TickerFinancialsPoint[];
  earnings: TickerEarningsPoint[];
  forecasts?: TickerFinancialForecasts | null;
  forecastBasis?: string | null;
  valuation_metrics?: TickerValuationMetrics | null;
  health?: Record<string, unknown>;
  section_statuses?: {
    income?: "ok" | "partial" | "unavailable" | string;
    earnings?: "ok" | "partial" | "unavailable" | string;
    cashFlow?: "ok" | "partial" | "unavailable" | string;
    cash_flow?: "ok" | "partial" | "unavailable" | string;
    forecasts?: "ok" | "partial" | "unavailable" | string;
    analyst_estimates?: "ok" | "partial" | "unavailable" | string;
    valuation?: "ok" | "partial" | "unavailable" | string;
    health?: "ok" | "partial" | "unavailable" | string;
  };
  sections?: Partial<Record<"income" | "cash_flow" | "earnings" | "analyst_estimates" | "valuation" | "health", unknown>>;
  subsections?: {
    income?: TickerFinancialSubsection<{ annual?: TickerFinancialsPoint[]; quarterly?: TickerFinancialsPoint[] }>;
    cash_flow?: TickerFinancialSubsection;
    earnings?: TickerFinancialSubsection<TickerEarningsPoint[]>;
    analyst_estimates?: TickerFinancialSubsection<TickerFinancialForecasts>;
    valuation?: TickerFinancialSubsection<TickerValuationSection>;
    health?: TickerFinancialSubsection<Record<string, unknown>>;
  };
  updatedAt: string;
};

export type TickerOwnershipHolder = {
  cik?: string | null;
  holder_name?: string | null;
  ownership_pct?: number | null;
  ownership_pct_source?: string | null;
  value_usd?: number | null;
  shares?: number | null;
  portfolio_weight?: number | null;
  filing_date?: string | null;
  report_year?: number | null;
  report_quarter?: number | null;
};

export type TickerOwnershipPoint = {
  report_year?: number | null;
  report_quarter?: number | null;
  period: string;
  latest_filing_date?: string | null;
  institutional_ownership_pct?: number | null;
  retail_ownership_pct?: number | null;
  total_holders?: number | null;
  total_value_usd?: number | null;
  total_institutional_shares?: number | null;
  float_shares?: number | null;
  float_shares_source?: string | null;
  ownership_source?: string | null;
};

export type TickerOwnershipResponse = {
  status: "ok" | "loading" | "no_data" | "unavailable" | "pro_locked" | string;
  symbol: string | null;
  source_label?: string | null;
  locked?: boolean;
  required_plan?: "pro" | string | null;
  message?: string | null;
  tooltip?: string | null;
  latest?: TickerOwnershipPoint | null;
  holders: TickerOwnershipHolder[];
  history: TickerOwnershipPoint[];
};

export type TickerGovernmentContractItem = {
  symbol?: string | null;
  contract_id?: string | null;
  award_id?: string | null;
  award_date?: string | null;
  award_amount?: number | null;
  recipient_name?: string | null;
  raw_recipient_name?: string | null;
  awarding_agency?: string | null;
  awarding_sub_agency?: string | null;
  funding_agency?: string | null;
  funding_sub_agency?: string | null;
  period_start?: string | null;
  period_end?: string | null;
  description?: string | null;
  contract_type?: string | null;
  source_url?: string | null;
  source?: string | null;
  mapping_method?: string | null;
  mapping_confidence?: number | null;
};

export type TickerGovernmentContractsResponse = {
  symbol: string | null;
  status: string;
  source_status?: string | null;
  lookback_days?: number;
  cutoff_date?: string | null;
  min_amount?: number;
  page?: number;
  limit?: number;
  total?: number;
  has_next?: boolean;
  contract_count?: number;
  total_award_amount?: number;
  largest_award_amount?: number | null;
  latest_award_date?: string | null;
  top_agency?: string | null;
  items: TickerGovernmentContractItem[];
};

export type DepartmentContractItem = {
  id: string;
  symbol?: string | null;
  companyName?: string | null;
  recipientName: string;
  amount: number | null;
  date: string | null;
  department: string;
  agency?: string | null;
  description?: string | null;
  awardId?: string | null;
};

export type DepartmentTickerItem = {
  symbol: string;
  companyName: string;
  totalAwarded: number;
  contractCount: number;
  latestAwardDate: string | null;
  topDescription: string | null;
};

export type DepartmentTrendPoint = {
  period: string;
  totalAwarded: number;
  contractCount: number;
};

export type DepartmentBreakdownItem = {
  label: string;
  value: number;
  count: number;
};

export type DepartmentProfileResponse = {
  slug: string;
  name: string;
  aliases: string[];
  summary: {
    totalAwarded: number | null;
    contractCount: number;
    linkedTickerCount: number;
    latestAwardDate: string | null;
    topTicker: string | null;
    topCompany: string | null;
  };
  tickers: DepartmentTickerItem[];
  recentContracts: DepartmentContractItem[];
  largestContracts: DepartmentContractItem[];
  trend?: DepartmentTrendPoint[];
  categoryBreakdown?: DepartmentBreakdownItem[];
  typeBreakdown?: DepartmentBreakdownItem[];
  topPrograms?: DepartmentBreakdownItem[];
};

export type DepartmentListResponse = {
  items: Array<{
    slug: string;
    name: string;
    aliases: string[];
    totalAwarded: number;
    contractCount: number;
    linkedTickerCount: number;
    latestAwardDate: string | null;
  }>;
};

export type InsiderSummary = {
  reporting_cik: string;
  insider_name: string | null;
  primary_company_name: string | null;
  primary_role: string | null;
  primary_symbol: string | null;
  role_contexts?: Array<{
    symbol: string | null;
    issuer_cik?: string | null;
    company_name: string | null;
    role: string | null;
    filings?: number | null;
    latest_filing_date?: string | null;
    latest_transaction_date?: string | null;
  }>;
  lookback_days: number;
  total_trades: number;
  buy_count: number;
  sell_count: number;
  unique_tickers: number;
  gross_buy_value: number;
  gross_sell_value: number;
  net_flow: number;
  latest_filing_date: string | null;
  latest_transaction_date: string | null;
};

export type InsiderTrade = {
  event_id: number;
  symbol: string | null;
  company_name: string | null;
  companyName?: string | null;
  security_name?: string | null;
  securityName?: string | null;
  transaction_date: string | null;
  trade_date?: string | null;
  filing_date: string | null;
  trade_type: string | null;
  tradeType?: string | null;
  amount_min: number | null;
  amount_max: number | null;
  trade_value?: number | null;
  tradeValue?: number | null;
  shares: number | null;
  shares_owned_following?: number | null;
  sharesOwnedFollowing?: number | null;
  direct_or_indirect?: string | null;
  directOrIndirectOwnership?: string | null;
  price: number | null;
  display_price?: number | null;
  displayPrice?: number | null;
  display_price_currency?: string | null;
  displayPriceCurrency?: string | null;
  display_share_basis?: string | null;
  displayShareBasis?: string | null;
  reported_price?: number | null;
  reportedPrice?: number | null;
  reported_price_currency?: string | null;
  reportedPriceCurrency?: string | null;
  reported_share_basis?: string | null;
  reportedShareBasis?: string | null;
  price_normalization?: Record<string, unknown> | null;
  priceNormalization?: Record<string, unknown> | null;
  insider_name: string | null;
  reporting_cik: string | null;
  role: string | null;
  external_id: string | null;
  url: string | null;
  pnl_pct?: number | null;
  pnlPct?: number | null;
  pnl?: number | null;
  alpha_pct?: number | null;
  alphaPct?: number | null;
  pnl_source?: string | null;
  pnlSource?: string | null;
  smart_score?: number | null;
  smartScore?: number | null;
  smart_band?: string | null;
  smartBand?: string | null;
};

export type InsiderTopTicker = {
  symbol: string;
  company_name: string | null;
  trades: number;
  buy_count: number;
  sell_count: number;
  net_flow: number;
};

export type InsiderAlphaTrade = {
  event_id: number;
  symbol: string;
  trade_type?: string | null;
  asof_date: string | null;
  return_pct: number | null;
  alpha_pct: number | null;
  holding_days?: number | null;
};

export type InsiderAlphaSummary = {
  reporting_cik: string;
  lookback_days: number;
  benchmark_symbol: string | null;
  metric_definitions?: Record<string, string>;
  trades_analyzed: number;
  avg_return_pct: number | null;
  avg_alpha_pct: number | null;
  win_rate: number | null;
  avg_holding_days: number | null;
  best_trades: InsiderAlphaTrade[];
  worst_trades: InsiderAlphaTrade[];
  member_series?: MemberPerformancePoint[];
  benchmark_series?: BenchmarkPerformancePoint[];
  performance_series?: MemberPerformancePoint[];
};


export type SignalMode = "all" | "congress" | "insider" | "institutional";
export type SignalSort = "smart" | "multiple" | "recent" | "amount" | "confirmation" | "freshness";
export type SignalConfirmationBand = "inactive" | "weak" | "moderate" | "strong" | "exceptional";
export type SignalConfirmationDirection = "bullish" | "bearish" | "neutral" | "mixed";
export type WhyNowState = "early" | "strengthening" | "strong" | "mixed" | "fading" | "inactive";
export type WhyNowBundle = {
  ticker: string;
  lookback_days: number;
  state: WhyNowState;
  headline: string;
  evidence: string[];
  caveat?: string | null;
};
export type SignalFreshnessState = "fresh" | "early" | "active" | "maturing" | "stale" | "inactive";
export type SignalFreshnessBundle = {
  ticker: string;
  lookback_days: number;
  freshness_score: number;
  freshness_state: SignalFreshnessState;
  freshness_label: string;
  explanation: string;
  timing: {
    freshest_source_days: number | null;
    stalest_active_source_days: number | null;
    active_source_count: number;
    overlap_window_days: number | null;
  };
};

export type SignalItem = {
  kind?: SignalMode | string;
  event_id: number;
  ts: string;
  symbol: string;
  who?: string;
  position?: string;
  reporting_cik?: string | null;
  member_bioguide_id?: string;
  party?: string;
  chamber?: string;
  state?: string | null;
  trade_type?: string;
  trade_date?: string | null;
  transaction_date?: string | null;
  report_date?: string | null;
  amount_min?: number;
  amount_max?: number;
  baseline_median_amount_max?: number;
  baseline_count?: number;
  unusual_multiple?: number;
  smart_score?: number;
  smart_band?: string;
  source?: string;
  price?: number | null;
  estimated_price?: number | null;
  current_price?: number | null;
  pnl_pct?: number | null;
  return_pct?: number | null;
  gain_loss_percent?: number | null;
  gain_loss_amount?: number | null;
  gain_loss_status?: string | null;
  gain_loss_as_of?: string | null;
  pnl_source?: string | null;
  outcome_status?: string | null;
  outcome_skip_reason?: string | null;
  outcome_methodology?: string | null;
  outcome_error?: string | null;
  price_basis?: string | null;
  pnlPct?: number | null;
  confirmation_30d?: EventItem["confirmation_30d"];
  confirmation_score?: number | null;
  confirmation_band?: SignalConfirmationBand | null;
  confirmation_direction?: SignalConfirmationDirection | null;
  confirmation_status?: string | null;
  confirmation_source_count?: number | null;
  confirmation_explanation?: string | null;
  is_multi_source?: boolean | null;
  why_now?: WhyNowBundle | null;
  signal_freshness?: SignalFreshnessBundle | null;
};

type SignalsAllResponse = SignalItem[] | { items?: SignalItem[]; debug?: unknown };

export type TickerSourceEntitlement = {
  source: string;
  required_plan?: "free" | "premium" | "pro" | null;
  lock_state?: "available" | "requires_login" | "premium_locked" | "pro_locked" | null;
  locked: boolean;
  available: boolean;
};

export type TickerSourceEntitlements = Record<string, TickerSourceEntitlement>;

export type TickerDecisionItem = {
  category: string;
  title: string;
  description: string;
  value?: number | string | null;
  date?: string | null;
  freshness?: string | null;
  confidence?: string | null;
};

export type TickerDecisionLayer = {
  symbol: string;
  generated_at?: string | null;
  freshness_window?: string | null;
  confirmation: {
    score?: number | null;
    label?: string | null;
    direction?: string | null;
    band?: string | null;
    updated_at?: string | null;
    history?: { date: string; score: number }[];
  };
  summary?: string | null;
  what_changed?: TickerDecisionItem[];
  catalysts?: TickerDecisionItem[];
  risks?: TickerDecisionItem[];
  watch_items?: TickerDecisionItem[];
  missing_data_notes?: string[];
};

export type MacroPositioningDriver = {
  name: string;
  bias: "bullish" | "bearish" | "neutral" | string;
  factor?: "NASDAQ_100_FUTURES" | "US_DOLLAR" | "US_10Y_YIELD" | string;
  category?: string;
  regime_label?: string;
  ticker_impact?: "STRONG_TAILWIND" | "TAILWIND" | "NEUTRAL" | "HEADWIND" | "STRONG_HEADWIND" | string;
  impact_score?: -2 | -1 | 0 | 1 | 2 | number;
  confidence?: "LOW" | "MEDIUM" | "HIGH" | string;
  relevance?: "LOW" | "MEDIUM" | "HIGH" | string;
  why_macro?: string;
  ticker_readthrough?: string;
  watch_condition?: string;
};

export type MacroPositioningResponse = {
  symbol?: string;
  status?: string;
  active?: boolean;
  overall?: "bullish" | "bearish" | "neutral" | string;
  rating?: number;
  summary?: string | null;
  drivers?: MacroPositioningDriver[];
  updated?: string | null;
  generated_at?: string | null;
  source_refresh_at?: string | null;
  locked?: boolean;
  required_plan?: "pro" | string | null;
  title?: string | null;
  subtitle?: string | null;
  overall_state?: "STRONGLY SUPPORTIVE" | "MODERATELY SUPPORTIVE" | "NEUTRAL" | "MODERATELY CHALLENGING" | "STRONGLY CHALLENGING" | string;
  aggregate_score?: number;
  counts?: { tailwinds: number; headwinds: number; neutral: number };
  watch_items?: string[];
};

export type InsightsMacroPositioningMarket = {
  id: string;
  name: string;
  bias: "bullish" | "bearish" | "neutral" | string;
  rating: number;
  percentile?: number | null;
  trend?: "increasing" | "decreasing" | "stable" | string | null;
  trend_weeks?: number | null;
  headline?: string | null;
  interpretation?: string | null;
  crowding?: string | null;
  updated_at?: string | null;
};

export type InsightsMacroPositioningResponse = {
  status: "available" | "stale" | "locked" | "unavailable" | "awaiting_first_refresh" | string;
  entitlement: {
    required_plan: "pro" | string;
    unlocked: boolean;
  };
  summary?: string | null;
  summary_source?: "openai" | "derived" | string | null;
  summary_generated_at?: string | null;
  markets: InsightsMacroPositioningMarket[];
  updated_at?: string | null;
  stale?: boolean;
  message?: string | null;
  subtitle?: string | null;
};

export type MacroPositioningFeedItem = {
  event_id: string;
  market_id?: string | null;
  market_name?: string | null;
  market_group?: string | null;
  positioning?: "bullish" | "bearish" | "neutral" | string | null;
  crowded?: boolean;
  weekly_change?: string | null;
  percentile?: number | null;
  trend?: "increasing" | "decreasing" | "stable" | string | null;
  trend_weeks?: number | null;
  event_kind?: string | null;
  insight?: string | null;
  report_date?: string | null;
  updated_at?: string | null;
};

export type MacroPositioningFeedResponse = {
  status: "available" | "locked" | "awaiting_first_refresh" | string;
  entitlement: {
    required_plan: "pro" | string;
    unlocked: boolean;
  };
  cadence?: "weekly" | string;
  report_date?: string | null;
  updated_at?: string | null;
  summary?: string | null;
  locked_copy?: string | null;
  view?: string | null;
  items: MacroPositioningFeedItem[];
  pagination?: {
    page: number;
    page_size: number;
    total: number;
  };
  page_size_options?: number[];
};

export type FundamentalsMetricState = "bullish" | "neutral" | "bearish" | "unavailable" | string;
export type TickerFundamentalsSummary = {
  context?: { provider?: string | null; source_label?: string | null; source_note?: string | null; free_cash_flow?: number | null; free_cash_flow_display?: { value: number; currency: string; period_date: string; period_basis: "TTM"; basis: string } | null };
  symbol?: string | null;
  status?: "bullish" | "mixed" | "bearish" | "unavailable" | string;
  headline?: string | null;
  as_of?: string | null;
  updated_at?: string | null;
  freshness_days?: number | null;
  data_state?: string | null;
  metrics?: Record<string, {
    value?: number | null;
    display?: string | null;
    state?: FundamentalsMetricState | null;
    direction?: string | null;
  }>;
  data_quality?: {
    available?: boolean;
    missing_fields?: string[];
    scored_metric_count?: number;
  } | null;
} | null;

export type TickerSignalsSummaryResponse = {
  symbol: string;
  status: "ok" | "empty" | "loading" | "unavailable" | string;
  lookback_days?: number;
  effective_window_days?: number;
  updated_at?: string | null;
  latest_signal_score: number | null;
  recent_signal_count: number;
  recent_count?: number;
  items: SignalItem[];
  price_volume?: {
    status?: string | null;
    direction?: string | null;
    title?: string | null;
    summary?: string | null;
    score?: number | null;
    lines?: string[];
    price_points?: number | null;
    latest_close?: number | null;
    previous_close?: number | null;
    change_pct_1d?: number | null;
    latest_volume?: number | null;
    avg_volume_20d?: number | null;
    avg_volume_30d?: number | null;
    volume_vs_avg?: number | null;
    latest_date?: string | null;
    rsi?: {
      status?: string | null;
      signal?: string | null;
      message?: string | null;
      reason?: string | null;
      value?: number | null;
    } | null;
    macd?: {
      status?: string | null;
      signal?: string | null;
      message?: string | null;
      reason?: string | null;
      value?: number | null;
      macd?: number | null;
      signal_line?: number | null;
      histogram?: number | null;
    } | null;
    inputs?: {
      has_price_series?: boolean;
      has_volume?: boolean;
      has_technicals?: boolean;
      point_count?: number | null;
    } | null;
  } | null;
  fundamentals?: TickerFundamentalsSummary;
  insiders?: {
    status?: string | null;
    direction?: string | null;
    title?: string | null;
    subtitle?: string | null;
    buy_count?: number;
    sell_count?: number;
    net_flow?: number | null;
  } | null;
  congress?: {
    status?: string | null;
    direction?: string | null;
    title?: string | null;
    subtitle?: string | null;
    buy_count?: number;
    sell_count?: number;
    net_flow?: number | null;
  } | null;
  signals?: {
    status?: string | null;
    direction?: string | null;
    title?: string | null;
    subtitle?: string | null;
    recent_count?: number;
    latest_score?: number | null;
  } | null;
  government_contracts?: {
    status?: string | null;
    direction?: string | null;
    title?: string | null;
    subtitle?: string | null;
    contract_count?: number;
    contract_value?: number | null;
    latest_date?: string | null;
    freshness_days?: number | null;
  } | null;
  macro_positioning?: MacroPositioningResponse | null;
  source_entitlements?: TickerSourceEntitlements | null;
  confirmation_score_bundle?: ConfirmationScoreBundle | null;
  signal_freshness?: SignalFreshnessBundle | null;
};

export type TickerContextBundleResponse = TickerProfile & {
  symbol: string;
  bundle_version?: number;
  generated_at?: string | null;
  identity?: {
    symbol?: string | null;
    company_name?: string | null;
    exchange?: string | null;
    sector?: string | null;
    industry?: string | null;
    country?: string | null;
    currency?: string | null;
    market_cap?: number | null;
  } | null;
  quote?: {
    current_price?: number | null;
    change?: number | null;
    change_percent?: number | null;
    volume?: number | null;
    avg_volume?: number | null;
    market_cap?: number | null;
    as_of?: string | null;
    stale?: boolean;
    is_delayed?: boolean | null;
    delay_minutes?: number | null;
    price_kind?: string | null;
  } | null;
  source_entitlements?: TickerSourceEntitlements | null;
  source_cards?: Record<string, unknown> | null;
  cross_source_divergence?: CrossSourceDivergence | null;
  similar_historical_setups?: SimilarHistoricalSetups | null;
  decision_layer?: TickerDecisionLayer | null;
  signals_summary: TickerSignalsSummaryResponse;
};

export type CrossSourceDivergenceSource = {
  key: string;
  label: string;
  direction: "bullish" | "bearish" | string;
  strength: number;
  freshness_days?: number | null;
  horizon?: "fast" | "slow" | string;
};

export type CrossSourceDivergence = {
  access?: { locked?: boolean; required_plan?: string | null } | null;
  methodology_version: string;
  state: "unavailable" | "aligned" | "mild_divergence" | "moderate_divergence" | "strong_divergence" | string;
  label: string;
  directional_context?: string | null;
  public_explanation?: string | null;
  explanation?: string | null;
  active_source_count: number;
  bullish_source_count: number;
  bearish_source_count: number;
  fast_group_state?: string | null;
  slow_group_state?: string | null;
  bullish_sources?: CrossSourceDivergenceSource[];
  bearish_sources?: CrossSourceDivergenceSource[];
  neutral_sources?: CrossSourceDivergenceSource[];
  source_breakdown_available?: boolean;
};

export type SimilarHistoricalHorizon = {
  status: "building" | "limited" | "ready" | string;
  sample_size: number;
  directional_accuracy_pct?: number | null;
  median_directional_return_pct?: number | null;
  median_directional_excess_vs_spy_pct?: number | null;
  sample_warning?: string | null;
};

export type SimilarHistoricalMatch = {
  ticker: string;
  market_date: string;
  score: number;
  direction: "bullish" | "bearish" | string | null;
  similarity?: number | null;
  reasons?: string[];
  outcomes?: Record<string, {
    status?: string;
    return_pct?: number | null;
    directional_return_pct?: number | null;
    directionally_correct?: boolean | null;
  } | null>;
};

export type SimilarHistoricalSetups = {
  status: "building" | "limited" | "ready" | "unavailable" | string;
  methodology_version: string;
  current_setup?: {
    score: number;
    direction: string;
    divergence?: string | null;
    active_source_count: number;
  } | null;
  match_count: number;
  horizons: Record<string, SimilarHistoricalHorizon>;
  top_matches?: SimilarHistoricalMatch[];
  sample_warning?: string | null;
  cohort_type?: string | null;
  access?: { locked?: boolean; required_plan?: string | null } | null;
};

export type PeerCompareSide = {
  symbol: string;
  company_name?: string | null;
  sector?: string | null;
  industry?: string | null;
  exchange?: string | null;
};

export type PeerCompareMetric = {
  key: string;
  label: string;
  left: number | string | boolean | null;
  right: number | string | boolean | null;
  unit: "number" | "integer" | "currency" | "currency_per_share" | "percent" | "percent_yield" | "multiple" | "ratio" | "score" | "text" | string;
  edge: "left" | "right" | "even";
};

export type PeerCompareCategory = {
  key: string;
  label: string;
  edge: "left" | "right" | "even";
  score?: number | null;
  locked?: boolean;
  required_plan?: string | null;
  metrics: PeerCompareMetric[];
};

export type PeerCompareResponse = {
  status: "ok" | string;
  access?: {
    locked?: boolean;
    required_plan?: string | null;
    authenticated?: boolean;
    tier?: string | null;
  } | null;
  left: PeerCompareSide;
  right: PeerCompareSide;
  lookback_days: number;
  source_entitlements?: TickerSourceEntitlements | null;
  call: {
    winner: "left" | "right" | "even";
    symbol?: string | null;
    score?: number | null;
    summary: string;
    drivers: string[];
    methodology?: string | null;
  };
  categories: PeerCompareCategory[];
  tradeoffs: string[];
  notes: string[];
};

export async function getPeerCompare(
  leftSymbol: string,
  rightSymbol: string,
  params?: { authToken?: string; signal?: AbortSignal; source?: string },
): Promise<PeerCompareResponse> {
  return fetchJson<PeerCompareResponse>(
    buildApiUrl(`/api/compare/${tickerPathSymbol(leftSymbol)}/${tickerPathSymbol(rightSymbol)}`),
    {
      headers: authHeaders(params?.authToken),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: params?.source ?? "PeerCompare",
    },
  );
}

type PublicTickerSnapshotResult = { kind: "public_ticker_snapshot"; snapshot: SeoEntitySnapshot };
type TickerReadResult<T extends boolean> = TickerContextBundleResponse | (T extends true ? PublicTickerSnapshotResult : never);
const tickerContextBundleServerInflight = new Map<string, Promise<TickerReadResult<boolean>>>();

export async function getTickerContextBundle<AcceptSnapshot extends boolean = false>(
  symbol: string,
  params?: {
    side?: string;
    limit?: number;
    lookback_days?: number;
    authToken?: string;
    activeUser?: boolean;
    signal?: AbortSignal;
    source?: string;
    requestSource?: "ssr" | "client" | "visibility";
    stalePageCache?: boolean;
    acceptPublicSnapshot?: AcceptSnapshot;
  },
): Promise<TickerReadResult<AcceptSnapshot>> {
  const acceptsSnapshot = typeof window === "undefined" && params?.acceptPublicSnapshot &&
    params.stalePageCache && !params.authToken && !params.activeUser;
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/context-bundle`, {
    side: params?.side ?? "all",
    limit: params?.limit ?? 3,
    lookback_days: params?.lookback_days,
    context_version: TICKER_CONTEXT_BUNDLE_CACHE_VERSION,
    cached_only: params?.stalePageCache && !params?.authToken && !params?.activeUser ? "true" : undefined,
    public_snapshot: acceptsSnapshot ? "1" : undefined,
  });
  const headers = authHeaders(params?.authToken);
  if (params?.activeUser) headers["X-Walnut-Active-User"] = "browser";
  const requestInit = {
    headers,
    ...tickerPageFetchInit(Boolean(params?.stalePageCache && !params?.authToken && !params?.activeUser)),
    signal: params?.signal,
    source: params?.source ?? "TickerContextBundle",
    component: "context-bundle",
    route: "/ticker/[symbol]",
    requestSource: params?.requestSource ?? (typeof window === "undefined" ? "ssr" : "client"),
  } satisfies ApiRequestInit;
  const canShareServerRequest = typeof window === "undefined" && !params?.authToken && !params?.signal;
  if (!canShareServerRequest) {
    return fetchJson<TickerReadResult<AcceptSnapshot>>(url, requestInit);
  }

  const inflightKey = `${url}|active=${params?.activeUser ? "1" : "0"}|source=${requestInit.requestSource ?? ""}`;
  // The URL includes the opt-in. A bundle-only caller cannot join a snapshot read.
  const existing = tickerContextBundleServerInflight.get(inflightKey);
  if (existing) return existing as Promise<TickerReadResult<AcceptSnapshot>>;

  const promise = fetchJson<TickerReadResult<AcceptSnapshot>>(url, requestInit).finally(() => {
    tickerContextBundleServerInflight.delete(inflightKey);
  });
  tickerContextBundleServerInflight.set(inflightKey, promise);
  return promise;
}

export async function getSignalsAll(params: {
  mode?: SignalMode;
  side?: string;
  sort?: SignalSort;
  limit?: number;
  debug?: boolean;
  symbol?: string;
  congress_recent_days?: number;
  insider_recent_days?: number;
  confirmation_band?: "all" | "active" | "weak" | "moderate" | "strong" | "exceptional" | "strong_plus";
  confirmation_direction?: "all" | SignalConfirmationDirection;
  min_confirmation_sources?: number;
  multi_source_only?: boolean;
  institutional_lookback_days?: number;
  institutional_direction?: "all" | SignalConfirmationDirection;
  institutional_min_value?: number;
  authToken?: string;
  signal?: AbortSignal;
  source?: string;
}): Promise<{ items: SignalItem[]; debug?: unknown }> {
  const url = buildApiUrl("/api/signals/all", {
    mode: params.mode ?? "all",
    side: params.side,
    sort: params.sort ?? "smart",
    limit: params.limit,
    debug: params.debug ? "1" : undefined,
    symbol: params.symbol,
    congress_recent_days: params.congress_recent_days,
    insider_recent_days: params.insider_recent_days,
    confirmation_band: params.confirmation_band,
    confirmation_direction: params.confirmation_direction,
    min_confirmation_sources: params.min_confirmation_sources,
    multi_source_only: params.multi_source_only ? "1" : undefined,
    institutional_lookback_days: params.institutional_lookback_days,
    institutional_direction: params.institutional_direction,
    institutional_min_value: params.institutional_min_value,
  });

  const data = await fetchJson<SignalsAllResponse>(url, {
    headers: authHeaders(params.authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    signal: params.signal,
    source: params.source ?? "SignalsAll",
  });

  if (Array.isArray(data)) {
    return { items: data };
  }

  return {
    items: Array.isArray(data.items) ? data.items : [],
    debug: data.debug,
  };
}

export async function getTickerSignalsSummary(
  symbol: string,
  params?: {
    side?: string;
    limit?: number;
    lookback_days?: number;
    authToken?: string;
    activeUser?: boolean;
    signal?: AbortSignal;
    source?: string;
    stalePageCache?: boolean;
  },
): Promise<TickerSignalsSummaryResponse> {
  const url = buildApiUrl(`/api/tickers/${symbol}/signals-summary`, {
    side: params?.side ?? "all",
    limit: params?.limit ?? 3,
    lookback_days: params?.lookback_days,
    context_version: TICKER_CONTEXT_BUNDLE_CACHE_VERSION,
  });
  const request = (signal?: AbortSignal) => fetchJson<TickerSignalsSummaryResponse>(url, {
    headers: {
      ...authHeaders(params?.authToken),
      ...(params?.activeUser ? { "X-Walnut-Active-User": "browser" } : {}),
    },
    ...tickerPageFetchInit(Boolean(params?.stalePageCache && !params?.authToken && !params?.activeUser)),
    signal,
    source: params?.source ?? "TickerSignalsSummary",
  });
  const entitlementScope = typeof window !== "undefined" ? storedEntitlementTier() ?? "none" : "server";
  const authScope = params?.authToken ? "token" : params?.activeUser ? "active" : "anonymous";
  const data = await clientCachedJson<TickerSignalsSummaryResponse>(
    `ticker-signals-summary:${url}:${authScope}:${entitlementScope}`,
    params?.signal,
    request,
  );
  return {
    ...data,
    items: Array.isArray(data.items) ? data.items : [],
    recent_signal_count: Number.isFinite(data.recent_signal_count) ? data.recent_signal_count : 0,
    latest_signal_score: typeof data.latest_signal_score === "number" ? data.latest_signal_score : null,
  };
}

export async function getTickerMacroPositioning(
  symbol: string,
  params?: {
    signal?: AbortSignal;
    source?: string;
  },
): Promise<MacroPositioningResponse> {
  const url = buildApiUrl(`/api/ticker/${tickerPathSymbol(symbol)}/macro-positioning`);
  return clientCachedJson<MacroPositioningResponse>(
    `ticker-macro-positioning:${url}`,
    params?.signal,
    (signal) => fetchJson<MacroPositioningResponse>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerMacroPositioning",
    }),
  );
}

export async function getInsightsMacroPositioning(params?: {
  authToken?: string | null;
  signal?: AbortSignal;
}): Promise<InsightsMacroPositioningResponse> {
  const url = buildApiUrl("/api/insights/macro-positioning");
  return fetchJson<InsightsMacroPositioningResponse>(url, {
    headers: authHeaders(params?.authToken ?? undefined),
    cache: "no-store",
    next: { revalidate: 0 },
    signal: params?.signal,
    source: "InsightsMacroPositioning",
  });
}

export async function getMacroPositioningFeed(params?: {
  page?: number;
  page_size?: number;
  view?: string;
  market?: string;
  positioning?: string;
  event?: string;
  sort?: string;
  authToken?: string | null;
  signal?: AbortSignal;
}): Promise<MacroPositioningFeedResponse> {
  return fetchJson<MacroPositioningFeedResponse>(
    buildApiUrl("/api/feed/macro-positioning", {
      page: params?.page,
      page_size: params?.page_size,
      view: params?.view,
      market: params?.market && params.market !== "all" ? params.market : undefined,
      positioning: params?.positioning && params.positioning !== "all" ? params.positioning : undefined,
      event: params?.event && params.event !== "all" ? params.event : undefined,
      sort: params?.sort,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "MacroPositioningFeed",
    },
  );
}

function suggestKindToGlobalType(kind: SearchSuggestKind): GlobalSearchResult["type"] {
  return kind === "agency" ? "government_agency" : kind;
}

function searchSuggestToGlobalResult(result: SearchSuggestResult): GlobalSearchResult {
  return {
    type: suggestKindToGlobalType(result.kind),
    id: result.id,
    label: result.kind === "ticker" && result.symbol ? result.symbol : result.label,
    subtitle: result.subtitle,
    symbol: result.symbol,
    route: result.href,
  };
}

export type SearchSuggestMode = "fast" | "deep";

export async function searchSuggest(
  q: string,
  limit = 8,
  options?: { signal?: AbortSignal; source?: string; includeEvents?: boolean; mode?: SearchSuggestMode; sameOrigin?: boolean },
): Promise<SearchSuggestResponse> {
  const normalized = q.trim().toLowerCase();
  const includeEvents = options?.includeEvents ?? false;
  const mode = options?.mode ?? "fast";
  const cacheKey = `${normalized}:${limit}:${includeEvents ? "events" : "no-events"}:${mode}`;
  if (typeof window !== "undefined") {
    const cached = searchSuggestCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) return cached.value;
    const pending = searchSuggestPromises.get(cacheKey);
    if (pending) return raceWithAbort(pending, options?.signal);
  }

  const request = fetchSearchSuggestJson<SearchSuggestResponse>(
    (options?.sameOrigin ? buildApiUrl : buildBackendApiUrl)("/api/search/suggest", { q: normalized || q, limit, include_events: includeEvents ? 1 : undefined, mode: mode === "deep" ? "deep" : undefined }),
    { signal: options?.signal, source: options?.source ?? "SearchSuggest" },
  ).then((response) => {
    const items = Array.isArray(response.items) ? response.items : Array.isArray(response.results) ? response.results : [];
    const normalizedResponse = { ...response, items };
    if (typeof window !== "undefined") {
      searchSuggestCache.set(cacheKey, { value: normalizedResponse, expiresAt: Date.now() + SEARCH_CACHE_TTL_MS });
    }
    return normalizedResponse;
  }).finally(() => {
    if (typeof window !== "undefined") searchSuggestPromises.delete(cacheKey);
  });

  if (typeof window !== "undefined") searchSuggestPromises.set(cacheKey, request);
  return raceWithAbort(request, options?.signal);
}

export function cachedSearchSuggest(q: string, limit = 8, options?: { includeEvents?: boolean; mode?: SearchSuggestMode }): SearchSuggestResponse | null {
  if (typeof window === "undefined") return null;
  const normalized = q.trim().toLowerCase();
  const cached = searchSuggestCache.get(`${normalized}:${limit}:${options?.includeEvents ? "events" : "no-events"}:${options?.mode ?? "fast"}`);
  if (!cached || cached.expiresAt <= Date.now()) return null;
  return cached.value;
}

export async function suggestSymbols(
  q: string,
  tape: string,
  limit = 10,
  options?: { includeDepartments?: boolean; signal?: AbortSignal; source?: string; sameOrigin?: boolean },
): Promise<SymbolSuggestResponse> {
  const tapeValue = (tape || "").trim().toLowerCase();
  if (tapeValue === "all" || tapeValue === "") {
    const response = await searchSuggest(q, limit, { signal: options?.signal, source: options?.source ?? "SymbolSuggest", sameOrigin: options?.sameOrigin });
    const items = response.items
      .filter((item) => item.kind === "ticker" || (options?.includeDepartments && item.kind === "agency"))
      .map((item) => ({
        symbol: item.symbol || item.id,
        name: item.kind === "ticker" ? item.label : null,
        type: item.kind === "agency" ? "government_agency" as const : "ticker" as const,
        id: item.id,
        label: item.label,
        subtitle: item.subtitle,
        route: item.href,
      }));
    return { items };
  }

  return fetchJson<SymbolSuggestResponse>(buildApiUrl("/api/suggest/symbol", { q, tape, limit, include_departments: options?.includeDepartments ? 1 : undefined }), {
    cache: "no-store",
    signal: options?.signal,
    source: options?.source,
  });
}

export async function suggestMembers(q: string, limit = 10, options?: { signal?: AbortSignal; source?: string }): Promise<SuggestResponse> {
  return fetchJson<SuggestResponse>(buildApiUrl("/api/suggest/member", { q, limit }), {
    cache: "no-store",
    signal: options?.signal,
    source: options?.source,
  });
}

export async function suggestMemberInsiders(q: string, limit = 10, options?: { signal?: AbortSignal; source?: string }): Promise<MemberInsiderSuggestResponse> {
  return fetchJson<MemberInsiderSuggestResponse>(buildApiUrl("/api/suggest/member-insider", { q, limit }), {
    cache: "no-store",
    signal: options?.signal,
    source: options?.source,
  });
}

export async function suggestFeedNames(q: string, mode: string, limit = 10, options?: { signal?: AbortSignal; source?: string }): Promise<FeedNameSuggestResponse> {
  return fetchJson<FeedNameSuggestResponse>(buildApiUrl("/api/suggest/feed-name", { q, mode, limit }), {
    cache: "no-store",
    signal: options?.signal,
    source: options?.source,
  });
}

export async function suggestRoles(q: string, limit = 10): Promise<SuggestResponse> {
  return fetchJson<SuggestResponse>(buildApiUrl("/api/suggest/role", { q, limit }), {
    cache: "no-store",
  });
}

export async function globalSearch(q: string, limit = 8, options?: { signal?: AbortSignal; source?: string }): Promise<GlobalSearchResponse> {
  const normalized = q.trim().toLowerCase();
  const cacheKey = `${normalized}:${limit}`;
  if (typeof window !== "undefined") {
    const cached = globalSearchCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) return cached.value;
  }

  const suggestResponse = await searchSuggest(normalized || q, limit, { signal: options?.signal, source: options?.source ?? "GlobalSearch" });
  const response = { results: suggestResponse.items.map(searchSuggestToGlobalResult) };
  if (typeof window !== "undefined" && !options?.signal?.aborted) {
    globalSearchCache.set(cacheKey, { value: response, expiresAt: Date.now() + SEARCH_CACHE_TTL_MS });
  }
  return response;
}

export async function getPublicActivity(params: { tape: "congress" | "insider"; symbol?: string; recent_days?: number; limit?: number; offset?: number; trade_type?: "purchase" | "sale" }): Promise<EventsResponse> {
  const payload = await fetchPublicJson<unknown>(buildApiUrl("/api/public/activity", params), {
    cache: "force-cache", next: { revalidate: 300 },
    source: "PublicDisclosurePreview", requestSource: "ssr",
  });
  return normalizeEventsResponse(payload, params.recent_days ?? 365);
}

export type SignalMixerConfig = {
  trigger: "insider" | "congress";
  confirmation: "insider" | "congress" | "government_contract" | "analyst_upgrade";
  window_days: number;
  minimum_buyers: number;
  above_sma50: boolean;
  start_date: string;
  end_date: string;
  fee_bps: number;
  slippage_bps: number;
};
export type SignalMixerResult = {
  methodology_version: string;
  outcomes_as_of?: string;
  config: SignalMixerConfig;
  matched_setups: number;
  diagnostics: Record<string, number>;
  assumptions: string[];
  horizons: Array<{
    days: number;
    sample_size: number;
    positive_return_rate_pct: number | null;
    beat_spy_rate_pct: number | null;
    median_net_return_pct: number | null;
    median_excess_return_pct: number | null;
    worst_return_pct: number | null;
    loss_count: number;
    exclusions: Record<string, number>;
    examples: Array<{ symbol: string; signal_date: string; trigger_id: string; confirmation_id: string; confirmation_date: string; entry_date: string; exit_date: string; net_return_pct: number; spy_return_pct: number; excess_return_pct: number }>;
  }>;
};
export function runSignalMixer(payload: SignalMixerConfig): Promise<SignalMixerResult> {
  return fetchJson<SignalMixerResult>(buildApiUrl("/api/backtests/signal-mixer"), {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
  });
}

export async function getEvents(params: QueryParamsWithRequestOptions & { tape?: string }): Promise<EventsResponse> {
  const { tape: rawTape, signal, source: sourceLabel, authToken: rawAuthToken, requestSource, routeFamily, stalePageCache, ...queryParams } = params;
  const nextParams: QueryParams = {};
  Object.entries(queryParams).forEach(([key, value]) => {
    if (value === null || value === undefined || typeof value === "string" || typeof value === "number") {
      nextParams[key] = value;
    }
  });
  const tape = typeof rawTape === "string" ? rawTape.trim().toLowerCase() : "";
  const parsedLimit = Number(nextParams.limit);
  const requestSignal = signal instanceof AbortSignal ? signal : undefined;
  const source = typeof sourceLabel === "string" ? sourceLabel : "Feed";
  const authToken = typeof rawAuthToken === "string" ? rawAuthToken : undefined;

  if (Number.isFinite(parsedLimit) && parsedLimit > 0) {
    nextParams.limit = Math.min(Math.floor(parsedLimit), EVENTS_API_MAX_LIMIT);
  }

  if (tape === "congress") {
    nextParams.event_type = "congress_trade,congress_treasury_trade,congress_crypto_trade";
  } else if (tape === "insider") {
    nextParams.event_type = "insider_trade";
  } else if (tape === "government_contracts" || tape === "government_contract") {
    nextParams.event_type = "government_contract";
  } else if (tape === "institutional" || tape === "institutional_activity" || tape === "institutional_13f") {
    nextParams.event_type = INSTITUTIONAL_ACTIVITY_EVENT_TYPES.join(",");
  } else if (tape === "all" && routeFamily === "feed") {
    nextParams.event_type = FEED_ALL_EVENT_TYPES.join(",");
  } else {
    delete nextParams.event_type;
  }

  const url = buildApiUrl("/api/events", nextParams);
  if (process.env.NODE_ENV === "development") {
    console.info(`[feed] GET ${url}`);
  }
  const windowDays = isFiniteNumber(nextParams.recent_days) ? nextParams.recent_days : null;
  const cacheKey = `events:${url}`;
  // The interactive feed must see newly ingested disclosures immediately; keep only short in-memory dedupe.
  const bypassPublicFetchCache = !authToken && routeFamily === "feed" && (requestSource === "ssr" || requestSource === "client");
  const canShortCache = !authToken && requestSource !== "ssr" && nextParams.debug === undefined && !requestSignal?.aborted;
  const canShareServerInflight = typeof window === "undefined" && !authToken && requestSource === "ssr" && nextParams.debug === undefined;
  if (canShortCache || canShareServerInflight) {
    const now = Date.now();
    const cached = eventsCache.get(cacheKey);
    if (canShortCache && cached && cached.expiresAt > now) return cached.value;
    const pending = eventsPromises.get(cacheKey);
    if (pending) return raceWithAbort(pending, requestSignal);
  }

  const request = fetchJson<unknown>(url, {
    headers: authHeaders(authToken),
    cache: authToken || bypassPublicFetchCache ? "no-store" : "force-cache",
    next: authToken || bypassPublicFetchCache ? { revalidate: 0 } : { revalidate: stalePageCache ? PUBLIC_STALE_PAGE_REVALIDATE_SECONDS : 30 },
    signal: canShortCache || canShareServerInflight ? undefined : requestSignal,
    requestSource,
    routeFamily,
    source,
  }).then((response) => {
    const normalized = normalizeEventsResponse(response, windowDays);
    if (canShortCache) {
      eventsCache.set(cacheKey, { value: normalized, expiresAt: Date.now() + EVENTS_CACHE_TTL_MS });
      if (eventsCache.size > 80) {
        const staleKeys = [...eventsCache.entries()]
          .sort((left, right) => left[1].expiresAt - right[1].expiresAt)
          .slice(0, 20)
          .map(([key]) => key);
        staleKeys.forEach((key) => eventsCache.delete(key));
      }
    }
    return normalized;
  }).finally(() => {
    if (canShortCache || canShareServerInflight) eventsPromises.delete(cacheKey);
  });

  if (canShortCache || canShareServerInflight) eventsPromises.set(cacheKey, request);
  return raceWithAbort(request, requestSignal);
}

export async function getWatchlistEvents(id: number, params: QueryParamsWithRequestOptions): Promise<EventsResponse> {
  const { mode: rawMode, source: sourceLabel, signal, authToken: rawAuthToken, ...queryParams } = params;
  const nextParams: QueryParams = {};
  Object.entries(queryParams).forEach(([key, value]) => {
    if (value === null || value === undefined || typeof value === "string" || typeof value === "number") {
      nextParams[key] = value;
    }
  });
  const mode = typeof rawMode === "string" ? rawMode.trim().toLowerCase() : "";

  if (mode === "congress") {
    nextParams.types = "congress_trade";
  } else if (mode === "insider") {
    nextParams.types = "insider_trade";
  } else if (mode === "institutional") {
    nextParams.types = "institutional_buy,institutional_accumulation,institutional_distribution,new_institutional_position,major_holder_reduction,major_holder_exit,cluster_accumulation,cluster_distribution";
  } else if (mode === "government_contracts" || mode === "government_contract") {
    nextParams.types = "government_contract";
  } else if (mode === "news") {
    nextParams.types = "news_article";
  } else if (mode === "press") {
    nextParams.types = "press_release";
  } else {
    delete nextParams.types;
  }

  const authToken = typeof rawAuthToken === "string" ? rawAuthToken : undefined;
  const source = typeof sourceLabel === "string" ? sourceLabel : "WatchlistPage";

  return fetchJson<EventsResponse>(buildApiUrl(`/api/watchlists/${id}/events`, nextParams), {
    headers: authHeaders(authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    signal,
    source,
  });
}

export async function getWatchlistSignals(id: number, params: {
  mode?: SignalMode;
  side?: string;
  sort?: SignalSort;
  limit?: number;
  offset?: number;
  min_smart_score?: number;
  confirmation_band?: "all" | "active" | "weak" | "moderate" | "strong" | "exceptional" | "strong_plus";
  confirmation_direction?: "all" | SignalConfirmationDirection;
  min_confirmation_sources?: number;
  multi_source_only?: boolean;
  authToken?: string;
  signal?: AbortSignal;
  source?: string;
}): Promise<{ items: SignalItem[] }> {
  const data = await fetchJson<SignalItem[]>(buildApiUrl(`/api/watchlists/${id}/signals`, {
    mode: params.mode ?? "all",
    side: params.side,
    sort: params.sort ?? "smart",
    limit: params.limit,
    offset: params.offset,
    min_smart_score: params.min_smart_score,
    confirmation_band: params.confirmation_band,
    confirmation_direction: params.confirmation_direction,
    min_confirmation_sources: params.min_confirmation_sources,
    multi_source_only: params.multi_source_only ? "1" : undefined,
  }), {
    headers: authHeaders(params.authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    signal: params.signal,
    source: params.source ?? "WatchlistEvents",
  });

  return { items: Array.isArray(data) ? data : [] };
}

export async function getMemberProfile(bioguideId: string, options?: { source?: string; signal?: AbortSignal }): Promise<MemberProfile> {
  return fetchJson<MemberProfile>(buildApiUrl(`/api/members/${bioguideId}`), {
    signal: options?.signal,
    source: options?.source ?? "MemberProfile",
  });
}

export async function getInsiderSummary(
  reportingCik: string,
  lookbackDays: number,
  issuer?: string,
  options?: { source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<InsiderSummary> {
  return fetchJson<InsiderSummary>(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/summary`, {
      lookback_days: lookbackDays,
      issuer,
    }),
    {
      ...publicStalePageFetchInit(options?.stalePageCache),
      signal: options?.signal,
      source: options?.source ?? "InsiderSummary",
    },
  );
}

export async function getInsiderTrades(
  reportingCik: string,
  lookbackDays: number,
  limit = 50,
  issuer?: string,
  options?: { page?: number; source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<{
  reporting_cik: string;
  lookback_days: number;
  total?: number;
  page?: number;
  limit?: number;
  has_next?: boolean;
  items: InsiderTrade[];
}> {
  return fetchJson(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/trades`, {
      lookback_days: lookbackDays,
      limit,
      page: options?.page,
      issuer,
    }),
    {
      ...publicStalePageFetchInit(options?.stalePageCache),
      signal: options?.signal,
      source: options?.source ?? "InsiderTrades",
    },
  );
}

export async function getInsiderTopTickers(
  reportingCik: string,
  lookbackDays: number,
  limit = 10,
  issuer?: string,
  options?: { source?: string; signal?: AbortSignal },
): Promise<{ reporting_cik: string; lookback_days: number; items: InsiderTopTicker[] }> {
  return fetchJson(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/top-tickers`, {
      lookback_days: lookbackDays,
      limit,
      issuer,
    }),
    {
      signal: options?.signal,
      source: options?.source ?? "InsiderTopTickers",
    },
  );
}

export async function getInsiderAlphaSummary(
  reportingCik: string,
  params?: { lookback_days?: number; issuer?: string; source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<InsiderAlphaSummary> {
  return fetchJson<InsiderAlphaSummary>(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/alpha-summary`, {
      lookback_days: params?.lookback_days,
      issuer: params?.issuer,
    }),
    {
      ...publicStalePageFetchInit(params?.stalePageCache),
      signal: params?.signal,
      source: params?.source ?? "InsiderAlphaSummary",
    },
  );
}


export async function getMemberProfileBySlug(
  slug: string,
  params?: { include_trades?: boolean; source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<MemberProfile> {
  return fetchJson<MemberProfile>(
    buildApiUrl(`/api/members/by-slug/${encodeURIComponent(slug)}`, {
      activity_version: MEMBER_ACTIVITY_CACHE_VERSION,
      include_trades:
        params?.include_trades === undefined ? undefined : (params.include_trades ? 1 : 0),
    }),
    {
      ...memberActivityFetchInit(params?.stalePageCache),
      signal: params?.signal,
      source: params?.source ?? "MemberProfile",
    },
  );
}

export type MemberPerformance = {
  member_id: string;
  lookback_days: number;
  trade_count_total: number;
  trade_count_scored: number;
  pnl_status: string | null;
  avg_return: number | null;
  median_return: number | null;
  win_rate: number | null;
  avg_alpha: number | null;
  median_alpha: number | null;
  benchmark_symbol: string | null;
};

export type MemberAlphaTrade = {
  event_id: number;
  symbol: string;
  trade_type?: string | null;
  asof_date: string;
  return_pct: number | null;
  alpha_pct: number | null;
  holding_days?: number | null;
};

export type MemberPerformancePoint = {
  event_id: number;
  date?: string | null;
  symbol: string | null;
  trade_type?: string | null;
  asof_date: string | null;
  return_pct: number | null;
  alpha_pct: number | null;
  benchmark_return_pct: number | null;
  holding_days?: number | null;
  cumulative_return_pct: number | null;
  running_benchmark_return_pct: number | null;
  cumulative_alpha_pct: number | null;
  strategy_return_pct?: number | null;
  strategy_value?: number | null;
  benchmark_value?: number | null;
  benchmark_running_return_pct?: number | null;
  alpha?: number | null;
  active_positions?: number | null;
};

export type BenchmarkPerformancePoint = {
  asof_date: string | null;
  cumulative_return_pct: number | null;
};

export type MemberPortfolioPoint = {
  asof_date: string | null;
  strategy_value: number | null;
  benchmark_value: number | null;
  strategy_return_pct: number | null;
  benchmark_return_pct: number | null;
  alpha_pct: number | null;
  daily_return_pct: number | null;
  active_positions: number | null;
  exposure_pct: number | null;
  cash_pct: number | null;
};

export type MemberPortfolioPosition = {
  source_status?: string | null;
  canonical_source_event_id?: string | null;
  source_event_id: number | null;
  symbol: string | null;
  side: string | null;
  entry_date: string | null;
  exit_date: string | null;
  trade_date?: string | null;
  report_date?: string | null;
  entry_price: number | null;
  exit_price: number | null;
  shares: number | null;
  market_value: number | null;
  return_pct: number | null;
  amount_min?: number | null;
  amount_max?: number | null;
  status: string | null;
  skip_reason: string | null;
  skip_category?: string | null;
  source_type?: "disclosed_trade" | "estimated_opening_position" | string | null;
  source_reason?: string | null;
  confidence?: string | null;
  estimated_opening_value?: number | null;
  raw_estimated_opening_value?: number | null;
};

export type MemberPortfolioSummary = {
  starting_value: number | null;
  ending_value: number | null;
  benchmark_ending_value: number | null;
  total_return_pct: number | null;
  benchmark_return_pct: number | null;
  alpha_pct: number | null;
  cagr_pct: number | null;
  max_drawdown_pct: number | null;
  volatility_pct: number | null;
  sharpe_ratio: number | null;
  win_rate_pct: number | null;
  average_exposure_pct: number | null;
  ending_cash_pct: number | null;
  points_count: number;
  positions_count: number;
  skipped_events_count: number;
  skip_reason_summary?: Record<string, number>;
  skip_diagnostics?: Record<string, number>;
};

export type MemberPortfolioPerformance = {
  status: string;
  persisted_only: boolean;
  run_id?: number | null;
  entity_type: string;
  entity_id: string;
  lookback_days: number;
  mode: string;
  benchmark_symbol: string | null;
  start_date?: string | null;
  end_date?: string | null;
  requested_start_date?: string | null;
  effective_start_date?: string | null;
  effective_end_date?: string | null;
  effective_window_days?: number | null;
  effective_window_reason?: string | null;
  no_active_holdings?: boolean | null;
  warmup_diagnostics?: {
    warmup_start_date?: string | null;
    visible_start_date?: string | null;
    warmup_days?: number | null;
    opening_positions_count?: number | null;
    sale_without_position_before_warmup?: number | null;
    sale_without_position_after_warmup?: number | null;
    opening_position_estimated?: boolean | null;
    estimated_opening_positions_count?: number | null;
    estimated_opening_positions_symbols?: string[];
    estimated_opening_positions_value?: number | null;
    raw_estimated_opening_value?: number | null;
    scaled_estimated_opening_value?: number | null;
    estimated_opening_scale_factor?: number | null;
    estimated_opening_exposure_pct?: number | null;
    estimated_opening_method?: string | null;
    estimated_opening_cap?: number | null;
    opening_holdings_from_warmup?: number | null;
    opening_holdings_from_annual_disclosure?: number | null;
    annual_disclosure_opening_positions_symbols?: string[];
    annual_disclosure_opening_positions_value?: number | null;
    annual_disclosure_snapshot_positions_count?: number | null;
    annual_disclosure_snapshot_symbols?: string[];
    annual_disclosure_snapshot_value?: number | null;
    sale_without_position_before_estimation?: number | null;
    sale_without_position_after_estimation?: number | null;
  } | null;
  warmup_start_date?: string | null;
  visible_start_date?: string | null;
  opening_positions_count?: number | null;
  sale_without_position_before_warmup?: number | null;
  sale_without_position_after_warmup?: number | null;
  opening_position_estimated?: boolean | null;
  estimated_opening_positions_count?: number | null;
  estimated_opening_positions_symbols?: string[];
  estimated_opening_positions_value?: number | null;
  raw_estimated_opening_value?: number | null;
  scaled_estimated_opening_value?: number | null;
  estimated_opening_scale_factor?: number | null;
  estimated_opening_exposure_pct?: number | null;
  estimated_opening_method?: string | null;
  estimated_opening_cap?: number | null;
  opening_holdings_from_warmup?: number | null;
  opening_holdings_from_annual_disclosure?: number | null;
  annual_disclosure_opening_positions_symbols?: string[];
  annual_disclosure_opening_positions_value?: number | null;
  annual_disclosure_snapshot_positions_count?: number | null;
  annual_disclosure_snapshot_symbols?: string[];
  annual_disclosure_snapshot_value?: number | null;
  sale_without_position_before_estimation?: number | null;
  sale_without_position_after_estimation?: number | null;
  curve_quality_status?: "good" | "warning" | "poor" | string | null;
  longest_flat_segment_days?: number | null;
  max_exposure_pct?: number | null;
  pct_days_with_price_gaps?: number | null;
  data_coverage_notes?: string[];
  public_safety_flags?: string[];
  summary: MemberPortfolioSummary | null;
  points: MemberPortfolioPoint[];
  positions?: MemberPortfolioPosition[];
  skip_reason_summary?: Record<string, number>;
  skip_diagnostics?: Record<string, number>;
};

export type MemberReportedHoldings = {
  status: "ok" | "unavailable" | "skipped";
  member_id: string;
  source?: string | null;
  reason?: string | null;
  report: {
    document_id: string;
    filing_year: number;
    filing_type?: string | null;
    filing_date?: string | null;
    report_url?: string | null;
  } | null;
  positions_count?: number | null;
  visible_symbols?: string[];
  value_lower_bound?: number | null;
  value_upper_bound?: number | null;
  estimated_net_worth?: number | null;
  estimated_net_worth_is_conservative?: boolean;
  estimated_net_worth_method?: string | null;
  items: Array<{
    asset_name: string;
    symbol?: string | null;
    owner?: string | null;
    asset_type?: string | null;
    value_range?: string | null;
    value_min?: number | null;
    value_max?: number | null;
  }>;
};

export type MemberAlphaSummary = {
  member_id: string;
  lookback_days: number;
  benchmark_symbol: string | null;
  metric_definitions?: Record<string, string>;
  trades_analyzed: number;
  avg_return_pct: number | null;
  avg_alpha_pct: number | null;
  win_rate: number | null;
  avg_holding_days: number | null;
  best_trades: MemberAlphaTrade[];
  worst_trades: MemberAlphaTrade[];
  member_series?: MemberPerformancePoint[];
  benchmark_series?: BenchmarkPerformancePoint[];
  performance_series?: MemberPerformancePoint[];
};

export type MemberTradesResponse = {
  member_id: string;
  lookback_days: number;
  limit: number;
  items: MemberProfile["trades"];
};

type MemberAnalyticsParams = {
  lookback_days?: number;
};

export type CongressTraderLeaderboardTradeSort = "avg_alpha" | "avg_return" | "win_rate" | "trade_count";
export type CongressTraderLeaderboardPortfolioSort =
  | "alpha_pct"
  | "total_return_pct"
  | "cagr_pct"
  | "sharpe_ratio"
  | "max_drawdown_pct"
  | "win_rate_pct";
export type CongressTraderLeaderboardSort = CongressTraderLeaderboardTradeSort | CongressTraderLeaderboardPortfolioSort;
export type CongressTraderLeaderboardChamber = "all" | "house" | "senate";
export type CongressTraderLeaderboardSourceMode = "congress" | "insiders";
export type CongressTraderLeaderboardApiSourceMode = CongressTraderLeaderboardSourceMode | "all";
export type CongressTraderLeaderboardPerformanceModel = "outcomes" | "portfolio";
export type CongressTraderLeaderboardApiPerformanceModel = "trade_outcomes" | "portfolio";

export type CongressTraderLeaderboardRow = {
  rank: number;
  member_id: string;
  member_name: string;
  member_slug?: string | null;
  reporting_cik?: string | null;
  chamber: string | null;
  party: string | null;
  state?: string | null;
  symbol?: string | null;
  ticker?: string | null;
  company_name?: string | null;
  role?: string | null;
  trade_count_total: number;
  trade_count_scored: number;
  avg_return: number | null;
  median_return: number | null;
  win_rate: number | null;
  avg_alpha: number | null;
  median_alpha: number | null;
  benchmark_symbol: string | null;
  pnl_status: string | null;
  bioguide_id?: string | null;
  portfolio_entity_id?: string | null;
  portfolio_run_id?: number | null;
  lookback_days?: number | null;
  mode?: string | null;
  starting_value?: number | null;
  ending_value?: number | null;
  benchmark_ending_value?: number | null;
  total_return_pct?: number | null;
  benchmark_return_pct?: number | null;
  alpha_pct?: number | null;
  cagr_pct?: number | null;
  max_drawdown_pct?: number | null;
  volatility_pct?: number | null;
  sharpe_ratio?: number | null;
  win_rate_pct?: number | null;
  average_exposure_pct?: number | null;
  avg_priced_invested_value_pct?: number | null;
  min_priced_invested_value_pct?: number | null;
  positions_count?: number | null;
  skipped_events_count?: number | null;
  points_count?: number | null;
  status?: string | null;
  status_message?: string | null;
  curve_quality_status?: "good" | "warning" | "poor" | string | null;
  public_safety_flags?: string[];
  data_coverage?: {
    status?: string | null;
    curve_quality_status?: "good" | "warning" | "poor" | string | null;
    public_safety_flags?: string[];
    avg_priced_invested_value_pct?: number | null;
    min_priced_invested_value_pct?: number | null;
    points_count?: number | null;
    positions_count?: number | null;
    skipped_events_count?: number | null;
  } | null;
};

export type CongressTraderLeaderboardResponse = {
  lookback_days: number;
  chamber: CongressTraderLeaderboardChamber;
  source_mode: CongressTraderLeaderboardApiSourceMode;
  performance_model?: CongressTraderLeaderboardApiPerformanceModel;
  persisted_only?: boolean;
  mode?: string;
  sort: CongressTraderLeaderboardSort;
  min_trades?: number;
  limit: number;
  benchmark_symbol: string;
  quality_filter_applied?: boolean;
  excluded_poor_quality_count?: number;
  included_quality_statuses?: string[];
  metadata?: {
    performance_model?: CongressTraderLeaderboardApiPerformanceModel;
    persisted_only?: boolean;
    lookback_days?: number;
    mode?: string;
    sort?: string;
    rows_returned?: number;
    missing_portfolio_runs_count?: number;
    quality_filter_applied?: boolean;
    excluded_poor_quality_count?: number;
    included_quality_statuses?: string[];
    generated_at?: string;
  };
  rows: CongressTraderLeaderboardRow[];
};

export type CachedLeaderboardSection = "top-stocks" | "congress_members" | "insiders" | "institutions";

export type CachedLeaderboardResponse = {
  locked_ranks?: number[];
  preview?: boolean;
  key?: string;
  items: Record<string, unknown>[];
  generated_at: string | null;
  timeframe_label?: string;
  sort?: string | null;
  methodology?: string;
  empty_message?: string;
  metadata?: Record<string, unknown>;
};

export type LeaderboardDashboardResponse = {
  top_stocks: CachedLeaderboardResponse;
  congress: CachedLeaderboardResponse | null;
  insiders: CachedLeaderboardResponse | null;
  institutions: CachedLeaderboardResponse | null;
  can_view_performance: boolean;
  can_view_institutions: boolean;
};

/** Reads true ranks #3–#5 from already-prepared daily snapshots. */
export async function getLeaderboardPreview(params?: { source?: string }): Promise<LeaderboardDashboardResponse> {
  const url = buildApiUrl("/api/leaderboards/preview", { version: 2 });
  const request = () => fetchJson<LeaderboardDashboardResponse>(url, {
    cache: "no-store",
    next: { revalidate: 0 },
    source: params?.source ?? "LeaderboardsPreview",
  });
  return serverCachedJson(`leaderboards-preview:${url}`, request);
}

export type ResearchMemoryClaim = { id?: string; claim_type: string; subject: string; metric?: string | null; expected_direction?: string | null; expected_magnitude?: string | null; expected_timeframe?: string | null; importance: "low" | "medium" | "high" | string; monitoring_mode: "structured_metric" | "event" | "semantic" | "hybrid" | "manual" | string; coverage_level: "fully_monitored" | "partially_monitored" | "news_monitored" | "manual_review_required" | string; user_confirmed?: boolean };
export type ResearchMemoryCatalyst = { id?: string; title: string; catalyst_type: string; expected_date?: string | null; expected_window_start?: string | null; expected_window_end?: string | null; status: string; monitoring_mode: string; importance: string };
export type ResearchMemoryRisk = { id?: string; title: string; risk_type: string; severity: string; monitoring_mode: string };
export type ResearchMemoryInvalidator = { id?: string; description: string; condition_type: string; metric?: string | null; operator?: string | null; threshold?: string | null; time_window?: string | null; severity: string; monitoring_mode: string };
export type ResearchMemoryStructure = { title: string; summary: string; orientation: "bullish" | "bearish" | "neutral" | string; target_horizon?: string | null; original_text?: string | null; source_type: "walnut_suggested" | "template" | "custom" | string; template_id?: string | null; status?: string; claims: ResearchMemoryClaim[]; catalysts: ResearchMemoryCatalyst[]; risks: ResearchMemoryRisk[]; invalidators: ResearchMemoryInvalidator[] };
export type ResearchMemoryMarketPoint = { price: number | null; price_as_of: string | null; price_source: string; day_change: number | null; day_change_percent: number | null; is_stale: boolean; score: number | null; direction: string | null; score_as_of: string | null; methodology_version_id: number | null };
export type ResearchMemoryMarket = { baseline: ResearchMemoryMarketPoint & { kind: "captured" | "historical"; thesis_created_at: string }; current: ResearchMemoryMarketPoint; price_change: number | null; price_change_percent: number | null; price_change_unavailable_reason: string | null; score_change: number | null; score_methodology_changed: boolean };
export type ResearchMemoryThesis = ResearchMemoryStructure & { market?: ResearchMemoryMarket; id: string; security_id: number; ticker: string; company_name: string; status: "draft" | "active" | "paused" | "archived" | string; created_at?: string | null; updated_at?: string | null; started_monitoring_at?: string | null; phase_one_notice?: string };
export type ResearchMemorySuggestion = { id: string; suggestion_type: string; title: string; summary: string; orientation: string; evidence_basis: string[]; structured_thesis: ResearchMemoryStructure; monitoring_coverage: string[] };
export type ResearchMemoryTemplate = { id: string; title: string; description: string; orientation: string };
export type ResearchMemoryEvidenceMatch = { id: string; relationship: string; relevance: string; confidence: string; reason: string; match_method: string; claim_snapshot?: { subject?: string; metric?: string; expected_direction?: string }; created_at?: string | null; evidence_snapshot: { headline?: string; summary?: string; source_url?: string | null; source_type?: string; source_locator?: string; evidence_excerpt?: string; published_at?: string | null; watch_item?: string | null } };
export type OperationalIntelligenceItem = { id: string; title: string; summary: string; event_type: string; source_type: string; source_url?: string | null; published_at?: string | null; materiality: string; confidence?: "high" | "medium" | "low"; evidence_excerpt?: string | null };
export type ResearchSourceCoverage = { source_type: string; status: string; last_checked_at: string | null; last_success_at: string | null; documents_seen: number; provider?: string; complete?: boolean; message?: string; reason?: string };
export type TickerOperationalIntelligence = { symbol: string; status: "ok" | "empty" | string; source_version: string; catalysts: OperationalIntelligenceItem[]; risks: OperationalIntelligenceItem[]; opportunities: OperationalIntelligenceItem[]; watch_next: OperationalIntelligenceItem[]; coverage: ResearchSourceCoverage[]; lookback_days: number };

function researchMemoryInit(method: string, payload?: unknown): ApiRequestInit {
  return { method, headers: { "Content-Type": "application/json" }, body: payload === undefined ? undefined : JSON.stringify(payload), cache: "no-store", next: { revalidate: 0 }, source: "ResearchMemory" };
}

export async function getResearchMemories(): Promise<{ items: ResearchMemoryThesis[] }> { return fetchJson(buildApiUrl("/api/research-memory"), researchMemoryInit("GET")); }
export async function getResearchMemory(id: string, authToken?: string): Promise<ResearchMemoryThesis> { return fetchJson(buildApiUrl(`/api/research-memory/${encodeURIComponent(id)}`), { ...researchMemoryInit("GET"), headers: authHeaders(authToken) }); }
export async function getResearchMemoryTemplates(): Promise<{ items: ResearchMemoryTemplate[] }> { return fetchJson(buildApiUrl("/api/research-memory/templates"), researchMemoryInit("GET")); }
export async function getResearchMemoryTemplateDraft(templateId: string, ticker: string): Promise<{ security_id: number; ticker: string; structure: ResearchMemoryStructure }> { return fetchJson(buildApiUrl(`/api/research-memory/templates/${encodeURIComponent(templateId)}/draft`, { ticker }), researchMemoryInit("GET")); }
export async function getResearchMemorySuggestions(ticker: string): Promise<{ security_id: number; ticker: string; items: ResearchMemorySuggestion[] }> { return fetchJson(buildApiUrl(`/api/research-memory/suggestions/${tickerPathSymbol(ticker)}`), researchMemoryInit("GET")); }
export async function getResearchMemorySuggestionDraft(ticker: string, suggestionId: string): Promise<{ security_id: number; ticker: string; structure: ResearchMemoryStructure }> { return fetchJson(buildApiUrl(`/api/research-memory/suggestions/${tickerPathSymbol(ticker)}/${encodeURIComponent(suggestionId)}/draft`), researchMemoryInit("GET")); }
export async function compileResearchMemoryThesis(payload: { security_id?: number; ticker?: string; original_text: string }): Promise<{ security_id: number; ticker: string; structure: ResearchMemoryStructure }> { return fetchJson(buildApiUrl("/api/research-memory/compile"), researchMemoryInit("POST", payload)); }
export async function createResearchMemoryDraft(payload: { security_id?: number; ticker?: string; structure: ResearchMemoryStructure }): Promise<ResearchMemoryThesis> { return fetchJson(buildApiUrl("/api/research-memory/drafts"), researchMemoryInit("POST", payload)); }
export async function updateResearchMemory(id: string, structure: ResearchMemoryStructure): Promise<ResearchMemoryThesis> { return fetchJson(buildApiUrl(`/api/research-memory/${encodeURIComponent(id)}`), researchMemoryInit("PUT", { structure })); }
export async function activateResearchMemory(id: string): Promise<ResearchMemoryThesis> { return fetchJson(buildApiUrl(`/api/research-memory/${encodeURIComponent(id)}/activate`), researchMemoryInit("POST")); }
export async function getTickerResearchMemories(ticker: string): Promise<{ ticker: string; count: number; items: { id: string; title: string; status: string }[] }> { return fetchJson(buildApiUrl(`/api/research-memory/ticker/${tickerPathSymbol(ticker)}/active`), researchMemoryInit("GET")); }
export async function getResearchMemoryMatches(id: string): Promise<{ items: ResearchMemoryEvidenceMatch[] }> { return fetchJson(buildApiUrl(`/api/research-memory/${encodeURIComponent(id)}/matches`, { limit: 12 }), researchMemoryInit("GET")); }
export async function getTickerOperationalIntelligence(symbol: string): Promise<TickerOperationalIntelligence> { return fetchJson(buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/operational-intelligence`), { cache: "no-store", next: { revalidate: 0 }, source: "TickerOperationalIntelligence" }); }

/** Reads the prebuilt dashboard bundle; the API never calculates rankings here. */
export async function getLeaderboardDashboard(params?: { authToken?: string; source?: string }): Promise<LeaderboardDashboardResponse> {
  const url = buildApiUrl("/api/leaderboards/dashboard");
  const init: ApiRequestInit = {
    headers: authHeaders(params?.authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    source: params?.source ?? "LeaderboardsPage",
  };
  try {
    return await fetchJson<LeaderboardDashboardResponse>(url, init);
  } catch (error) {
    if (!(error instanceof ApiError) || error.status !== 503) throw error;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    return fetchJson<LeaderboardDashboardResponse>(url, init);
  }
}

/** Reads a prepared daily leaderboard snapshot. It never recomputes rankings. */
export async function getCachedLeaderboard(
  section: CachedLeaderboardSection,
  params?: { authToken?: string; source?: string },
): Promise<CachedLeaderboardResponse> {
  const url = buildApiUrl(`/api/leaderboards/${section}`);
  const init: ApiRequestInit = {
    headers: authHeaders(params?.authToken),
    // The payload itself is the once-daily backend snapshot. Avoid preserving
    // a transient availability failure in the server fetch cache.
    cache: "no-store",
    next: { revalidate: 0 },
    source: params?.source ?? "LeaderboardsDashboard",
  };
  try {
    return await fetchJson<CachedLeaderboardResponse>(url, init);
  } catch (error) {
    // A just-released backend can briefly reject a request while its worker
    // pool is draining. One retry lets the dashboard render the same snapshot.
    if (!(error instanceof ApiError) || error.status !== 503) throw error;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    return fetchJson<CachedLeaderboardResponse>(url, init);
  }
}

export type ScreenerApiActivityOverlay = {
  present: boolean;
  label: string;
  direction?: string | null;
  freshness_days?: number | null;
  locked?: boolean;
};

export type ScreenerApiRow = {
  symbol: string;
  company_name: string;
  sector?: string | null;
  industry?: string | null;
  market_cap?: number | null;
  price?: number | null;
  volume?: number | null;
  avg_volume?: number | null;
  rel_volume?: number | null;
  price_move_pct?: number | null;
  rsi?: number | null;
  macd_state?: string | null;
  trend_state?: string | null;
  beta?: number | null;
  country?: string | null;
  exchange?: string | null;
  trailing_pe?: number | null;
  forward_pe?: number | null;
  price_sales?: number | null;
  ev_ebitda?: number | null;
  gross_margin?: number | null;
  operating_margin?: number | null;
  net_margin?: number | null;
  roe?: number | null;
  roic?: number | null;
  revenue_growth?: number | null;
  eps_growth?: number | null;
  ebitda_growth?: number | null;
  fcf_growth?: number | null;
  debt_equity?: number | null;
  current_ratio?: number | null;
  net_debt_ebitda?: number | null;
  eps_ttm?: number | null;
  fcf?: number | null;
  fcf_margin?: number | null;
  earnings_yield?: number | null;
  congress_activity: ScreenerApiActivityOverlay;
  insider_activity: ScreenerApiActivityOverlay;
  confirmation: {
    score: number | null;
    band: string;
    direction: string;
    status: string;
    locked?: boolean;
  };
  why_now: {
    state: string;
    headline: string;
    locked?: boolean;
  };
  signal_freshness: {
    freshness_score: number | null;
    freshness_state: string;
    freshness_label: string;
    locked?: boolean;
  };
  ticker_url?: string;
  government_contracts_status?: string | null;
  government_contracts_active?: boolean | null;
  government_contracts_count?: number | null;
  government_contracts_total_amount?: number | null;
  government_contracts_latest_date?: string | null;
  government_contracts_top_agency?: string | null;
  analyst_consensus_active?: boolean | null;
  analyst_consensus_direction?: string | null;
  analyst_consensus_recommendation?: string | null;
  analyst_consensus_sentiment?: number | null;
  analyst_consensus_upside?: number | null;
  analyst_consensus_median_upside?: number | null;
  analyst_consensus_ratings?: number | null;
  analyst_consensus_dispersion?: number | null;
  analyst_consensus_snapshot_date?: string | null;
  analyst_consensus_status?: string | null;
  options_flow_active?: boolean | null;
  options_flow_score?: number | null;
  options_flow_direction?: string | null;
  options_flow_expiration?: string | null;
  options_flow_intensity?: string | null;
  options_flow_total_premium?: number | null;
  options_flow_status?: string | null;
  options_flow_locked?: boolean | null;
  institutional_activity_active?: boolean | null;
  institutional_activity_direction?: string | null;
  institutional_activity_net_activity?: number | null;
  institutional_activity_institution_count?: number | null;
  institutional_activity_total_value?: number | null;
  institutional_activity_ownership_pct?: number | null;
  institutional_activity_holders_increased?: number | null;
  institutional_activity_holders_reduced?: number | null;
  institutional_activity_new_positions?: number | null;
  institutional_activity_exits?: number | null;
  institutional_activity_holder_breadth?: number | null;
  institutional_activity_materiality_score?: number | null;
  institutional_activity_latest_date?: string | null;
  institutional_activity_status?: string | null;
  institutional_activity_locked?: boolean | null;
};

export type ScreenerApiResponse = {
  items: ScreenerApiRow[];
  page: number;
  page_size: number;
  returned: number;
  total_available: number;
  has_next: boolean;
  lookback_days: number;
  result_cap?: number;
  overlay_availability?: {
    government_contracts?: { enabled: boolean; status: string; filterable: boolean; locked?: boolean; required_plan?: string | null };
    options_flow?: { enabled: boolean; status: string; filterable: boolean; locked?: boolean; required_plan?: string | null };
    institutional_activity?: { enabled: boolean; status: string; filterable: boolean; locked?: boolean; required_plan?: string | null };
  };
  access?: {
    tier?: string;
    intelligence_locked?: boolean;
    options_flow_locked?: boolean;
    institutional_activity_locked?: boolean;
    presets_locked?: boolean;
    monitoring_locked?: boolean;
    csv_export_locked?: boolean;
    csv_export_required_plan?: "free" | "premium" | "pro" | string;
    saved_screens_limit?: number;
  };
};

export async function getScreener(params?: QueryParams & { authToken?: string }): Promise<ScreenerApiResponse> {
  const nextParams: QueryParams = { ...(params ?? {}) };
  const authToken = typeof params?.authToken === "string" ? params.authToken : undefined;
  delete nextParams.authToken;
  return fetchJson<ScreenerApiResponse>(buildApiUrl("/api/screener", nextParams), {
    headers: authHeaders(authToken),
    cache: "no-store",
    next: { revalidate: 0 },
  });
}

export async function getMemberPerformance(
  bioguideId: string,
  params?: MemberAnalyticsParams & { source?: string; signal?: AbortSignal },
): Promise<MemberPerformance> {
  return fetchJson<MemberPerformance>(
    buildApiUrl(`/api/members/${bioguideId}/performance`, {
      lookback_days: params?.lookback_days,
    }),
    {
      signal: params?.signal,
      source: params?.source ?? "MemberAnalytics",
    },
  );
}

export async function getMemberAlphaSummary(
  bioguideId: string,
  params?: MemberAnalyticsParams & { source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<MemberAlphaSummary> {
  return fetchJson<MemberAlphaSummary>(
    buildApiUrl(`/api/members/${bioguideId}/alpha-summary`, {
      activity_version: MEMBER_ACTIVITY_CACHE_VERSION,
      lookback_days: params?.lookback_days,
    }),
    {
      ...memberActivityFetchInit(params?.stalePageCache),
      signal: params?.signal,
      source: params?.source ?? "MemberAnalytics",
    },
  );
}

export async function getMemberPortfolioPerformance(
  bioguideId: string,
  params?: MemberAnalyticsParams & { mode?: string; source?: string; signal?: AbortSignal },
): Promise<MemberPortfolioPerformance> {
  return fetchJson<MemberPortfolioPerformance>(
    buildApiUrl(`/api/members/${bioguideId}/portfolio-performance`, {
      lookback_days: params?.lookback_days,
      mode: params?.mode,
    }),
    {
      signal: params?.signal,
      source: params?.source ?? "MemberAnalytics",
    },
  );
}

export async function searchRetirementParticipants(query: string, signal?: AbortSignal): Promise<SearchSuggestResponse> {
  return fetchJson<SearchSuggestResponse>(
    buildApiUrl("/api/search/suggest", { q: query, limit: 20, mode: "deep" }),
    { signal, cache: "no-store", source: "RetirementCalculator" },
  );
}

export async function getInsiderPortfolioPerformance(reportingCik: string, issuer?: string, signal?: AbortSignal): Promise<MemberPortfolioPerformance> {
  return fetchJson<MemberPortfolioPerformance>(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/portfolio-performance`, { lookback_days: 1095, mode: "realistic_disclosure_lag", issuer }),
    { signal, source: "RetirementCalculator" },
  );
}

export async function getMemberReportedHoldings(
  bioguideId: string,
  params?: { source?: string; signal?: AbortSignal },
): Promise<MemberReportedHoldings> {
  return fetchJson<MemberReportedHoldings>(
    buildApiUrl(`/api/members/${bioguideId}/reported-holdings`),
    {
      signal: params?.signal,
      source: params?.source ?? "MemberAnalytics",
    },
  );
}

export async function getMemberTrades(
  bioguideId: string,
  params?: { lookback_days?: number; limit?: number; source?: string; signal?: AbortSignal; stalePageCache?: boolean },
): Promise<MemberTradesResponse> {
  return fetchJson<MemberTradesResponse>(
    buildApiUrl(`/api/members/${bioguideId}/trades`, {
      activity_version: MEMBER_ACTIVITY_CACHE_VERSION,
      lookback_days: params?.lookback_days,
      limit: params?.limit,
    }),
    {
      ...memberActivityFetchInit(params?.stalePageCache),
      signal: params?.signal,
      source: params?.source ?? "MemberAnalytics",
    },
  );
}

export async function getCongressTraderLeaderboard(params?: {
  lookback_days?: number;
  chamber?: CongressTraderLeaderboardChamber;
  source_mode?: CongressTraderLeaderboardSourceMode;
  performance_model?: "portfolio" | "trade_outcomes" | "outcomes";
  mode?: string;
  sort?: CongressTraderLeaderboardSort;
  min_trades?: number;
  limit?: number;
  authToken?: string;
  signal?: AbortSignal;
  source?: string;
}): Promise<CongressTraderLeaderboardResponse> {
  const url = buildApiUrl("/api/leaderboards/congress-traders", {
    lookback_days: params?.lookback_days,
    chamber: params?.chamber,
    source_mode: params?.source_mode,
    performance_model: params?.performance_model === "outcomes" ? "trade_outcomes" : params?.performance_model,
    mode: params?.mode,
    sort: params?.sort,
    min_trades: params?.min_trades,
    limit: params?.limit,
  });
  const init: ApiRequestInit = {
    headers: authHeaders(params?.authToken),
    signal: params?.signal,
    source: params?.source ?? "Leaderboards",
  };
  try {
    return await fetchJson<CongressTraderLeaderboardResponse>(url, init);
  } catch (error) {
    if (!(error instanceof ApiError) || error.status !== 503 || params?.signal?.aborted) throw error;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    if (params?.signal?.aborted) throw error;
    return fetchJson<CongressTraderLeaderboardResponse>(url, init);
  }
}

export async function getTickerProfile(symbol: string, options?: { source?: string; signal?: AbortSignal; stalePageCache?: boolean }): Promise<TickerProfile> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}`, {
    context_version: TICKER_CONTEXT_BUNDLE_CACHE_VERSION,
  });
  if (typeof window === "undefined" && !options?.signal) {
    return serverCachedJson(
      `ticker-profile:${url}`,
      () => fetchJson<TickerProfile>(url, {
        ...tickerPageFetchInit(options?.stalePageCache),
        source: options?.source ?? "TickerProfile",
      }),
    );
  }
  return clientCachedJson<TickerProfile>(
    `ticker-profile:${url}`,
    options?.signal,
    (signal) => fetchJson<TickerProfile>(url, {
      ...tickerPageFetchInit(options?.stalePageCache),
      signal,
      source: options?.source ?? "TickerProfile",
    }),
  );
}

export async function getSeoSnapshot(entityType: SeoSnapshotEntityType, entityKey: string, options?: { source?: string; signal?: AbortSignal; stalePageCache?: boolean }): Promise<SeoSnapshotResponse> {
  return fetchJson<SeoSnapshotResponse>(buildApiUrl(`/api/seo-snapshots/${encodeURIComponent(entityType)}/${encodeURIComponent(entityKey)}`), {
    // The endpoint already reads persisted snapshots. Do not retain a missing
    // ticker in Next's data cache after a background refresh creates it.
    ...(entityType === "ticker" ? { cache: "no-store" as const } : publicStalePageFetchInit(options?.stalePageCache)),
    signal: options?.signal,
    source: options?.source ?? "SeoSnapshot",
    requestSource: "ssr",
  });
}

export async function getSeoSnapshotIndex(entityType: SeoSnapshotEntityType, options?: { source?: string; signal?: AbortSignal; limit?: number }): Promise<SeoSnapshotIndexResponse> {
  return fetchJson<SeoSnapshotIndexResponse>(buildApiUrl(`/api/seo-snapshots/${encodeURIComponent(entityType)}`, { limit: options?.limit }), {
    cache: "no-store",
    next: { revalidate: 0 },
    signal: options?.signal,
    source: options?.source ?? "SeoSnapshotIndex",
    requestSource: "ssr",
  });
}

export async function getTickerGovernmentContracts(symbol: string, params?: { lookback_days?: number; min_amount?: number; limit?: number; page?: number; activeUser?: boolean; signal?: AbortSignal; source?: string; stalePageCache?: boolean }): Promise<TickerGovernmentContractsResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/government-contracts`, {
    lookback_days: params?.lookback_days,
    min_amount: params?.min_amount,
    limit: params?.limit,
    page: params?.page,
  });
  const request = () => fetchJson<TickerGovernmentContractsResponse>(url, {
    headers: params?.activeUser ? { "X-Walnut-Active-User": "browser" } : undefined,
    ...publicStalePageFetchInit(Boolean(params?.stalePageCache && !params?.activeUser)),
    signal: params?.signal,
    source: params?.source ?? "TickerGovernmentContracts",
  });
  const canShareServerRequest = typeof window === "undefined" && !params?.activeUser && !params?.signal;
  return canShareServerRequest
    ? serverInflightJson(`ticker-government-contracts:${url}`, request, params?.signal)
    : request();
}

export type AdminResearchBriefConfig = {
  ticker: string;
  research_question: string;
  desired_angle: string;
  comparison_ticker?: string | null;
  comparison_tickers: string[];
  time_horizon: string;
  intended_audience: string;
  judgment_preference: string;
  additional_context?: string | null;
  include_sections: string[];
  length: string;
  tone: string;
  external_research_mode: string;
  section_format: string;
  selected_model?: string | null;
  include_charts: boolean;
  include_source_links: boolean;
  include_confirmation_score: boolean;
  include_cross_source_confirmations: boolean;
  premium_required?: boolean;
  required_plan?: "premium" | "pro" | null;
  generate_thumbnail: boolean;
  hero_image?: string | null;
  manual_source_url?: string | null;
  target_keyword?: string | null;
  secondary_keywords?: string[];
  search_intent?: string | null;
  content_type?: string | null;
  client_request_id?: string | null;
};

export type AdminResearchBriefArticle = {
  title: string;
  slug: string;
  subtitle: string;
  summary: string;
  preview_body?: string;
  judgment: string;
  walnut_call?: string;
  confidence?: string;
  confirmation_score_included?: boolean;
  premium_required?: boolean;
  required_plan?: "premium" | "pro" | null;
  access?: {
    premium_required?: boolean;
    required_plan?: "premium" | "pro" | null;
    full_article_visible?: boolean;
  };
  primary_ticker: string;
  comparison_tickers: string[];
  category: string;
  reading_minutes: number;
  preview_section_count?: number | null;
  hero_image?: string | null;
  current_data_as_of?: string;
  paywall_copy?: {
    heading?: string;
    description?: string;
    cta_label?: string;
    secondary_cta_label?: string;
  };
  analytics?: Record<string, string | number | boolean | null>;
  reddit_post?: string;
  signal_results?: Array<{
    ticker: string;
    eventDate: string;
    storedSignal: string;
    startClose: string;
    latestClose: string;
    returnPct: string;
    aligned: boolean;
    signalDirection: string;
  }>;
  price_move_charts?: Array<{
    ticker: string;
    startDate: string;
    latestDate: string;
    startClose: number;
    latestClose: number;
    returnPct: string;
    aligned: boolean;
  }>;
  sections: Array<{ key: string; heading: string; body_markdown: string }>;
  key_points: string[];
  catalysts: string[];
  risks: string[];
  watch_items: string[];
  data_freshness: string[];
  missing_data_notes: string[];
  source_links?: Array<{ label: string; url: string; source_type: string }>;
  thumbnail_asset?: {
    image_title: string;
    image_prompt: string;
    asset_type: string;
    url: string;
    thumbnail_url: string;
    source_notes: string;
    created_at: string;
  };
  suggested_card: {
    title: string;
    description: string;
    judgment: string;
    tickers: string[];
  };
  seo: {
    title: string;
    description: string;
  };
};

export type AdminResearchBriefValidation = {
  status: "passed" | "failed" | string;
  warnings: Array<{ code: string; message: string; blocking?: boolean }>;
  numeric_claims: string[];
  source_link_count: number;
  estimated_reading_minutes: number;
  labels?: Record<string, "passed" | "repaired" | "failed" | string>;
  source_discovery?: Record<string, unknown>;
  research_readiness?: Record<string, unknown>;
  publication_readiness?: Record<string, unknown>;
};

export type AdminResearchBriefDraft = {
  id: string;
  status: "generating" | "draft" | "ready_for_review" | "published" | "unpublished" | "failed" | string;
  created_by?: number | null;
  created_by_email?: string | null;
  created_at: string;
  updated_at: string;
  published_at?: string | null;
  scheduled_at?: string | null;
  approved_at?: string | null;
  generated_at?: string | null;
  data_as_of?: string | null;
  earnings_period_used?: string | null;
  campaign_id?: string | null;
  campaign_item_id?: string | null;
  campaign_name?: string | null;
  campaign_theme?: string | null;
  generator_version?: string | null;
  last_publish_error?: string | null;
  target_keyword?: string | null;
  secondary_keywords?: string[];
  search_intent?: string | null;
  index_status?: "indexed" | "crawled_not_indexed" | "discovered" | "unknown" | string;
  first_seen_indexed_at?: string | null;
  last_checked_at?: string | null;
  search_console_impressions?: number | null;
  search_console_clicks?: number | null;
  average_position?: number | null;
  model: string;
  prompt_version: string;
  research_context_timestamp?: string | null;
  primary_ticker: string;
  comparison_ticker?: string | null;
  comparison_tickers?: string[];
  config: AdminResearchBriefConfig;
  article: AdminResearchBriefArticle;
  validation: AdminResearchBriefValidation;
  diagnostics?: {
    elapsed_ms?: number;
    storage?: string;
    usage?: Record<string, unknown>;
  };
  research_context?: Record<string, unknown>;
};

export type AdminResearchBriefJob = {
  job_id: string;
  status: "queued" | "running" | "completed" | "failed" | "cancelled" | string;
  client_request_id?: string | null;
  ticker?: string | null;
  model?: string | null;
  external_research_mode?: string | null;
  section_format?: string | null;
  generate_thumbnail?: boolean | null;
  progress_step?: string | null;
  progress_message?: string | null;
  source_links_count?: number;
  numeric_claims_count?: number;
  validation_status?: string | null;
  draft_id?: string | null;
  error_message_safe?: string | null;
  created_at?: string | null;
  started_at?: string | null;
  updated_at?: string | null;
  completed_at?: string | null;
  failed_at?: string | null;
};

export type AdminResearchCampaignTheme = {
  key: string;
  label: string;
  content_type: "ticker" | "non_ticker" | string;
  intent: string;
};

export type AdminResearchCampaignItem = {
  id: string;
  campaign_id: string;
  ticker?: string | null;
  topic?: string | null;
  generate_at?: string | null;
  publish_at?: string | null;
  status: string;
  research_article_id?: string | null;
  generated_at?: string | null;
  target_keyword?: string | null;
  last_error?: string | null;
};

export type AdminResearchCampaign = {
  id: string;
  name: string;
  theme: string;
  content_type: "ticker" | "non_ticker" | string;
  active: boolean;
  cadence: string;
  config: Record<string, unknown> & {
    tickers?: string[];
    topic?: string;
    theme_label?: string;
    article_count?: number;
    window_days?: number;
    publish_start_at?: string;
    publish_time?: string;
    target_keyword?: string;
    secondary_keywords?: string[];
    search_intent?: string;
    target_keywords?: Record<string, string>;
    target_search_intents?: Record<string, string>;
    source_opportunity_ids?: string[];
    planned_articles?: AdminResearchCampaignPlannedArticle[];
  };
  created_by?: number | null;
  created_by_email?: string | null;
  generated_count?: number;
  approved_count?: number;
  rejected_count?: number;
  published_count?: number;
  item_count?: number;
  pending_count?: number;
  created_at?: string | null;
  updated_at?: string | null;
  items?: AdminResearchCampaignItem[];
};

export type AdminResearchCampaignPlannedArticle = {
  id?: string;
  opportunity_id?: string | null;
  content_type: "ticker" | "non_ticker" | string;
  ticker?: string | null;
  topic?: string | null;
  target_keyword: string;
  search_intent?: string | null;
  secondary_keywords?: string[];
};

export type AdminResearchCampaignPayload = {
  name: string;
  theme: string;
  content_type: "ticker" | "non_ticker";
  tickers: string[];
  topic?: string | null;
  cadence: string;
  publish_start_at?: string | null;
  publish_time?: string | null;
  article_count: number;
  window_days: number;
  active: boolean;
  target_keyword?: string | null;
  secondary_keywords?: string[];
  search_intent?: string | null;
  target_keywords?: Record<string, string>;
  target_search_intents?: Record<string, string>;
  source_opportunity_ids?: string[];
  planned_articles?: AdminResearchCampaignPlannedArticle[];
};

export type AdminResearchKeywordOpportunity = {
  id: string;
  status: "new" | "used" | "dismissed" | string;
  target_keyword: string;
  secondary_keywords: string[];
  search_intent: string;
  content_type: "ticker" | "non_ticker" | string;
  ticker?: string | null;
  topic?: string | null;
  recommended_theme: string;
  trend_signal: "rising" | "recent" | "evergreen" | "unclear" | string;
  competition_assessment: "lower" | "moderate" | "higher" | "unknown" | string;
  opportunity_score: number;
  rationale: string;
  walnut_angle: string;
  source_urls: string[];
  metric_note: string;
  revision_count?: number;
  last_revision_instructions?: string | null;
  discovered_at?: string | null;
  updated_at?: string | null;
};

export type AdminResearchKeywordDiscovery = {
  items: AdminResearchKeywordOpportunity[];
  market_note: string;
  metric_provider_configured: boolean;
  metric_provider_note: string;
};

export type AdminResearchPublishingHealth = {
  published_last_30_days: number;
  indexed: number;
  crawled_not_indexed: number;
  discovered: number;
  unknown: number;
  indexation_rate?: number | null;
  median_days_to_index?: number | null;
  average_impressions_per_indexed_brief?: number | null;
  average_position?: number | null;
  daily_automated_publish_cap: number;
  campaign_schedule_enabled?: boolean;
  cadence_warning?: string | null;
};

export type PublicResearchBriefCard = {
  slug: string;
  route: string;
  title: string;
  description: string;
  tickers: string[];
  category: string;
  judgment?: "bullish" | "bearish" | "mixed" | "macro" | "policy" | "neutral" | string | null;
  publishedAt: string;
  updatedAt?: string;
  readingMinutes: number;
  generated?: boolean;
  premium?: boolean;
  requiredPlan?: "premium" | "pro" | string | null;
};

export async function getAdminResearchBriefOptions(): Promise<{
  angles: string[];
  time_horizons: string[];
  audiences: string[];
  judgment_preferences: string[];
  lengths: string[];
  tones: string[];
  external_research_modes: string[];
  section_formats: string[];
  model_options: string[];
  model_default: string;
  model_descriptions: Record<string, string>;
  model_labels: Record<string, string>;
  sections: string[];
  publication_default: string;
  storage: string;
  campaign_themes?: AdminResearchCampaignTheme[];
}> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/options"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function validateAdminResearchBriefTicker(symbol: string): Promise<{ symbol: string; identity: Record<string, unknown> }> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/validate-ticker", { symbol }), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function getAdminResearchCampaignThemes(): Promise<{ items: AdminResearchCampaignTheme[] }> {
  return fetchJson<{ items: AdminResearchCampaignTheme[] }>(buildApiUrl("/api/admin/research-briefs/campaign-themes"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchCampaigns",
  });
}

export async function getAdminResearchCampaigns(): Promise<{ items: AdminResearchCampaign[] }> {
  return fetchJson<{ items: AdminResearchCampaign[] }>(buildApiUrl("/api/admin/research-briefs/campaigns"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchCampaigns",
  });
}

export async function createAdminResearchCampaign(payload: AdminResearchCampaignPayload): Promise<AdminResearchCampaign> {
  return fetchJson<AdminResearchCampaign>(buildApiUrl("/api/admin/research-briefs/campaigns"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchCampaigns",
  });
}

export async function updateAdminResearchCampaign(campaignId: string, payload: AdminResearchCampaignPayload): Promise<AdminResearchCampaign> {
  return fetchJson<AdminResearchCampaign>(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchCampaigns",
  });
}

export async function setAdminResearchCampaignActive(campaignId: string, active: boolean): Promise<AdminResearchCampaign> {
  return fetchJson<AdminResearchCampaign>(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}/active`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ active }),
    source: "AdminResearchCampaigns",
  });
}

export async function runAdminResearchCampaignNow(campaignId: string): Promise<{ generated: number; failed: number; skipped: number; checked: number }> {
  return fetchJson(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}/run-now`), {
    method: "POST",
    source: "AdminResearchCampaigns",
  });
}

export async function deleteAdminResearchCampaign(campaignId: string): Promise<{ ok: boolean; deleted: string }> {
  return fetchJson<{ ok: boolean; deleted: string }>(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}`), {
    method: "DELETE",
    source: "AdminResearchCampaigns",
  });
}

export async function getAdminResearchBriefContext(payload: AdminResearchBriefConfig): Promise<{ config: AdminResearchBriefConfig; research_context: Record<string, unknown> }> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/context"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchBriefs",
  });
}

export async function startAdminResearchBriefGeneration(payload: AdminResearchBriefConfig): Promise<AdminResearchBriefJob> {
  return fetchJson<AdminResearchBriefJob>(buildApiUrl("/api/admin/research-briefs/generate"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchBriefs",
  });
}

export async function getAdminResearchBriefGenerationJob(jobId: string): Promise<AdminResearchBriefJob> {
  return fetchJson<AdminResearchBriefJob>(buildApiUrl(`/api/admin/research-briefs/jobs/${encodeURIComponent(jobId)}`), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function getAdminResearchBriefGenerationDraft(jobId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/jobs/${encodeURIComponent(jobId)}/draft`), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function getAdminResearchBriefDraft(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}`), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function getAdminResearchBriefDrafts(status = "all"): Promise<{ items: AdminResearchBriefDraft[] }> {
  return fetchJson<{ items: AdminResearchBriefDraft[] }>(buildApiUrl("/api/admin/research-briefs/drafts", { status }), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function updateAdminResearchBriefDraft(
  draftId: string,
  payload: { status?: string; article: Partial<AdminResearchBriefArticle>; config?: Partial<AdminResearchBriefConfig> },
): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchBriefs",
  });
}

export async function refreshAdminResearchBriefSources(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/refresh-sources`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    source: "AdminResearchBriefs",
  });
}

export async function publishAdminResearchBriefDraft(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/publish`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm: true }),
    source: "AdminResearchBriefs",
  });
}

export async function publishNowAdminResearchBriefDraft(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/publish-now`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm: true }),
    source: "AdminResearchBriefs",
  });
}

export async function approveScheduledAdminResearchBriefDraft(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/approve-scheduled`), {
    method: "POST",
    source: "AdminResearchBriefs",
  });
}

export async function rejectAdminResearchBriefDraft(draftId: string, correctionInstructions?: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/reject`), {
    method: "POST",
    body: JSON.stringify({ correction_instructions: correctionInstructions || null }),
    source: "AdminResearchBriefs",
  });
}

export async function applyAdminResearchBriefDraftCorrections(draftId: string, correctionInstructions: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/apply-corrections`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ correction_instructions: correctionInstructions }),
    source: "AdminResearchBriefs",
  });
}

export async function rescheduleAdminResearchBriefDraft(draftId: string, scheduledAt: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/reschedule`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ scheduled_at: scheduledAt }),
    source: "AdminResearchBriefs",
  });
}

export async function unpublishAdminResearchBriefDraft(draftId: string): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}/unpublish`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm: true }),
    source: "AdminResearchBriefs",
  });
}

export async function deleteAdminResearchBriefDraft(draftId: string): Promise<{ ok: boolean; deleted: string }> {
  return fetchJson<{ ok: boolean; deleted: string }>(buildApiUrl(`/api/admin/research-briefs/drafts/${encodeURIComponent(draftId)}`), {
    method: "DELETE",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm_text: "DELETE" }),
    source: "AdminResearchBriefs",
  });
}

const GENERATED_RESEARCH_BRIEF_CARDS_SERVER_CACHE_TTL_MS = 60_000;

export async function getGeneratedResearchBriefCards(): Promise<{ items: PublicResearchBriefCard[] }> {
  const url = buildApiUrl("/api/research/briefs");
  const request = () => fetchPublicJson<{ items: PublicResearchBriefCard[] }>(url, {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "ResearchBriefs",
    // Abort the actual fetch so an outage cannot occupy an SSR indefinitely.
    signal: AbortSignal.timeout(4500),
  });
  // Published research cards are identical for every viewer. A short server
  // cache prevents this unrelated list from holding up a warm ticker page for
  // signed-in users, while browser requests remain fresh on demand.
  if (typeof window !== "undefined") return request();
  return serverCachedJson(
    `generated-research-brief-cards:${url}`,
    request,
    GENERATED_RESEARCH_BRIEF_CARDS_SERVER_CACHE_TTL_MS,
  );
}

export async function getAdminResearchKeywordOpportunities(status?: string): Promise<{ items: AdminResearchKeywordOpportunity[] }> {
  return fetchJson<{ items: AdminResearchKeywordOpportunity[] }>(buildApiUrl("/api/admin/research-briefs/keyword-opportunities", status ? { status } : undefined), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchCampaigns",
  });
}

export type DailySeoConfig = {
  enabled: boolean; draft_time: string; timezone: string; topics: string;
  tickers: string[]; minimum_score: number;
};
export type DailySeoStatus = {
  keyword_planner?: KeywordPlannerStatus;
  search_console: SearchConsoleStatus;
  config: DailySeoConfig; review_email: string; drafts_per_day: number; metric_note: string; worker_note: string;
  runs: Array<{ day: string; status: string; campaign_id?: string; updated_at: string; draft_id?: string; email_status?: string; article_status?: string;
    detail: { note?: string; error?: string; selected?: { target_keyword: string; priority_score: number; selection_reason: string } } }>;
};
export function getDailyResearchSeo(): Promise<DailySeoStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/daily-seo"), { cache: "no-store", source: "DailyResearchSeo" });
}
export function saveDailyResearchSeo(config: DailySeoConfig): Promise<DailySeoStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/daily-seo"), {
    method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(config), source: "DailyResearchSeo",
  });
}
export function runDailyResearchSeo(): Promise<DailySeoStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/daily-seo/run"), { method: "POST", source: "DailyResearchSeo" });
}

export type KeywordMetric = {
  keyword: string; google_keyword?: string | null; close_variants: string[];
  avg_monthly_searches: number | null; fetched_at: string; stale: boolean;
  advertising_competition?: string; monthly_searches: Array<{year: number; month: string; searches: number | null}>;
};
export type KeywordPlannerStatus = {
  configured: boolean; connected: boolean; customer_id: string; email?: string | null;
  targeting: {country: string; language: string; network: string}; note: string;
  last_sync_at?: string | null; error?: string | null; metrics: KeywordMetric[];
};
export function connectKeywordPlanner(): Promise<{authorization_url: string}> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/keyword-planner/connect"), {method: "POST", source: "KeywordPlanner"});
}
export function completeKeywordPlanner(code: string, state: string): Promise<KeywordPlannerStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/keyword-planner/callback"), {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({code, state}), source: "KeywordPlanner"});
}
export function lookupKeywordMetrics(keywords: string[]): Promise<KeywordPlannerStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/keyword-planner/lookup"), {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({keywords}), source: "KeywordPlanner"});
}
export function disconnectKeywordPlanner(): Promise<KeywordPlannerStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/keyword-planner"), {method: "DELETE", source: "KeywordPlanner"});
}

export type SearchConsoleMetric = { query?: string; page?: string; clicks: number; impressions: number; ctr: number; position: number; recommendation?: string; previous_clicks?: number | null };
export type SearchConsoleStatus = {
  configured: boolean; connected: boolean; property: string; note: string; keyword_volume_connected: boolean;
  email?: string; last_sync_at?: string; last_attempt_at?: string; stale?: boolean; error?: string;
  period?: { start: string; end: string }; row_cap_reached?: boolean;
  queries?: SearchConsoleMetric[]; recommendations?: SearchConsoleMetric[]; sync_result?: string;
};
export function connectSearchConsole(): Promise<{ authorization_url: string }> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/search-console/connect"), { method: "POST", source: "SearchConsole" });
}
export function completeSearchConsole(code: string, state: string): Promise<SearchConsoleStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/search-console/callback"), {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({code, state}), source: "SearchConsole",
  });
}
export function syncSearchConsole(): Promise<SearchConsoleStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/search-console/sync"), { method: "POST", source: "SearchConsole" });
}
export function disconnectSearchConsole(): Promise<SearchConsoleStatus> {
  return fetchJson(buildApiUrl("/api/admin/research-briefs/search-console"), { method: "DELETE", source: "SearchConsole" });
}

export async function discoverAdminResearchKeywordOpportunities(payload: { seed_topics?: string[]; tickers?: string[]; theme?: string; max_candidates?: number }): Promise<AdminResearchKeywordDiscovery> {
  return fetchJson<AdminResearchKeywordDiscovery>(buildApiUrl("/api/admin/research-briefs/keyword-opportunities/discover"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchCampaigns",
  });
}

export async function updateAdminResearchKeywordOpportunityStatus(opportunityId: string, status: "new" | "used" | "dismissed"): Promise<AdminResearchKeywordOpportunity> {
  return fetchJson<AdminResearchKeywordOpportunity>(buildApiUrl(`/api/admin/research-briefs/keyword-opportunities/${encodeURIComponent(opportunityId)}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ status }),
    source: "AdminResearchCampaigns",
  });
}

export async function runAdminResearchCampaignItemNow(campaignId: string, itemId: string): Promise<{ generated: number; failed: number; skipped: number; checked: number }> {
  return fetchJson<{ generated: number; failed: number; skipped: number; checked: number }>(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}/items/${encodeURIComponent(itemId)}/run-now`), {
    method: "POST",
    source: "AdminResearchCampaigns",
  });
}

export async function rescheduleAdminResearchCampaignItem(campaignId: string, itemId: string, scheduledAt: string): Promise<AdminResearchCampaignItem> {
  return fetchJson<AdminResearchCampaignItem>(buildApiUrl(`/api/admin/research-briefs/campaigns/${encodeURIComponent(campaignId)}/items/${encodeURIComponent(itemId)}/reschedule`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ scheduled_at: scheduledAt }),
    source: "AdminResearchCampaigns",
  });
}

export async function regenerateAdminResearchKeywordOpportunity(opportunityId: string, payload: { instructions?: string | null }): Promise<AdminResearchKeywordOpportunity> {
  return fetchJson<AdminResearchKeywordOpportunity>(buildApiUrl(`/api/admin/research-briefs/keyword-opportunities/${encodeURIComponent(opportunityId)}/regenerate`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminResearchCampaigns",
  });
}

export async function getGeneratedResearchBrief(slug: string, options?: { authToken?: string | null; source?: string }): Promise<AdminResearchBriefDraft> {
  return fetchJson<AdminResearchBriefDraft>(buildApiUrl(`/api/research/briefs/${encodeURIComponent(slug)}`), {
    headers: authHeaders(options?.authToken ?? undefined),
    cache: "no-store",
    next: { revalidate: 0 },
    source: options?.source ?? "ResearchBrief",
  });
}

export async function getAdminAiGrowthDrafts(params: {
  status?: string;
  campaign_id?: number;
  limit?: number;
} = {}): Promise<AdminAiMarketingOpportunitiesResponse> {
  return fetchJson<AdminAiMarketingOpportunitiesResponse>(
    buildApiUrl("/api/admin/ai-growth/drafts", params),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      source: "AdminAiGrowth",
    },
  );
}

export async function getAdminAiGrowthDraft(draftId: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}`), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminAiGrowth",
  });
}

export async function createAdminAiGrowthDraft(payload: AdminAiGrowthDraftPayload): Promise<AdminAiMarketingManualResponse> {
  return fetchJson<AdminAiMarketingManualResponse>(buildApiUrl("/api/admin/ai-growth/drafts"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminAiGrowth",
  });
}

export async function updateAdminAiGrowthDraftStatus(
  draftId: number,
  payload: { status?: AdminAiMarketingStatus },
): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminAiGrowth",
  });
}

export async function clearAdminAiGrowthDraftHistory(): Promise<{ ok: boolean; cleared: number }> {
  return fetchJson<{ ok: boolean; cleared: number }>(buildApiUrl("/api/admin/ai-growth/drafts/clear-history"), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function deleteAdminAiGrowthDraftAsset(draftId: number, assetIndex: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/assets/${assetIndex}`), {
    method: "DELETE",
    source: "AdminAiGrowth",
  });
}

export async function regenerateAdminAiGrowthDraft(
  draftId: number,
  payload: {
    change_request?: string | null;
    card_template?: string | null;
    card_tone?: string | null;
    include_chart?: boolean | null;
    include_cta?: boolean | null;
    include_source_tag?: boolean | null;
    include_walnut_url?: boolean | null;
    include_article_thumbnail?: boolean | null;
  },
): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/regenerate`), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminAiGrowth",
  });
}

export async function emailAdminAiGrowthDraft(draftId: number): Promise<AdminAiMarketingEmailDigestResponse> {
  return fetchJson<AdminAiMarketingEmailDigestResponse>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/email`), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function markAdminAiGrowthDraftCopied(draftId: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/mark-copied`), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function markAdminAiGrowthDraftPosted(draftId: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/mark-posted`), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function archiveAdminAiGrowthDraft(draftId: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/archive`), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function rejectAdminAiGrowthDraft(draftId: number): Promise<AdminAiMarketingOpportunity> {
  return fetchJson<AdminAiMarketingOpportunity>(buildApiUrl(`/api/admin/ai-growth/drafts/${draftId}/reject`), {
    method: "POST",
    source: "AdminAiGrowth",
  });
}

export async function getAdminRedditAdsOptions(): Promise<RedditAdsOptions> {
  return fetchJson<RedditAdsOptions>(buildApiUrl("/api/admin/reddit-ads/options"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminRedditAds",
  });
}

export async function getAdminRedditAdDrafts(params: {
  status?: string;
  limit?: number;
} = {}): Promise<{ items: RedditAdDraft[] }> {
  return fetchJson<{ items: RedditAdDraft[] }>(buildApiUrl("/api/admin/reddit-ads/drafts", params), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminRedditAds",
  });
}

export async function createAdminRedditAdDraft(payload: RedditAdDraftPayload): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl("/api/admin/reddit-ads/drafts"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminRedditAds",
  });
}

export async function updateAdminRedditAdDraft(
  draftId: number,
  payload: Partial<RedditAdGeneratedDraft>,
): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    source: "AdminRedditAds",
  });
}

export async function approveAdminRedditAdDraft(draftId: number): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}/approve`), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function duplicateAdminRedditAdDraft(draftId: number): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}/duplicate`), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function regenerateAdminRedditAdDraft(draftId: number): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}/regenerate`), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function archiveAdminRedditAdDraft(draftId: number): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}/archive`), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function rejectAdminRedditAdDraft(draftId: number): Promise<RedditAdDraft> {
  return fetchJson<RedditAdDraft>(buildApiUrl(`/api/admin/reddit-ads/drafts/${draftId}/reject`), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function createAdminRedditAdsExtensionToken(): Promise<{ token: string; expires_at: string }> {
  return fetchJson<{ token: string; expires_at: string }>(buildApiUrl("/api/admin/reddit-ads/extension-token"), {
    method: "POST",
    source: "AdminRedditAds",
  });
}

export async function getInstitutionProfile(cik: string, options?: { authToken?: string | null; signal?: AbortSignal; source?: string; stalePageCache?: boolean }): Promise<InstitutionProfileResponse> {
  return fetchJson<InstitutionProfileResponse>(
    buildApiUrl(`/api/institutions/${encodeURIComponent(cik)}`),
    {
      headers: authHeaders(options?.authToken ?? undefined),
      ...publicStalePageFetchInit(Boolean(options?.stalePageCache && !options?.authToken)),
      signal: options?.signal,
      source: options?.source ?? "InstitutionProfile",
    },
  );
}

export async function getPublicInstitutionIndex(options?: { signal?: AbortSignal; source?: string; stalePageCache?: boolean }): Promise<PublicInstitutionIndexResponse> {
  return fetchJson<PublicInstitutionIndexResponse>(
    buildApiUrl("/api/institutions/public-index"),
    {
      ...publicStalePageFetchInit(options?.stalePageCache),
      signal: options?.signal,
      source: options?.source ?? "PublicInstitutionIndex",
    },
  );
}

export async function getInstitutionHoldings(
  cik: string,
  params?: { year?: number; quarter?: number; limit?: number; page?: number; authToken?: string | null; signal?: AbortSignal; source?: string; stalePageCache?: boolean },
): Promise<InstitutionCollectionResponse<InstitutionHoldingItem>> {
  return fetchJson<InstitutionCollectionResponse<InstitutionHoldingItem>>(
    buildApiUrl(`/api/institutions/${encodeURIComponent(cik)}/holdings`, {
      year: params?.year,
      quarter: params?.quarter,
      limit: params?.limit,
      page: params?.page,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      ...publicStalePageFetchInit(Boolean(params?.stalePageCache && !params?.authToken)),
      signal: params?.signal,
      source: params?.source ?? "InstitutionHoldings",
    },
  );
}

export async function getInstitutionActivity(
  cik: string,
  params?: { limit?: number; page?: number; authToken?: string | null; signal?: AbortSignal; source?: string; stalePageCache?: boolean },
): Promise<InstitutionCollectionResponse<InstitutionActivityItem>> {
  return fetchJson<InstitutionCollectionResponse<InstitutionActivityItem>>(
    buildApiUrl(`/api/institutions/${encodeURIComponent(cik)}/activity`, {
      limit: params?.limit,
      page: params?.page,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      ...publicStalePageFetchInit(Boolean(params?.stalePageCache && !params?.authToken)),
      signal: params?.signal,
      source: params?.source ?? "InstitutionActivity",
    },
  );
}

export async function getInstitutionPerformance(
  cik: string,
  params?: { authToken?: string | null; signal?: AbortSignal; source?: string; stalePageCache?: boolean },
): Promise<InstitutionPerformanceResponse> {
  return fetchJson<InstitutionPerformanceResponse>(
    buildApiUrl(`/api/institutions/${encodeURIComponent(cik)}/performance`),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      ...publicStalePageFetchInit(Boolean(params?.stalePageCache && !params?.authToken)),
      signal: params?.signal,
      source: params?.source ?? "InstitutionPerformance",
    },
  );
}

export async function getInstitutionFilings(
  cik: string,
  params?: { limit?: number; page?: number; authToken?: string | null; signal?: AbortSignal; source?: string; stalePageCache?: boolean },
): Promise<InstitutionCollectionResponse<InstitutionFilingItem>> {
  return fetchJson<InstitutionCollectionResponse<InstitutionFilingItem>>(
    buildApiUrl(`/api/institutions/${encodeURIComponent(cik)}/filings`, {
      limit: params?.limit,
      page: params?.page,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      ...publicStalePageFetchInit(Boolean(params?.stalePageCache && !params?.authToken)),
      signal: params?.signal,
      source: params?.source ?? "InstitutionFilings",
    },
  );
}

export async function getTickerHydrationStatus(symbol: string, params?: { signal?: AbortSignal; source?: string }): Promise<TickerHydrationStatus> {
  return fetchPublicJson<TickerHydrationStatus>(
    buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/hydration-status`),
    { cache: "no-store", next: { revalidate: 0 }, signal: params?.signal, source: params?.source ?? "TickerHydrationStatus" },
  );
}

export async function requestTickerHydration(symbol: string, params?: { reason?: string; priority?: number; live?: boolean; signal?: AbortSignal; source?: string }): Promise<TickerHydrationStatus> {
  return fetchPublicJson<TickerHydrationStatus>(
    buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/hydration-request`, {
      reason: params?.reason,
      priority: params?.priority,
      live: params?.live ? "true" : undefined,
    }),
    { method: "POST", cache: "no-store", next: { revalidate: 0 }, signal: params?.signal, source: params?.source ?? "TickerHydrationRequest" },
  );
}

export async function getDepartmentProfile(slug: string, params?: { limit?: number; stalePageCache?: boolean; source?: string }): Promise<DepartmentProfileResponse> {
  return fetchJson<DepartmentProfileResponse>(
    // Retire cached empty profiles from the punctuation-matching bug.
    buildApiUrl(`/api/departments/${slug}`, { limit: params?.limit, profile_version: 2 }),
    {
      ...publicStalePageFetchInit(params?.stalePageCache),
      source: params?.source ?? "DepartmentProfile",
    },
  );
}

export async function getProfilesSummary(params?: { activity_type?: string; activity_limit?: number; activity_per_type?: number; include_activity?: boolean; authToken?: string | null; signal?: AbortSignal }): Promise<ProfilesSummaryResponse> {
  const url = buildApiUrl("/api/profiles/summary", {
    activity_type: params?.activity_type,
    activity_limit: params?.activity_limit,
    activity_per_type: params?.activity_per_type,
    include_activity: params?.include_activity ? "true" : undefined,
  });
  const request = () => fetchJson<ProfilesSummaryResponse>(url, {
    headers: authHeaders(params?.authToken ?? undefined),
    cache: "no-store",
    next: { revalidate: 0 },
    signal: params?.signal,
    source: "ProfilesSummary",
  });

  // Never share an entitlement-scoped response. Anonymous profile dashboards
  // all use the same public payload, so coalescing its short refresh removes
  // unnecessary Vercel-to-API round trips without changing rendered data.
  if (params?.authToken || params?.signal) return request();
  return serverCachedJson(`profiles-summary:${url}`, request);
}

export async function getCongressOverview(params?: { chamber?: string; period_days?: number; authToken?: string | null; signal?: AbortSignal }): Promise<CongressOverviewResponse> {
  const url = buildApiUrl("/api/profiles/congress/overview", {
      chamber: params?.chamber,
      period_days: params?.period_days,
    });
  const request = () => fetchJson<CongressOverviewResponse>(
    url,
    {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "CongressOverview",
    },
  );
  // This is a shared public snapshot; it contains no account-specific fields.
  // Coalescing it avoids an API round trip for every server render, regardless
  // of whether the visitor happens to be signed in.
  if (params?.signal) return request();
  return serverCachedJson(`congress-overview:${url}`, request);
}

export async function getInsidersOverview(params?: { sector?: string; period_days?: number; authToken?: string | null; signal?: AbortSignal }): Promise<InsidersOverviewResponse> {
  const url = buildApiUrl("/api/profiles/insiders/overview", {
      sector: params?.sector,
      period_days: params?.period_days,
    });
  const request = () => fetchJson<InsidersOverviewResponse>(
    url,
    {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "InsidersOverview",
    },
  );
  // This endpoint has no account- or entitlement-specific fields. Coalesce
  // identical server renders for everyone, while preserving abort semantics
  // for interactive callers.
  if (params?.signal) return request();
  return serverCachedJson(`insiders-overview:${url}`, request);
}

export async function getInstitutionsOverview(params?: { year?: number; quarter?: number; authToken?: string | null; signal?: AbortSignal }): Promise<InstitutionsOverviewResponse> {
  const url = buildApiUrl("/api/profiles/institutions/overview", {
      year: params?.year,
      quarter: params?.quarter,
    });
  const request = () => fetchJson<InstitutionsOverviewResponse>(
    url,
    {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "InstitutionsOverview",
    },
  );
  const resilientRequest = async () => {
    try {
      return await request();
    } catch (error) {
      // Fly can briefly return a gateway error while an instance wakes or
      // rotates. A single short retry keeps the complete dashboard available
      // without changing its data, entitlements, or page structure.
      if (!(error instanceof ApiError) || ![502, 503, 504].includes(error.status) || params?.signal?.aborted) throw error;
      await new Promise((resolve) => setTimeout(resolve, 250));
      if (params?.signal?.aborted) throw error;
      return request();
    }
  };
  // The public overview is identical for anonymous visitors. Keep account-
  // scoped and abortable requests isolated, but coalesce the short public
  // refresh so concurrent page renders do not duplicate the API round trip.
  if (params?.authToken || params?.signal) return resilientRequest();
  return serverCachedJson(`institutions-overview:${url}`, resilientRequest);
}

export async function getDepartmentsOverview(params?: { fiscal_year?: number; period_days?: number; authToken?: string | null; signal?: AbortSignal }): Promise<DepartmentsOverviewResponse> {
  const url = buildApiUrl("/api/profiles/departments/overview", {
      fiscal_year: params?.fiscal_year,
      period_days: params?.period_days,
    });
  const request = () => fetchJson<DepartmentsOverviewResponse>(
    url,
    {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "DepartmentsOverview",
    },
  );
  // The Departments overview contains public aggregate data only. Share its
  // short server cache for identical renders, but leave abortable callers
  // independent so client navigation behavior is unchanged.
  if (params?.signal) return request();
  return serverCachedJson(`departments-overview:${url}`, request);
}

export async function getDepartments(): Promise<DepartmentListResponse> {
  return fetchJson<DepartmentListResponse>(
    buildApiUrl("/api/departments"),
    { cache: "no-store", next: { revalidate: 0 } },
  );
}

export async function getInsightsNews(params?: {
  limit?: number;
  page?: number;
  authToken?: string | null;
  signal?: AbortSignal;
}): Promise<InsightsNewsResponse> {
  return fetchJson<InsightsNewsResponse>(
    buildApiUrl("/api/insights/news", {
      limit: params?.limit,
      page: params?.page,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
    },
  );
}

export async function getInsightsCategoryNews(category: string, params?: {
  limit?: number;
  page?: number;
  authToken?: string | null;
  signal?: AbortSignal;
}): Promise<InsightsNewsResponse> {
  return fetchJson<InsightsNewsResponse>(
    buildApiUrl(`/api/insights/news/${encodeURIComponent(category)}`, {
      limit: params?.limit,
      page: params?.page,
    }),
    {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "InsightsCategoryNews",
    },
  );
}

export async function getInsightsMacroSnapshot(params?: {
  authToken?: string | null;
  forceRefresh?: boolean;
  signal?: AbortSignal;
}): Promise<MacroSnapshotResponse> {
  const url = buildApiUrl("/api/insights/snapshot", { refresh: params?.forceRefresh ? 1 : undefined });
  if (params?.forceRefresh) {
    return fetchJson<MacroSnapshotResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params?.signal,
      source: "InsightsSnapshotRefresh",
    });
  }
  return clientCachedJson<MacroSnapshotResponse>(
    `insights-snapshot:${url}:${params?.authToken ? "auth" : "anon"}`,
    params?.signal,
    (signal) => fetchJson<MacroSnapshotResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: "InsightsSnapshot",
    }),
  );
}

export async function getInsightsOverview(params?: {
  authToken?: string | null;
  signal?: AbortSignal;
}): Promise<InsightsOverviewResponse> {
  const url = buildApiUrl("/api/insights/overview");
  return clientCachedJson<InsightsOverviewResponse>(
    `insights-overview:${url}:${params?.authToken ? "auth" : "anon"}`,
    params?.signal,
    (signal) => fetchJson<InsightsOverviewResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: "InsightsOverview",
    }),
  );
}

export async function getTickerNews(
  symbol: string,
  params?: { page?: number; limit?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<InsightsNewsResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/news`, { page: params?.page, limit: params?.limit });
  return clientCachedJson<InsightsNewsResponse>(
    `ticker-news:${url}`,
    params?.signal,
    async (signal) => normalizeTickerItemsResponse<NewsItem>(
      await fetchPublicJson<unknown>(url, {
        cache: "no-store",
        next: { revalidate: 0 },
        signal,
        source: params?.source ?? "TickerPage",
      }),
      {
        arrayKeys: ["items", "news", "articles", "results", "data"],
        page: params?.page ?? 0,
        limit: params?.limit ?? 20,
        emptyMessage: "No recent headlines found.",
      },
    ) as InsightsNewsResponse,
  );
}

export async function getTickerPressReleases(
  symbol: string,
  params?: { page?: number; limit?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<PressReleasesResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/press-releases`, { page: params?.page, limit: params?.limit });
  return clientCachedJson<PressReleasesResponse>(
    `ticker-press:${url}`,
    params?.signal,
    async (signal) => normalizeTickerItemsResponse(
      await fetchPublicJson<unknown>(url, {
        cache: "no-store",
        next: { revalidate: 0 },
        signal,
        source: params?.source ?? "TickerPage",
      }),
      {
        arrayKeys: ["items", "press_releases", "pressReleases", "releases", "results", "data"],
        page: params?.page ?? 0,
        limit: params?.limit ?? 20,
        emptyMessage: "No press releases found.",
      },
    ) as PressReleasesResponse,
  );
}

export async function getTickerSecFilings(
  symbol: string,
  params?: { from?: string; to?: string; page?: number; limit?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<SecFilingsResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/sec-filings`, {
    from: params?.from,
    to: params?.to,
    page: params?.page,
    limit: params?.limit,
  });
  return clientCachedJson<SecFilingsResponse>(
    `ticker-filings:${url}`,
    params?.signal,
    async (signal) => normalizeTickerItemsResponse(
      await fetchPublicJson<unknown>(url, {
        cache: "no-store",
        next: { revalidate: 0 },
        signal,
        source: params?.source ?? "TickerPage",
      }),
      {
        arrayKeys: ["items", "filings", "sec_filings", "secFilings", "results", "data"],
        page: params?.page ?? 0,
        limit: params?.limit ?? 100,
        windowDays: 365,
        emptyMessage: "No recent filings found.",
      },
    ) as SecFilingsResponse,
  );
}

export async function getTickerFinancials(
  symbol: string,
  params?: { authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerFinancialsResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/financials`);
  return clientCachedJson<TickerFinancialsResponse>(
    `ticker-financials:${url}`,
    params?.signal,
    (signal) => fetchPublicJson<TickerFinancialsResponse>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerPage",
    }),
  );
}

export async function getTickerValuation(
  symbol: string,
  params?: { authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerValuationResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/valuation`);
  return clientCachedJson<TickerValuationResponse>(
    `ticker-valuation:${url}`,
    params?.signal,
    (signal) => fetchPublicJson<TickerValuationResponse>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerValuationTab",
    }),
  );
}

export async function getTickerAnalystConsensus(
  symbol: string,
  params?: { authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerAnalystConsensusResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/consensus`);
  return clientCachedJson<TickerAnalystConsensusResponse>(
    `ticker-analyst-consensus:${url}:${params?.authToken ? "auth" : "session"}`,
    params?.signal,
    (signal) => fetchJson<TickerAnalystConsensusResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerAnalystConsensusTab",
      routeFamily: "ticker",
      requestSource: typeof window === "undefined" ? "ssr" : "client",
    }),
  );
}

export async function getTickerAnalystConsensusHistory(
  symbol: string,
  params?: { days?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerAnalystConsensusHistoryResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/consensus/history`, {
    days: params?.days,
  });
  return clientCachedJson<TickerAnalystConsensusHistoryResponse>(
    `ticker-analyst-consensus-history:${url}:${params?.authToken ? "auth" : "session"}`,
    params?.signal,
    (signal) => fetchJson<TickerAnalystConsensusHistoryResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerAnalystConsensusHistory",
      routeFamily: "ticker",
      requestSource: typeof window === "undefined" ? "ssr" : "client",
    }),
  );
}

export async function getTickerAnalystConsensusEvents(
  symbol: string,
  params?: { limit?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerAnalystConsensusEventsResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/consensus/events`, {
    limit: params?.limit,
  });
  return clientCachedJson<TickerAnalystConsensusEventsResponse>(
    `ticker-analyst-consensus-events:${url}:${params?.authToken ? "auth" : "session"}`,
    params?.signal,
    (signal) => fetchJson<TickerAnalystConsensusEventsResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerAnalystConsensusEvents",
      routeFamily: "ticker",
      requestSource: typeof window === "undefined" ? "ssr" : "client",
    }),
  );
}

export async function getTickerOwnership(
  symbol: string,
  params?: { history_limit?: number; holder_limit?: number; authToken?: string | null; signal?: AbortSignal; source?: string },
): Promise<TickerOwnershipResponse> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/ownership`, {
    history_limit: params?.history_limit,
    holder_limit: params?.holder_limit,
  });
  return clientCachedJson<TickerOwnershipResponse>(
    `ticker-ownership:${url}:${params?.authToken ? "auth" : "session"}`,
    params?.signal,
    (signal) => fetchJson<TickerOwnershipResponse>(url, {
      headers: authHeaders(params?.authToken ?? undefined),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: params?.source ?? "TickerOwnershipPanel",
      routeFamily: "ticker",
      requestSource: typeof window === "undefined" ? "ssr" : "client",
    }),
  );
}

export async function getTickerPriceHistory(symbol: string, days: number): Promise<TickerPriceHistoryResponse> {
  return fetchJson<TickerPriceHistoryResponse>(buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/price-history`, { days }));
}

export async function getTickerChartBundle(symbol: string, days: number, options?: { signal?: AbortSignal; source?: string }): Promise<TickerChartBundle> {
  const url = buildApiUrl(`/api/tickers/${tickerPathSymbol(symbol)}/chart-bundle`, { days });
  return clientCachedJson<TickerChartBundle>(
    `ticker-chart:${url}`,
    options?.signal,
    (signal) => fetchJson<TickerChartBundle>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: options?.source ?? "TickerChart",
    }),
  );
}

export async function getInsiderStockChart(
  reportingCik: string,
  params: { lookback_days: number; symbol?: string; signal?: AbortSignal; source?: string },
): Promise<TickerChartBundle> {
  return fetchJson<TickerChartBundle>(
    buildApiUrl(`/api/insiders/${encodeURIComponent(reportingCik)}/stock-chart`, {
      lookback_days: params.lookback_days,
      symbol: params.symbol,
    }),
    {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params.signal,
      source: params.source ?? "InsiderStockChart",
    },
  );
}


export async function getTickerProfiles(symbols: string[], options?: { source?: string }): Promise<TickerProfilesMap> {
  const normalized = Array.from(
    new Set(
      symbols
        .map((symbol) => normalizeTickerSymbol(symbol))
        .filter((symbol): symbol is string => Boolean(symbol))
    )
  );

  if (normalized.length === 0) return {};

  const data = await fetchJson<Record<string, unknown> | { tickers?: unknown }>(
    buildApiUrl("/api/tickers", { symbols: normalized.join(",") }),
    { source: options?.source ?? "unknown" },
  );
  const wrapped = data && typeof data === "object" && "tickers" in data ? data.tickers : null;
  if (wrapped && typeof wrapped === "object" && !Array.isArray(wrapped)) {
    return wrapped as TickerProfilesMap;
  }
  return data as TickerProfilesMap;
}

export type OutcomeLedgerStatus = {
  enabled: boolean;
  tracking_status: string;
  current_methodology_version?: string;
  first_live_snapshot_date?: string | null;
  most_recent_snapshot_timestamp?: string | null;
  unique_securities_captured: number;
  total_live_snapshots: number;
  data_quality_status: string;
  verified_outcome_entries?: number;
  outcomes_on_audit_hold?: number;
};

export type OutcomeScoreBandSummary = {
  band: string;
  accuracy: number | null;
  count: number;
};

export type OutcomeLedgerSummary = {
  horizon: string;
  verified_events?: number;
  pending_events?: number;
  missing_price_events?: number;
  under_review_events?: number;
  benchmark_accuracy?: number | null;
  completed_events: number;
  directional_sample_count: number;
  accuracy: number | null;
  average_directional_return: number | null;
  average_spy_return: number | null;
  average_directional_excess_return: number | null;
  benchmarked_events: number;
  matured_horizon_count: number;
  score_bands: OutcomeScoreBandSummary[];
};

export type AdminOutcomeLedgerStatus = OutcomeLedgerStatus & {
  snapshots_created_past_24h: number;
  duplicate_attempts_ignored: number;
  persistence_errors: number;
  missing_reference_prices: number;
  missing_security_ids: number;
  missing_source_contribution_payloads: number;
  methodology?: {
    id: number;
    version: string;
    description: string;
    configuration: Record<string, unknown>;
    code_commit_sha?: string | null;
    deployed_at?: string | null;
    retired_at?: string | null;
    is_current: boolean;
  };
};

export type OutcomeSnapshot = {
  id: number;
  ticker: string;
  calculated_at?: string | null;
  market_date?: string | null;
  score: number;
  direction: string;
  strength: string;
  reference_price?: number | null;
  reference_price_at?: string | null;
  reference_price_source?: string | null;
  entry_session_date?: string | null;
  entry_timestamp?: string | null;
  entry_price_type?: string | null;
  data_integrity_status?: "verified" | "requires_reconstruction" | "fixture" | string;
  active_source_count: number;
  active_sources: string[];
  methodology?: string | null;
  outcomes?: Record<string, OutcomeHorizonResult>;
  current_confirmation?: {
    score: number;
    direction: string;
    methodology?: string | null;
    calculated_at: string;
  } | null;
  lifecycle_status?: "open" | "closed" | string;
  closed_at?: string | null;
  live_mark?: {
    status: "provisional" | string;
    price_date: string;
    price_at?: string | null;
    return_pct: number;
    directional_return_pct?: number | null;
    spy_return_pct: number;
    excess_return_pct: number;
    directional_excess_return_pct?: number | null;
  } | null;
  calculation_type: string;
  created_at?: string | null;
  security_id?: number;
  input_hash?: string;
  code_commit_sha?: string | null;
  source_contributions?: Record<string, unknown>;
  source_freshness?: Record<string, unknown>;
};

export type OutcomeHorizonResult = {
  benchmark_directionally_correct?: boolean | null;
  review_reason?: string;
  status: "matured" | "pending" | "missing_price" | "missing_reference_price" | string;
  horizon_days: number;
  target_date?: string | null;
  price?: number | null;
  price_date?: string | null;
  return_pct?: number | null;
  directional_return_pct?: number | null;
  directionally_correct?: boolean | null;
  spy_return_pct?: number | null;
  excess_return_pct?: number | null;
  directional_excess_return_pct?: number | null;
};

export type OutcomeSnapshotsResponse = {
  preview_locked?: boolean;
  generated_at?: string;
  items: OutcomeSnapshot[];
  page: number;
  limit: number;
  total: number;
  has_next: boolean;
};

export type OutcomePricePath = {
  snapshot_id: number;
  symbol: string;
  benchmark_symbol: string;
  horizon_days: number;
  methodology: string;
  points: Array<{
    date: string;
    session_date: string;
    price_type: "official_open" | "official_close" | string;
    security_return_pct: number;
    benchmark_return_pct: number;
    excess_return_pct: number;
  }>;
};

export type OutcomeLedgerOverview = {
  status: OutcomeLedgerStatus;
  summaries: Record<string, OutcomeLedgerSummary>;
  snapshots: OutcomeSnapshotsResponse;
  default_horizon: string;
};

async function fetchOutcomePublicJson<T>(url: string, init: ApiRequestInit): Promise<T> {
  // Next uses force-cache for the prepared server render. In browsers it can
  // reuse expired HTTP responses indefinitely, hiding newly measured returns.
  const requestInit: ApiRequestInit = typeof window === "undefined" ? init : { ...init, cache: "default" };
  try {
    return await fetchPublicJson<T>(url, requestInit);
  } catch (error) {
    if (!(error instanceof ApiError) || ![502, 503, 504].includes(error.status)) throw error;
    await new Promise((resolve) => setTimeout(resolve, 300));
    return fetchPublicJson<T>(url, requestInit);
  }
}

export async function getOutcomeLedgerOverview(params: QueryParams = {}): Promise<OutcomeLedgerOverview> {
  const url = buildApiUrl("/api/outcomes/overview", { ...params, preview_version: 2 });
  return serverCachedJson(
    `outcome-ledger-overview:${url}`,
    () =>
      fetchOutcomePublicJson<OutcomeLedgerOverview>(url, {
        cache: "force-cache",
        next: { revalidate: 300 },
        source: "OutcomeLedgerPage",
      }),
    OUTCOME_LEDGER_CACHE_TTL_MS,
  );
}

export async function getOutcomeLedgerStatus(): Promise<OutcomeLedgerStatus> {
  const url = buildApiUrl("/api/outcomes/status");
  return serverCachedJson(
    `outcome-ledger-status:${url}`,
    () =>
      fetchOutcomePublicJson<OutcomeLedgerStatus>(url, {
        cache: "force-cache",
        next: { revalidate: 300 },
        source: "OutcomeLedgerPage",
      }),
    OUTCOME_LEDGER_CACHE_TTL_MS,
  );
}

export async function getOutcomeLedgerSummary(params: QueryParams = {}): Promise<OutcomeLedgerSummary> {
  const url = buildApiUrl("/api/outcomes/summary", params);
  return serverCachedJson(
    `outcome-ledger-summary:${url}`,
    () =>
      fetchOutcomePublicJson<OutcomeLedgerSummary>(url, {
        cache: "force-cache",
        next: { revalidate: 300 },
        source: "OutcomeLedgerPage",
      }),
    OUTCOME_LEDGER_CACHE_TTL_MS,
  );
}

export async function getOutcomeSnapshots(params: QueryParams = {}, premium = false): Promise<OutcomeSnapshotsResponse> {
  if (premium) {
    return fetchJson<OutcomeSnapshotsResponse>(buildApiUrl("/api/outcomes/premium/snapshots", params), {
      cache: "no-store", next: { revalidate: 0 }, source: "OutcomeLedgerPremium",
    });
  }
  const url = buildApiUrl("/api/outcomes/snapshots", { ...params, preview_version: 2 });
  return serverCachedJson(
    `outcome-ledger-snapshots:${url}`,
    () =>
      fetchOutcomePublicJson<OutcomeSnapshotsResponse>(url, {
        cache: "force-cache",
        next: { revalidate: 300 },
        source: "OutcomeLedgerPage",
      }),
    OUTCOME_LEDGER_CACHE_TTL_MS,
  );
}

export async function getOutcomePricePath(snapshotId: number, horizonDays: number, signal?: AbortSignal): Promise<OutcomePricePath> {
  return fetchPublicJson<OutcomePricePath>(
    buildApiUrl(`/api/outcomes/snapshots/${encodeURIComponent(String(snapshotId))}/price-path`, { horizon: horizonDays }),
    { cache: "no-store", signal, source: "OutcomeLedgerPricePath" },
  );
}

export async function getAdminOutcomeLedgerStatus(): Promise<AdminOutcomeLedgerStatus> {
  return fetchJson<AdminOutcomeLedgerStatus>(buildApiUrl("/api/admin/outcomes/status"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminOutcomes",
  });
}

export async function getAdminOutcomeSnapshots(params: QueryParams = {}): Promise<OutcomeSnapshotsResponse> {
  return fetchJson<OutcomeSnapshotsResponse>(buildApiUrl("/api/admin/outcomes/snapshots", params), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminOutcomes",
  });
}

export async function getAdminOutcomeSnapshotDetail(snapshotId: number): Promise<OutcomeSnapshot> {
  return fetchJson<OutcomeSnapshot>(buildApiUrl(`/api/admin/outcomes/snapshots/${encodeURIComponent(String(snapshotId))}`), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminOutcomes",
  });
}

export async function listWatchlists(authToken?: string): Promise<WatchlistSummary[]> {
  return fetchJson<WatchlistSummary[]>(buildApiUrl("/api/watchlists"), { headers: authHeaders(authToken) });
}

export async function createWatchlist(name: string, authToken?: string): Promise<WatchlistSummary> {
  const response = await fetchJson<WatchlistSummary>(buildApiUrl("/api/watchlists"), {
    method: "POST",
    headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
    body: JSON.stringify({ name }),
  });
  trackEvent("watchlist_created", { entity_id: String(response.id) });
  return response;
}

export async function renameWatchlist(id: number, name: string, authToken?: string): Promise<WatchlistSummary> {
  return fetchJson<WatchlistSummary>(buildApiUrl(`/api/watchlists/${id}`), {
    method: "PUT",
    headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
    body: JSON.stringify({ name }),
  });
}

export async function getWatchlist(id: number, authToken?: string, options?: { signal?: AbortSignal; source?: string }): Promise<WatchlistDetail> {
  return fetchJson<WatchlistDetail>(buildApiUrl(`/api/watchlists/${id}`), {
    headers: authHeaders(authToken),
    signal: options?.signal,
    source: options?.source ?? "WatchlistEvents",
  });
}

export type CustomAlertCondition = {
  metric: string;
  metric_params?: Record<string, number>;
  operator: string;
  comparison_type: "value" | "metric" | "none";
  comparison_value?: number | null;
  comparison_metric?: string | null;
  comparison_metric_params?: Record<string, number>;
  time_window?: { value: number; unit: "hour" | "day" | "month" } | null;
};

export type CustomAlertRule = {
  id: number;
  name: string;
  enabled: boolean;
  scope: { type: "any_watchlist_ticker" | "specific_ticker" | "watchlist_aggregate"; ticker: string | null };
  match_type: "all" | "any";
  conditions: CustomAlertCondition[];
  delivery: "immediate" | "daily" | "both";
  summary: string;
  last_triggered_at: string | null;
  last_triggered_ticker: string | null;
  created_at: string;
  updated_at: string;
};

export type CustomAlertMetric = { key: string; label: string; category: string; kind: string; operators: string[]; metric_comparison?: boolean; requires_window?: boolean; params?: Record<string, { default: number; min: number; max: number }> };
export type CustomAlertRulePayload = Omit<CustomAlertRule, "id" | "summary" | "last_triggered_at" | "last_triggered_ticker" | "created_at" | "updated_at">;

export async function listCustomAlertRules(watchlistId: number): Promise<{ items: CustomAlertRule[]; metrics: CustomAlertMetric[] }> {
  return fetchJson<{ items: CustomAlertRule[]; metrics: CustomAlertMetric[] }>(buildApiUrl(`/api/watchlists/${watchlistId}/alert-rules`), { cache: "no-store", next: { revalidate: 0 }, source: "CustomAlertRules" });
}

export async function createCustomAlertRule(watchlistId: number, payload: Omit<CustomAlertRulePayload, "id">): Promise<CustomAlertRule> {
  const response = await fetchJson<CustomAlertRule>(buildApiUrl(`/api/watchlists/${watchlistId}/alert-rules`), { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
  trackEvent("alert_created", { entity_id: String(response.id), ticker: response.scope.ticker });
  return response;
}

export async function updateCustomAlertRule(watchlistId: number, ruleId: number, payload: Partial<CustomAlertRulePayload>): Promise<CustomAlertRule> {
  return fetchJson<CustomAlertRule>(buildApiUrl(`/api/watchlists/${watchlistId}/alert-rules/${ruleId}`), { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
}

export async function duplicateCustomAlertRule(watchlistId: number, ruleId: number): Promise<CustomAlertRule> {
  return fetchJson<CustomAlertRule>(buildApiUrl(`/api/watchlists/${watchlistId}/alert-rules/${ruleId}/duplicate`), { method: "POST" });
}

export async function deleteCustomAlertRule(watchlistId: number, ruleId: number): Promise<void> {
  return fetchNoContent(buildApiUrl(`/api/watchlists/${watchlistId}/alert-rules/${ruleId}`), { method: "DELETE" });
}

export async function getWatchlistConfirmationEvents(
  id: number,
  params: QueryParamsWithRequestOptions = {},
): Promise<ConfirmationMonitoringEventsResponse> {
  const { signal, source, authToken: rawAuthToken, ...queryParams } = params;
  const nextParams: QueryParams = {};
  Object.entries(queryParams).forEach(([key, value]) => {
    if (value === null || value === undefined || typeof value === "string" || typeof value === "number") {
      nextParams[key] = value;
    }
  });
  const authToken = typeof rawAuthToken === "string" ? rawAuthToken : undefined;

  return fetchJson<ConfirmationMonitoringEventsResponse>(
    buildApiUrl(`/api/watchlists/${id}/confirmation-events`, nextParams),
    {
      headers: authHeaders(authToken),
      cache: "no-store",
      next: { revalidate: 0 },
      signal,
      source: source ?? "WatchlistEvents",
    },
  );
}

export async function clearWatchlistConfirmationEvents(
  id: number,
  authToken?: string,
): Promise<ConfirmationMonitoringClearResponse> {
  return fetchJson<ConfirmationMonitoringClearResponse>(
    buildApiUrl(`/api/watchlists/${id}/confirmation-events`),
    { method: "DELETE", headers: authHeaders(authToken) },
  );
}

export async function clearWatchlistConfirmationEvent(
  id: number,
  eventId: number,
  authToken?: string,
): Promise<ConfirmationMonitoringClearResponse> {
  return fetchJson<ConfirmationMonitoringClearResponse>(
    buildApiUrl(`/api/watchlists/${id}/confirmation-events/${eventId}`),
    { method: "DELETE", headers: authHeaders(authToken) },
  );
}

export async function refreshWatchlistConfirmationMonitoring(
  id: number,
  authToken?: string,
): Promise<ConfirmationMonitoringRefreshResponse> {
  return fetchJson<ConfirmationMonitoringRefreshResponse>(
    buildApiUrl(`/api/watchlists/${id}/confirmation-monitoring/refresh`),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function markWatchlistSeen(id: number, authToken?: string) {
  return fetchJson<{ watchlist_id: number; last_seen_at: string; unseen_count: number }>(
    buildApiUrl(`/api/watchlists/${id}/seen`),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function addToWatchlist(id: number, symbol: string, authToken?: string) {
  const response = await fetchJson<{ status: string; symbol: string }>(buildApiUrl(`/api/watchlists/${id}/add`, { symbol }), {
    method: "POST",
    headers: authHeaders(authToken),
  });
  if (response.status === "added") trackEvent("ticker_added_to_watchlist", { ticker: symbol, entity_id: String(id) });
  return response;
}

export async function followTicker(symbol: string): Promise<{ status: "added" | "exists"; symbol: string; watchlist: WatchlistSummary }> {
  const response = await fetchJson<{ status: "added" | "exists"; symbol: string; watchlist: WatchlistSummary }>(buildApiUrl("/api/watchlists/follow"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ symbol }),
  });
  if (response.status === "added") trackEvent("ticker_added_to_watchlist", { ticker: symbol, entity_id: String(response.watchlist.id) });
  return response;
}

export async function addWatchlistTarget(
  id: number,
  target: { type: string; value: string; label?: string },
  authToken?: string,
) {
  return fetchJson<{ status: string; symbol?: string | null; target?: { type: string; value?: string | null; label?: string | null } }>(
    buildApiUrl(`/api/watchlists/${id}/add`, {
      target_type: target.type,
      target_value: target.value,
      target_label: target.label,
    }),
    {
      method: "POST",
      headers: authHeaders(authToken),
    },
  );
}

export async function removeFromWatchlist(id: number, symbol: string, authToken?: string) {
  return fetchJson<{ status: string; symbol: string }>(buildApiUrl(`/api/watchlists/${id}/remove`, { symbol }), {
    method: "DELETE",
    headers: authHeaders(authToken),
  });
}

export async function removeWatchlistTarget(id: number, target: { type: string; value: string }, authToken?: string) {
  return fetchJson<{ status: string; symbol?: string | null; target?: { type: string; value?: string | null } }>(
    buildApiUrl(`/api/watchlists/${id}/remove`, {
      target_type: target.type,
      target_value: target.value,
    }),
    {
      method: "DELETE",
      headers: authHeaders(authToken),
    },
  );
}

export async function deleteWatchlist(id: number, authToken?: string) {
  return fetchNoContent(buildApiUrl(`/api/watchlists/${id}`), {
    method: "DELETE",
    headers: authHeaders(authToken),
  });
}

export async function listSavedScreens(authToken?: string): Promise<SavedScreensResponse> {
  return fetchJson<SavedScreensResponse>(buildApiUrl("/api/saved-screens"), {
    headers: authHeaders(authToken),
  });
}

export async function createSavedScreen(
  payload: { name: string; params: Record<string, string>; last_viewed_at?: string | null },
  authToken?: string,
): Promise<SavedScreen> {
  return fetchJson<SavedScreen>(buildApiUrl("/api/saved-screens"), {
    method: "POST",
    headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
    body: JSON.stringify(payload),
  });
}

export async function updateSavedScreen(
  id: number,
  payload: { name?: string; params?: Record<string, string>; last_viewed_at?: string | null },
  authToken?: string,
): Promise<SavedScreen> {
  return fetchJson<SavedScreen>(buildApiUrl(`/api/saved-screens/${id}`), {
    method: "PATCH",
    headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
    body: JSON.stringify(payload),
  });
}

export async function deleteSavedScreen(id: number, authToken?: string) {
  return fetchNoContent(buildApiUrl(`/api/saved-screens/${id}`), {
    method: "DELETE",
    headers: authHeaders(authToken),
  });
}

export async function listSavedScreenEvents(
  params: QueryParams & { authToken?: string } = {},
): Promise<SavedScreenEventsResponse> {
  const nextParams: QueryParams = { ...params };
  const authToken = typeof params.authToken === "string" ? params.authToken : undefined;
  delete nextParams.authToken;
  return fetchJson<SavedScreenEventsResponse>(buildApiUrl("/api/saved-screens/events", nextParams), {
    headers: authHeaders(authToken),
  });
}

export async function getMonitoringInbox(authToken?: string, options?: { source?: string; refresh?: boolean }): Promise<MonitoringInboxResponse> {
  return fetchJson<MonitoringInboxResponse>(buildApiUrl("/api/monitoring/inbox", options?.refresh ? { refresh: "true" } : undefined), {
    headers: authHeaders(authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    source: options?.source ?? "MonitoringInbox",
  });
}

export async function getMonitoringSources(options?: { force?: boolean; source?: string }): Promise<MonitoringSourcesResponse> {
  if (typeof window !== "undefined") {
    if (!options?.force && monitoringSourcesCache && monitoringSourcesCache.expiresAt > Date.now()) return monitoringSourcesCache.value;
    if (!options?.force && monitoringSourcesPromise) return monitoringSourcesPromise;
  }
  const request = fetchJson<MonitoringSourcesResponse>(buildApiUrl("/api/monitoring/sources"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: options?.source ?? "MonitoringSources",
  }).then((response) => {
    if (typeof window !== "undefined") {
      monitoringSourcesCache = { value: response, expiresAt: Date.now() + 5 * 60_000 };
    }
    return response;
  }).finally(() => {
    if (typeof window !== "undefined") monitoringSourcesPromise = null;
  });
  if (typeof window !== "undefined") monitoringSourcesPromise = request;
  return request;
}

export async function getMonitoringSourceCounts(options?: { source?: string }): Promise<{ counts: MonitoringCounts; unread_total: number }> {
  return fetchJson<{ counts: MonitoringCounts; unread_total: number }>(buildApiUrl("/api/monitoring/source-counts"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: options?.source ?? "MonitoringSourceCounts",
  });
}

export async function getAdminResearchPublishingHealth(): Promise<AdminResearchPublishingHealth> {
  return fetchJson<AdminResearchPublishingHealth>(buildApiUrl("/api/admin/research-briefs/health"), {
    cache: "no-store",
    next: { revalidate: 0 },
    source: "AdminResearchBriefs",
  });
}

export async function stopMonitoringSource(sourceType: string, sourceId: string): Promise<void> {
  return fetchNoContent(buildApiUrl(`/api/monitoring/sources/${encodeURIComponent(sourceType)}/${encodeURIComponent(sourceId)}`), {
    method: "DELETE",
  });
}

export async function getEventCalendar(params: {
  start: string;
  end: string;
  scope?: EventCalendarScope;
  signal?: AbortSignal;
  source?: string;
}): Promise<EventCalendarResponse> {
  const query = {
      start: params.start,
      end: params.end,
      scope: params.scope ?? "watchlist",
  };
  const url = buildApiUrl("/api/monitoring/event-calendar", query);
  const cacheKey = `${query.start}:${query.end}:${query.scope}`;
  if (typeof window !== "undefined" && !params.signal?.aborted) {
    const cached = eventCalendarCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) return cached.value;
  }
  const response = await fetchJson<EventCalendarResponse>(url, {
      cache: "no-store",
      next: { revalidate: 0 },
      signal: params.signal,
      source: params.source ?? "EventCalendar",
  });
  if (typeof window !== "undefined" && !params.signal?.aborted) {
    eventCalendarCache.set(cacheKey, { value: response, expiresAt: Date.now() + EVENT_CALENDAR_CACHE_TTL_MS });
  }
  return response;
}

export type MonitoringUnreadCountResponse = {
  unread_count: number;
  status?: string;
};

export async function getMonitoringUnreadCount(authToken?: string, options?: { force?: boolean; source?: string }): Promise<MonitoringUnreadCountResponse> {
  if (typeof window !== "undefined") {
    if (unreadPromise) return unreadPromise;
    if (!options?.force && unreadCache && unreadCache.expiresAt > Date.now()) return unreadCache.value;
  }

  const request = fetchJson<MonitoringUnreadCountResponse>(buildApiUrl("/api/monitoring/unread-count"), {
    headers: authHeaders(authToken),
    cache: "no-store",
    next: { revalidate: 0 },
    source: options?.source ?? "AccountNav",
  })
    .then((response) => {
      if (typeof window !== "undefined" && response.status !== "temporarily_unavailable") {
        unreadCache = { value: response, expiresAt: Date.now() + CLIENT_CACHE_TTL_MS };
      }
      return response;
    })
    .finally(() => {
      if (typeof window !== "undefined") unreadPromise = null;
    });

  if (typeof window !== "undefined") unreadPromise = request;
  return request;
}

export type MonitoringReadMutationResponse = {
  id?: number;
  item_ids?: number[];
  read?: boolean;
  source_id?: string;
  source_type?: string;
  marked_read?: number;
  marked_unread?: number;
  dismissed?: number;
  source_unread_count?: number;
  unread_count: number;
  counts?: MonitoringCounts;
};

export async function markMonitoringItemsRead(itemIds: number[], authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl("/api/monitoring/items/mark-read"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
      body: JSON.stringify({ item_ids: itemIds }),
    },
  );
}

export async function markMonitoringItemsUnread(itemIds: number[], authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl("/api/monitoring/items/mark-unread"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
      body: JSON.stringify({ item_ids: itemIds }),
    },
  );
}

export async function dismissMonitoringItems(itemIds: number[], authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl("/api/monitoring/items/dismiss"),
    {
      method: "POST",
      headers: { "Content-Type": "application/json", ...authHeaders(authToken) },
      body: JSON.stringify({ item_ids: itemIds }),
    },
  );
}

export async function markMonitoringAlertRead(alertId: number, authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl(`/api/monitoring/alerts/${encodeURIComponent(String(alertId))}/read`),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function markMonitoringAlertUnread(alertId: number, authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl(`/api/monitoring/alerts/${encodeURIComponent(String(alertId))}/unread`),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function markMonitoringSourceRead(sourceId: string, sourceType = "watchlist", authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl(`/api/monitoring/sources/${encodeURIComponent(sourceId)}/mark-read`, { source_type: sourceType }),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function markMonitoringSourceUnread(sourceId: string, sourceType = "watchlist", authToken?: string): Promise<MonitoringReadMutationResponse> {
  return fetchJson<MonitoringReadMutationResponse>(
    buildApiUrl(`/api/monitoring/sources/${encodeURIComponent(sourceId)}/mark-unread`, { source_type: sourceType }),
    { method: "POST", headers: authHeaders(authToken) },
  );
}

export async function getWatchlistFeed(id: number, params: QueryParams): Promise<FeedResponse> {
  return fetchJson<FeedResponse>(buildApiUrl(`/api/watchlists/${id}/feed`, params));
}

export async function listNotificationSubscriptions(params: {
  source_type?: "watchlist" | "saved_view" | "event_calendar";
  source_id?: string;
  email?: string;
}): Promise<{ items: NotificationSubscription[] }> {
  return fetchJson<{ items: NotificationSubscription[] }>(
    buildApiUrl("/api/notification-subscriptions", {
      source_type: params.source_type,
      source_id: params.source_id,
      email: params.email,
    }),
  );
}

export async function saveNotificationSubscription(
  payload: NotificationSubscriptionPayload,
): Promise<NotificationSubscription> {
  return fetchJson<NotificationSubscription>(buildApiUrl("/api/notification-subscriptions"), {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ frequency: "daily", ...payload }),
  });
}

export async function deleteNotificationSubscription(id: number): Promise<void> {
  return fetchNoContent(buildApiUrl(`/api/notification-subscriptions/${id}`), {
    method: "DELETE",
  });
}

export type CalculatorClose = { ticker: string; price: number; as_of: string; source: string; price_basis: string };
export function getOptionsActivity(symbol: string, signal?: AbortSignal) {
  return fetchJson<import("./types").OptionsFlowSummary>(buildApiUrl("/api/tools/options/activity", { symbol }), { method: "POST", signal, cache: "no-store", source: "options-activity", requestSource: "client" });
}
export type CalculatorOptionContract = { ticker: string; kind: "call" | "put"; strike: number; expiration: string; exercise_style: string; close?: CalculatorClose; no_trade?: boolean };
export type CalculatorOptionChain = { symbol: string; expiration: string; contracts: CalculatorOptionContract[]; excluded: number; truncated: boolean; next_cursor?: string | null; source: string; price_provider?: "alpaca" | "massive" };
export function getCalculatorOptionPrices(tickers: string[], signal?: AbortSignal) {
  return fetchJson<{ closes: CalculatorClose[]; no_trade: string[]; source: string }>(buildApiUrl("/api/tools/options/prices", { tickers: tickers.join(",") }), { signal, cache: "no-store", source: "options-calculator", requestSource: "client" });
}
export function getCalculatorOptionContracts(symbol: string, expiration: string, cursor?: string, signal?: AbortSignal) {
  return fetchJson<CalculatorOptionChain>(buildApiUrl("/api/tools/options/contracts", { symbol, expiration, cursor }), { signal, cache: "no-store", source: "options-calculator", requestSource: "client" });
}
export function getCalculatorClose(ticker: string, signal?: AbortSignal) {
  return fetchJson<CalculatorClose>(buildApiUrl("/api/tools/options/close", { ticker }), { signal, cache: "no-store", source: "options-calculator", requestSource: "client" });
}
export function getCalculatorExpirations(symbol: string, spot: number, cursor?: string, signal?: AbortSignal) {
  return fetchJson<{ symbol: string; expirations: string[]; truncated: boolean; next_cursor?: string | null }>(buildApiUrl("/api/tools/options/expirations", { symbol, spot, cursor }), { signal, cache: "no-store", source: "options-calculator", requestSource: "client" });
}
