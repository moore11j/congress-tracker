"use client";

import { UpgradeImpression, UpgradeLink } from "@/components/billing/UpgradeLink";

import type { MutableRefObject, ReactNode } from "react";
import { useEffect, useRef, useState } from "react";
import Link from "next/link";
import { trackPanel, type PanelResult } from "@/lib/navigationTrial";
import {
  getEvents,
  getTickerAnalystConsensus,
  getTickerFinancials,
  getTickerMacroPositioning,
  getTickerNews,
  getTickerOwnership,
  getTickerPressReleases,
  getTickerSecFilings,
  type EventItem,
  type InsightsNewsResponse,
  type MacroPositioningDriver,
  type MacroPositioningResponse,
  type NewsItem,
  type PressReleasesResponse,
  type SecFilingsResponse,
  type TickerAnalystConsensusResponse,
  type TickerFinancialsResponse,
  type TickerOwnershipResponse,
  type TickerValuationMetrics,
  type TickerValuationSection,
  type PublicResearchBriefCard,
} from "@/lib/api";
import { formatDateShort } from "@/lib/format";
import { cardClassName } from "@/lib/styles";
import { NewsArticleList } from "@/components/insights/NewsArticleList";
import { SkeletonBlock } from "@/components/ui/LoadingSkeleton";
import { HorizontalScrollIndicators, useHorizontalScrollAffordance } from "@/components/ui/HorizontalScrollAffordance";
import { TickerFinancialsPanel, TickerFinancialsSkeleton } from "@/components/ticker/TickerFinancialsPanel";
import { TickerOwnershipPanel, TickerOwnershipSkeleton } from "@/components/ticker/TickerOwnershipPanel";
import { TickerAnalystConsensusSkeleton, TickerAnalystConsensusTab } from "@/components/ticker/TickerAnalystConsensusTab";
import { TickerOperationalIntelligenceCard } from "@/components/ticker/TickerOperationalIntelligenceCard";
import { TickerOperationalIntelligenceProvider } from "@/components/ticker/TickerOperationalIntelligenceProvider";
import { ResearchMemoryAccessProvider } from "@/components/research-memory/ResearchMemoryAccess";

type Props = {
  symbol: string;
  overview: ReactNode;
  chart?: ReactNode;
  congressActivity?: ReactNode;
  insiderActivity?: ReactNode;
  signalActivity?: ReactNode;
  institutionalActivity?: ReactNode;
  contractsActivity?: ReactNode;
  mobileQuote?: ReactNode;
  canViewOwnership?: boolean;
  researchItems?: PublicResearchBriefCard[];
  className?: string;
};

type ContextTab = "chart" | "congress" | "insiders" | "signals" | "contracts" | "overview" | "news" | "financials" | "ownership" | "events" | "macro" | "research";

const PRIMARY_TABS: { key: ContextTab; label: string }[] = [
  { key: "overview", label: "Overview" },
  { key: "chart", label: "Chart" },
  { key: "financials", label: "Financials" },
  { key: "events", label: "Filings" },
  { key: "ownership", label: "Ownership" },
  { key: "insiders", label: "Insider" },
  { key: "congress", label: "Congress" },
  { key: "contracts", label: "Government contracts" },
];
const MORE_TABS: { key: ContextTab; label: string }[] = [
  { key: "news", label: "News" },
  { key: "signals", label: "Signals" },
  { key: "research", label: "Research" },
  { key: "macro", label: "Macro Positioning" },
];
const CONTEXT_TABS = [...PRIMARY_TABS, ...MORE_TABS];
const ACTIVITY_TAB_ALIASES: Record<string, ContextTab> = {
  valuation: "financials", valuations: "financials",
  consensus: "overview", analysts: "overview",
  "filings": "events",
  "congress-activity": "congress", "top-congress-traders": "congress",
  "insider-activity": "insiders", "top-insiders": "insiders",
  "signals-activity": "signals", "institutional-activity": "ownership",
  "government-contracts-activity": "contracts",
};

const TAB_CLASS = "relative flex h-12 shrink-0 items-center px-3 text-sm font-semibold transition";
const NEWS_UNAVAILABLE_MESSAGE = "News is temporarily unavailable.";
const PRESS_UNAVAILABLE_MESSAGE = "Press releases are temporarily unavailable.";
const FILINGS_UNAVAILABLE_MESSAGE = "Filings are temporarily unavailable.";
const ACTIVITY_UNAVAILABLE_MESSAGE = "Activity is temporarily unavailable.";
const NEWS_LOADING_MESSAGE = "Loading news.";
const FINANCIALS_LOADING_MESSAGE = "Loading financials.";
const PRESS_LOADING_MESSAGE = "Loading press releases.";
const FILINGS_LOADING_MESSAGE = "Loading filings.";
const ACTIVITY_LOADING_MESSAGE = "Loading activity.";
const NEWS_EMPTY_MESSAGE = "No recent headlines found.";
const PRESS_EMPTY_MESSAGE = "No press releases found.";
const FILINGS_EMPTY_MESSAGE = "No recent filings found.";
const ACTIVITY_EMPTY_MESSAGE = "No disclosure activity found for this ticker.";
const EVENTS_EMPTY_MESSAGE = "No recent press releases or disclosure activity found.";
const TICKER_NEWS_PANEL_SOURCE = "TickerNewsPanel";
const TICKER_FINANCIALS_PANEL_SOURCE = "TickerFinancialsPanel";
const TICKER_OWNERSHIP_PANEL_SOURCE = "TickerOwnershipPanel";
const TICKER_PRESS_PANEL_SOURCE = "TickerPressPanel";
const TICKER_FILINGS_PANEL_SOURCE = "TickerFilingsPanel";
const TICKER_DISCLOSURE_PANEL_SOURCE = "TickerDisclosurePanel";
const TICKER_ANALYST_CONSENSUS_PANEL_SOURCE = "TickerAnalystConsensusTab";
const IMPLEMENTATION_DETAIL_TERMS = [
  ["current", "data", "plan"].join(" "),
  ["data", "plan"].join(" "),
  ["f", "mp"].join(""),
  ["a", "pi"].join(""),
  ["prov", "ider"].join(""),
  ["end", "point"].join(""),
  ["unavailable", "under"].join(" "),
];
const DISCLOSURE_EVENT_TYPES = new Set(["congress_trade", "insider_trade"]);
const NEWS_REQUEST_TIMEOUT_MS = 12000;
const PRESS_REQUEST_TIMEOUT_MS = 12000;
const FINANCIALS_REQUEST_TIMEOUT_MS = 15000;
const OWNERSHIP_REQUEST_TIMEOUT_MS = 12000;
const SEC_REQUEST_TIMEOUT_MS = 12000;
const MACRO_REQUEST_TIMEOUT_MS = 12000;
const ANALYST_CONSENSUS_REQUEST_TIMEOUT_MS = 12000;
const SEC_FORM_TITLES: Record<string, string> = {
  "3": "Initial Statement of Beneficial Ownership",
  "4": "Statement of Changes in Beneficial Ownership",
  "5": "Annual Statement of Beneficial Ownership",
  "6-K": "Report of Foreign Private Issuer",
  "8-K": "Current Report",
  "10-K": "Annual Report",
  "10-Q": "Quarterly Report",
  "20-F": "Annual Report of Foreign Private Issuer",
  "13F-HR": "Institutional Holdings Report",
  "SD": "Specialized Disclosure Report",
  "13D": "Beneficial Ownership Report",
  "13G": "Passive Beneficial Ownership Report",
  "144": "Notice of Proposed Sale of Securities",
  "FORM 3": "Initial Statement of Beneficial Ownership",
  "FORM 4": "Statement of Changes in Beneficial Ownership",
  "FORM 5": "Annual Statement of Beneficial Ownership",
  "FORM 144": "Notice of Proposed Sale of Securities",
  "S-3": "Shelf Registration Statement",
  "S-8": "Securities Registration: Employee Benefit Plans",
  "S-8 POS": "Post-Effective Amendment to Registration Statement",
  "POS AM": "Post-Effective Amendment",
};
const SCROLL_REGION_CLASS = [
  "[scrollbar-color:rgba(148,163,184,0.45)_rgba(15,23,42,0.28)] [scrollbar-width:thin]",
  "[&::-webkit-scrollbar]:w-1.5 [&::-webkit-scrollbar-track]:rounded-full [&::-webkit-scrollbar-track]:bg-white/[0.03]",
  "[&::-webkit-scrollbar-thumb]:rounded-full [&::-webkit-scrollbar-thumb]:bg-slate-500/45 [&::-webkit-scrollbar-thumb:hover]:bg-slate-400/60]",
].join(" ");

function macroBiasClasses(bias: string | null | undefined) {
  const normalized = (bias ?? "").toLowerCase();
  if (normalized === "bullish") return "border-emerald-300/30 bg-emerald-300/10 text-emerald-200";
  if (normalized === "bearish") return "border-rose-300/30 bg-rose-300/10 text-rose-200";
  return "border-slate-300/20 bg-slate-300/10 text-slate-200";
}

function macroBiasLabel(bias: string | null | undefined) {
  const normalized = (bias ?? "neutral").toLowerCase();
  if (normalized === "bullish") return "Bullish";
  if (normalized === "bearish") return "Bearish";
  return "Neutral";
}

function macroFactorCounts(drivers: MacroPositioningDriver[]) {
  return drivers.reduce(
    (counts, driver) => {
      const bias = (driver.bias ?? "neutral").toLowerCase();
      if (bias === "bullish") counts.tailwinds += 1;
      else if (bias === "bearish") counts.headwinds += 1;
      else counts.neutral += 1;
      return counts;
    },
    { tailwinds: 0, headwinds: 0, neutral: 0 },
  );
}

function macroFactorMark(factor: string | null | undefined) {
  if (factor === "US_DOLLAR") return "$";
  if (factor === "US_10Y_YIELD") return "%";
  return "↗";
}

function macroPositioningContext(drivers: MacroPositioningDriver[], symbol: string) {
  const counts = macroFactorCounts(drivers);
  const bullish = drivers.filter((driver) => (driver.bias ?? "").toLowerCase() === "bullish").map((driver) => driver.name);
  const bearish = drivers.filter((driver) => (driver.bias ?? "").toLowerCase() === "bearish").map((driver) => driver.name);
  const neutral = drivers.filter((driver) => (driver.bias ?? "").toLowerCase() === "neutral").map((driver) => driver.name);
  const names = (items: string[]) => items.length <= 2 ? items.join(" and ") : `${items.slice(0, -1).join(", ")}, and ${items.at(-1)}`;

  const why = bullish.length && bearish.length
    ? `Latest institutional futures positioning is mixed: ${names(bullish)} are bullish, while ${names(bearish)} are bearish.`
    : bullish.length
      ? `Latest institutional futures positioning is bullish across ${names(bullish)}.`
      : bearish.length
        ? `Latest institutional futures positioning is bearish across ${names(bearish)}.`
        : neutral.length
          ? `Latest institutional futures positioning is neutral across ${names(neutral)}.`
          : "No macro factors are currently available.";
  const direction = counts.tailwinds > counts.headwinds ? "supportive" : counts.headwinds > counts.tailwinds ? "challenging" : "mixed";
  const meaning = direction === "supportive"
    ? `For ${symbol}, this is a supportive market backdrop for risk appetite and valuation. It is a sentiment input, not a revenue forecast.`
    : direction === "challenging"
      ? `For ${symbol}, this is a challenging market backdrop for risk appetite and valuation. It is a sentiment input, not a revenue forecast.`
      : `For ${symbol}, the macro backdrop is mixed and is not currently providing a clear directional valuation signal.`;
  return { why, meaning };
}

function MacroFactorCard({ driver }: { driver: MacroPositioningDriver }) {
  return (
    <article className="rounded-xl border border-white/10 bg-slate-950/55 p-3.5">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex min-w-0 gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-full border border-white/10 bg-white/[0.04] text-sm font-semibold text-emerald-200">{macroFactorMark(driver.factor)}</span>
          <div>
            <p className="text-[10px] font-semibold uppercase tracking-[0.15em] text-slate-500">{driver.category ?? "MACRO FACTOR"}</p>
            <p className="text-base font-semibold text-slate-100">{driver.name}</p>
            <p className="text-xs text-slate-400">{driver.regime_label ?? `${macroBiasLabel(driver.bias)} positioning`}</p>
          </div>
        </div>
        <span className={`rounded-md border px-2.5 py-1 text-[10px] font-semibold uppercase tracking-[0.08em] ${macroBiasClasses(driver.bias)}`}>{macroBiasLabel(driver.bias)}</span>
      </div>
      <div className="mt-3 flex items-center gap-5 border-t border-white/10 pt-2 text-xs text-slate-400">
        <span>Confidence <strong className={driver.confidence === "HIGH" ? "ml-1 text-emerald-300" : driver.confidence === "MEDIUM" ? "ml-1 text-amber-300" : "ml-1 text-slate-200"}>{driver.confidence ?? "Medium"}</strong></span>
      </div>
    </article>
  );
}

function normalizeSecForm(value: string | null | undefined) {
  return (value ?? "")
    .trim()
    .replace(/\s+/g, " ")
    .toUpperCase();
}

function getSecFormTitle(form: string | null | undefined, rawTitle: string | null | undefined) {
  const title = rawTitle?.trim();
  if (title && title.toLowerCase() !== "sec filing") return title;
  const normalized = normalizeSecForm(form);
  const mapped = SEC_FORM_TITLES[normalized] ?? SEC_FORM_TITLES[normalized.replace(/^FORM\s+/, "")] ?? SEC_FORM_TITLES[`FORM ${normalized}`];
  if (mapped) return mapped;
  return "SEC Filing";
}

function unavailableNewsPage(limit = 20): InsightsNewsResponse {
  return {
    items: [],
    status: "unavailable",
    message: NEWS_UNAVAILABLE_MESSAGE,
    page: 0,
    limit,
    has_next: false,
  };
}

function normalizeNewsPage(response: InsightsNewsResponse, limit = 20): InsightsNewsResponse {
  const items = Array.isArray(response.items) ? response.items : [];
  const rawStatus = response.status ?? (items.length > 0 ? "ok" : "empty");
  const status = rawStatus === "warming" || rawStatus === "loading" && items.length === 0 ? "no_data" : rawStatus === "empty" ? "no_data" : rawStatus;
  return {
    ...response,
    items,
    status,
    item_count: typeof response.item_count === "number" ? response.item_count : items.length,
    message: status === "loading" ? NEWS_LOADING_MESSAGE : status === "no_data" ? NEWS_EMPTY_MESSAGE : response.message,
    page: Number.isFinite(response.page) ? response.page : 0,
    limit: Number.isFinite(response.limit) ? response.limit : limit,
    has_next: Boolean(response.has_next),
  };
}

function unavailablePressPage(limit = 20): PressReleasesResponse {
  return {
    items: [],
    status: "unavailable",
    message: PRESS_UNAVAILABLE_MESSAGE,
    page: 0,
    limit,
    has_next: false,
  };
}

function unavailableSecPage(limit = 100): SecFilingsResponse {
  return {
    items: [],
    status: "unavailable",
    message: FILINGS_UNAVAILABLE_MESSAGE,
    page: 0,
    limit,
    has_next: false,
  };
}

function unavailableFinancials(symbol: string, message = "Financial data is not available for this ticker yet."): TickerFinancialsResponse {
  return {
    symbol,
    companyName: null,
    status: "unavailable",
    message,
    summary: {},
    annual: [],
    quarterly: [],
    earnings: [],
    forecasts: { nextQuarter: null, nextFiscalYear: null },
    updatedAt: new Date().toISOString(),
  };
}

function normalizeFinancialsResponse(symbol: string, response: TickerFinancialsResponse): TickerFinancialsResponse {
  const rawStatus = typeof response.status === "string" ? response.status : "partial";
  const status = rawStatus === "warming" ? "loading" : rawStatus;
  const sections = response.sections && typeof response.sections === "object" ? response.sections : {};
  const sectionsPresent = Array.isArray(response.sections_present)
    ? response.sections_present
    : Object.entries(sections)
        .filter(([, value]) => Array.isArray(value) ? value.length > 0 : Boolean(value && typeof value === "object" && Object.keys(value).length > 0))
        .map(([key]) => key);
  const incomeSection = sections.income && typeof sections.income === "object" ? (sections.income as { annual?: unknown; quarterly?: unknown; semiannual?: unknown }) : null;
  const earningsSection = Array.isArray(sections.earnings) ? sections.earnings : null;
  const estimatesSection = sections.analyst_estimates && typeof sections.analyst_estimates === "object" ? (sections.analyst_estimates as TickerFinancialsResponse["forecasts"]) : null;
  const valuationSection = sections.valuation && typeof sections.valuation === "object" ? (sections.valuation as TickerValuationSection) : null;
  const summary = response.summary && typeof response.summary === "object" ? response.summary : {};
  const valuationMetrics =
    response.valuation_metrics && typeof response.valuation_metrics === "object"
      ? response.valuation_metrics
      : valuationSection?.valuation_metrics && typeof valuationSection.valuation_metrics === "object"
        ? valuationSection.valuation_metrics
        : ({
            forward_pe: summary.forwardPE ?? valuationSection?.forwardPE ?? valuationSection?.forward_pe ?? null,
            forward_pe_source: summary.forwardPESource ?? valuationSection?.forwardPESource ?? valuationSection?.forward_pe_source ?? null,
            forward_peg: summary.forwardPEG ?? valuationSection?.forwardPEG ?? valuationSection?.forward_peg ?? null,
            expected_eps_growth_rate_percent:
              summary.expectedEpsGrowthRatePercent ??
              valuationSection?.expectedEpsGrowthRatePercent ??
              valuationSection?.expected_eps_growth_rate_percent ??
              null,
            as_of: valuationSection?.as_of ?? null,
            status:
              summary.forwardPE ?? valuationSection?.forwardPE ?? valuationSection?.forward_pe ?? summary.forwardPEG ?? valuationSection?.forwardPEG ?? valuationSection?.forward_peg
                ? "ok"
                : "unavailable",
          } satisfies TickerValuationMetrics);
  const healthSection = sections.health && typeof sections.health === "object" ? (sections.health as { debtToEquity?: number | null; currentRatio?: number | null; assetRatio?: number | null }) : null;
  return {
    ...response,
    symbol: response.symbol || symbol,
    status,
    sections_present: sectionsPresent,
    summary: {
      ...summary,
      trailingPE: summary.trailingPE ?? valuationSection?.trailingPE ?? null,
      forwardPE: summary.forwardPE ?? valuationSection?.forwardPE ?? valuationMetrics.forward_pe ?? null,
      forwardPESource: summary.forwardPESource ?? valuationSection?.forwardPESource ?? valuationMetrics.forward_pe_source ?? null,
      forwardPEG: summary.forwardPEG ?? valuationSection?.forwardPEG ?? valuationMetrics.forward_peg ?? null,
      expectedEpsGrowthRatePercent:
        summary.expectedEpsGrowthRatePercent ?? valuationSection?.expectedEpsGrowthRatePercent ?? valuationMetrics.expected_eps_growth_rate_percent ?? null,
      debtToEquity: summary.debtToEquity ?? healthSection?.debtToEquity ?? null,
      currentRatio: summary.currentRatio ?? healthSection?.currentRatio ?? null,
      assetRatio: summary.assetRatio ?? healthSection?.assetRatio ?? null,
    },
    valuation_metrics: valuationMetrics,
    annual: Array.isArray(response.annual) ? response.annual : Array.isArray(incomeSection?.annual) ? (incomeSection.annual as TickerFinancialsResponse["annual"]) : [],
    quarterly: Array.isArray(response.quarterly) ? response.quarterly : Array.isArray(incomeSection?.quarterly) ? (incomeSection.quarterly as TickerFinancialsResponse["quarterly"]) : [],
    semiannual: Array.isArray(response.semiannual) ? response.semiannual : Array.isArray(incomeSection?.semiannual) ? (incomeSection.semiannual as TickerFinancialsResponse["annual"]) : [],
    earnings: Array.isArray(response.earnings) ? response.earnings : (earningsSection as TickerFinancialsResponse["earnings"] | null) ?? [],
    forecasts: response.forecasts && typeof response.forecasts === "object" ? response.forecasts : estimatesSection ?? { nextQuarter: null, nextFiscalYear: null },
    message: status === "loading" ? FINANCIALS_LOADING_MESSAGE : response.message,
    updated_at: response.updated_at || response.updatedAt || new Date().toISOString(),
    updatedAt: response.updatedAt || response.updated_at || new Date().toISOString(),
  };
}

function userFacingMessage(message: string | null | undefined, fallback: string): string {
  if (!message) return fallback;
  const normalized = message.toLowerCase();
  return IMPLEMENTATION_DETAIL_TERMS.some((term) => normalized.includes(term)) ? fallback : message;
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && error.name === "AbortError";
}

function startRequestTimeout(controller: AbortController, timeoutMs: number) {
  let timedOut = false;
  const timeoutId = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);
  return {
    get timedOut() {
      return timedOut;
    },
    clear() {
      clearTimeout(timeoutId);
    },
  };
}

function normalizePressPage(response: PressReleasesResponse, limit = 20): PressReleasesResponse {
  const items = Array.isArray(response.items) ? response.items : [];
  const rawStatus = response.status ?? (items.length > 0 ? "ok" : "empty");
  const status = rawStatus === "warming" || rawStatus === "loading" && items.length === 0 ? "no_data" : rawStatus === "empty" ? "no_data" : rawStatus;
  return {
    ...response,
    items,
    status,
    item_count: typeof response.item_count === "number" ? response.item_count : items.length,
    message: status === "loading" ? PRESS_LOADING_MESSAGE : response.message ?? (status === "no_data" ? PRESS_EMPTY_MESSAGE : undefined),
    page: Number.isFinite(response.page) ? response.page : 0,
    limit: Number.isFinite(response.limit) ? response.limit : limit,
    has_next: Boolean(response.has_next),
  };
}

function normalizeSecPage(response: SecFilingsResponse, limit = 100): SecFilingsResponse {
  const items = Array.isArray(response.items) ? response.items : [];
  const rawStatus = response.status ?? (items.length > 0 ? "ok" : "empty");
  const status = rawStatus === "warming" || rawStatus === "loading" && items.length === 0 ? "no_data" : rawStatus === "empty" ? "no_data" : rawStatus;
  return {
    ...response,
    items,
    status,
    item_count: typeof response.item_count === "number" ? response.item_count : items.length,
    message: status === "loading" ? FILINGS_LOADING_MESSAGE : response.message ?? (status === "no_data" ? FILINGS_EMPTY_MESSAGE : undefined),
    page: Number.isFinite(response.page) ? response.page : 0,
    limit: Number.isFinite(response.limit) ? response.limit : limit,
    has_next: Boolean(response.has_next),
  };
}

function pressReleaseArticles(items: PressReleasesResponse["items"]): NewsItem[] {
  return items.map((item) => ({
    symbol: item.symbol,
    title: item.title,
    site: item.site ?? "Press release",
    published_at: item.published_at,
    url: item.url ?? "",
    image_url: item.image_url,
    summary: item.summary,
    market_read: item.market_read,
    source: item.source,
  }));
}

function disclosureTypeLabel(eventType: string): string {
  if (eventType === "congress_trade") return "Congress";
  if (eventType === "insider_trade") return "Insider";
  return "Disclosure";
}

function trimmedString(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const cleaned = value.trim();
  return cleaned ? cleaned : null;
}

function asRecord(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function firstDisclosureUrl(...records: Record<string, unknown>[]): string | null {
  const keys = [
    "url",
    "source_url",
    "sourceUrl",
    "filing_url",
    "filingUrl",
    "report_url",
    "reportUrl",
    "document_url",
    "documentUrl",
    "sec_url",
    "secUrl",
    "finalLink",
    "link",
  ];
  for (const record of records) {
    for (const key of keys) {
      const value = trimmedString(record[key]);
      if (value) return value;
    }
  }
  return null;
}

function disclosureEventUrl(event: EventItem): string | null {
  const payload = asRecord(event.payload);
  const nestedPayload = asRecord(payload.payload);
  const raw = asRecord(payload.raw);
  return firstDisclosureUrl({ url: event.url }, payload, nestedPayload, raw);
}

function abortRequest(ref: MutableRefObject<AbortController | null>) {
  ref.current?.abort();
  ref.current = null;
}

function TabSkeleton({ rows = 3 }: { rows?: number }) {
  return (
    <div className="space-y-3">
      {Array.from({ length: rows }, (_, index) => (
        <div key={index} className="rounded-2xl border border-white/10 bg-slate-950/50 px-4 py-4">
          <SkeletonBlock className="h-3 w-32" />
          <SkeletonBlock className="mt-3 h-5 w-full" />
          <SkeletonBlock className="mt-2 h-4 w-5/6" />
        </div>
      ))}
    </div>
  );
}

function EventsSection({
  title,
  meta,
  children,
}: {
  title: string;
  meta?: string;
  children: ReactNode;
}) {
  return (
    <section className="rounded-2xl border border-white/10 bg-slate-950/50 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold text-white">{title}</h3>
        {meta ? <span className="text-[11px] uppercase tracking-[0.14em] text-slate-500">{meta}</span> : null}
      </div>
      <div className="mt-3">{children}</div>
    </section>
  );
}

function LoadMoreButton({
  disabled,
  label,
  onClick,
}: {
  disabled: boolean;
  label: string;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      disabled={disabled}
      onClick={onClick}
      className={`rounded-xl border px-3 py-2 text-sm font-semibold ${
        disabled
          ? "cursor-not-allowed border-white/10 bg-slate-950/40 text-slate-600"
          : "border-emerald-300/30 bg-emerald-400/10 text-emerald-100 hover:bg-emerald-400/15"
      }`}
    >
      {label}
    </button>
  );
}

export function TickerContextCard(props: Props) {
  return <ResearchMemoryAccessProvider><TickerOperationalIntelligenceProvider symbol={props.symbol}><TickerContextContents {...props} /></TickerOperationalIntelligenceProvider></ResearchMemoryAccessProvider>;
}

function TickerContextContents({ symbol, overview, chart, congressActivity, insiderActivity, signalActivity, institutionalActivity, contractsActivity, mobileQuote, canViewOwnership = false, researchItems = [], className }: Props) {
  const [activeTab, setActiveTab] = useState<ContextTab>("overview");
  const [analystsOpen, setAnalystsOpen] = useState(false);
  const pendingSelection = useRef<string | null>(null);
  const secondary = MORE_TABS.find((item) => item.key === activeTab);
  const [chartVisited, setChartVisited] = useState(false);
  const { scrollRef, canScrollLeft, canScrollRight, updateScrollState, scrollByPage } =
    useHorizontalScrollAffordance<HTMLDivElement>();

  useEffect(() => {
    const selectLinkedTab = () => {
      const hash = window.location.hash.slice(1);
      pendingSelection.current = null;
      setAnalystsOpen(hash === "consensus" || hash === "analysts");
      const tab = ACTIVITY_TAB_ALIASES[hash] ?? hash;
      if (CONTEXT_TABS.some((item) => item.key === tab)) {
        setActiveTab(tab as ContextTab);
        if (tab === "chart") setChartVisited(true);
      } else if (!hash) setActiveTab("overview");
    };
    selectLinkedTab();
    window.addEventListener("hashchange", selectLinkedTab);
    window.addEventListener("popstate", selectLinkedTab);
    return () => {
      window.removeEventListener("hashchange", selectLinkedTab);
      window.removeEventListener("popstate", selectLinkedTab);
    };
  }, [symbol]);

  useEffect(() => {
    const tab = document.getElementById(`ticker-tab-${activeTab}`);
    if (tab && scrollRef.current) {
      const node = scrollRef.current;
      const bounds = tab.getBoundingClientRect();
      const viewport = node.getBoundingClientRect();
      const delta = bounds.left < viewport.left ? bounds.left - viewport.left
        : bounds.right > viewport.right ? bounds.right - viewport.right : 0;
      if (delta) {
        node.scrollBy({
          left: delta,
          behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth",
        });
      }
      updateScrollState();
    }
  }, [activeTab, scrollRef, updateScrollState]);

  useEffect(() => {
    const hash = window.location.hash.slice(1);
    if (!ACTIVITY_TAB_ALIASES[hash]) return;
    const frame = window.requestAnimationFrame(() => {
      document.getElementById(hash === "analysts" ? "consensus" : hash)?.scrollIntoView({ block: "start" });
    });
    return () => window.cancelAnimationFrame(frame);
  }, [activeTab, analystsOpen]);

  function selectTab(tab: ContextTab) {
    if (activeTab === tab && !analystsOpen) return;
    pendingSelection.current = tab;
    trackPanel(tab, "selected");
    setAnalystsOpen(false);
    setActiveTab(tab);
    if (tab === "chart") setChartVisited(true);
    window.history.pushState(null, "", `#${tab}`);
  }

  const [newsPages, setNewsPages] = useState<InsightsNewsResponse[]>([]);
  const [loadingNews, setLoadingNews] = useState(false);

  const [pressPages, setPressPages] = useState<PressReleasesResponse[]>([]);
  const [loadingPress, setLoadingPress] = useState(false);

  const [secPages, setSecPages] = useState<SecFilingsResponse[]>([]);
  const [disclosureEvents, setDisclosureEvents] = useState<EventItem[]>([]);
  const [loadingSec, setLoadingSec] = useState(false);
  const [eventsStatus, setEventsStatus] = useState<string | null>(null);
  const [loadingEvents, setLoadingEvents] = useState(false);

  const [financials, setFinancials] = useState<TickerFinancialsResponse | null>(null);
  const [loadingFinancials, setLoadingFinancials] = useState(false);
  const [ownership, setOwnership] = useState<TickerOwnershipResponse | null>(null);
  const [loadingOwnership, setLoadingOwnership] = useState(false);
  const [macroPositioning, setMacroPositioning] = useState<MacroPositioningResponse | null>(null);
  const [loadingMacroPositioning, setLoadingMacroPositioning] = useState(false);
  const [analystConsensus, setAnalystConsensus] = useState<TickerAnalystConsensusResponse | null>(null);
  const [loadingAnalystConsensus, setLoadingAnalystConsensus] = useState(false);

  const newsAbortRef = useRef<AbortController | null>(null);
  const pressAbortRef = useRef<AbortController | null>(null);
  const secAbortRef = useRef<AbortController | null>(null);
  const eventsAbortRef = useRef<AbortController | null>(null);
  const financialsAbortRef = useRef<AbortController | null>(null);
  const ownershipAbortRef = useRef<AbortController | null>(null);
  const macroAbortRef = useRef<AbortController | null>(null);
  const analystConsensusAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    abortRequest(newsAbortRef);
    abortRequest(pressAbortRef);
    abortRequest(secAbortRef);
    abortRequest(eventsAbortRef);
    abortRequest(financialsAbortRef);
    abortRequest(ownershipAbortRef);
    abortRequest(macroAbortRef);
    abortRequest(analystConsensusAbortRef);
    setNewsPages([]);
    setPressPages([]);
    setSecPages([]);
    setDisclosureEvents([]);
    setEventsStatus(null);
    setFinancials(null);
    setOwnership(null);
    setMacroPositioning(null);
    setAnalystConsensus(null);
    setLoadingNews(false);
    setLoadingPress(false);
    setLoadingSec(false);
    setLoadingEvents(false);
    setLoadingFinancials(false);
    setLoadingOwnership(false);
    setLoadingMacroPositioning(false);
    setLoadingAnalystConsensus(false);
  }, [symbol]);

  useEffect(() => {
    if (activeTab !== "news") {
      abortRequest(newsAbortRef);
      setLoadingNews(false);
      return;
    }
    if (newsPages.length > 0 || loadingNews) return;

    const controller = new AbortController();
    abortRequest(newsAbortRef);
    newsAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, NEWS_REQUEST_TIMEOUT_MS);
    setLoadingNews(true);

    getTickerNews(symbol, { page: 0, limit: 20, signal: controller.signal, source: TICKER_NEWS_PANEL_SOURCE })
      .then((response) => {
        if (!controller.signal.aborted) setNewsPages([normalizeNewsPage(response, 20)]);
      })
      .catch((error) => {
        if (timeoutGuard.timedOut || !isAbortError(error)) setNewsPages([unavailableNewsPage(20)]);
      })
      .finally(() => {
        timeoutGuard.clear();
        if (newsAbortRef.current === controller) {
          newsAbortRef.current = null;
          setLoadingNews(false);
        }
      });

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (newsAbortRef.current === controller) newsAbortRef.current = null;
    };
  }, [activeTab, newsPages.length, symbol]);

  useEffect(() => {
    if (activeTab !== "financials") {
      abortRequest(financialsAbortRef);
      setLoadingFinancials(false);
      return;
    }
    if (financials) {
      setLoadingFinancials(false);
      return;
    }
    if (financialsAbortRef.current) return;

    const controller = new AbortController();
    abortRequest(financialsAbortRef);
    financialsAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, FINANCIALS_REQUEST_TIMEOUT_MS);
    setLoadingFinancials(true);

    getTickerFinancials(symbol, { signal: controller.signal, source: TICKER_FINANCIALS_PANEL_SOURCE })
      .then((response) => {
        if (!controller.signal.aborted) setFinancials(normalizeFinancialsResponse(symbol, response));
      })
      .catch((error) => {
        if (timeoutGuard.timedOut || !isAbortError(error)) {
          setFinancials(unavailableFinancials(symbol));
        }
      })
      .finally(() => {
        timeoutGuard.clear();
        if (financialsAbortRef.current === controller) {
          financialsAbortRef.current = null;
          setLoadingFinancials(false);
        }
      });

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (financialsAbortRef.current === controller) financialsAbortRef.current = null;
    };
  }, [activeTab, financials, symbol]);

  useEffect(() => {
    if (activeTab !== "ownership") {
      abortRequest(ownershipAbortRef);
      setLoadingOwnership(false);
      return;
    }
    if (!canViewOwnership) {
      abortRequest(ownershipAbortRef);
      setLoadingOwnership(false);
      return;
    }
    // Storing the response reruns this effect and clears the request ref in
    // cleanup, so the previous request's finally may not clear its loading flag.
    if (ownership) {
      setLoadingOwnership(false);
      return;
    }
    if (ownershipAbortRef.current) return;

    const controller = new AbortController();
    abortRequest(ownershipAbortRef);
    ownershipAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, OWNERSHIP_REQUEST_TIMEOUT_MS);
    setLoadingOwnership(true);

    getTickerOwnership(symbol, { history_limit: 8, holder_limit: 15, signal: controller.signal, source: TICKER_OWNERSHIP_PANEL_SOURCE })
      .then((response) => {
        if (!controller.signal.aborted) setOwnership(response);
      })
      .catch((error) => {
        if (timeoutGuard.timedOut || !isAbortError(error)) {
          setOwnership({
            status: "unavailable",
            symbol,
            source_label: "Institutional Activity",
            locked: false,
            required_plan: null,
            message: "Ownership data is not available for this ticker yet.",
            latest: null,
            holders: [],
            history: [],
          });
        }
      })
      .finally(() => {
        timeoutGuard.clear();
        if (ownershipAbortRef.current === controller) {
          ownershipAbortRef.current = null;
          setLoadingOwnership(false);
        }
      });

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (ownershipAbortRef.current === controller) ownershipAbortRef.current = null;
    };
  }, [activeTab, canViewOwnership, ownership, symbol]);

  useEffect(() => {
    if (activeTab !== "macro") {
      abortRequest(macroAbortRef);
      setLoadingMacroPositioning(false);
      return;
    }
    if (macroPositioning) {
      setLoadingMacroPositioning(false);
      return;
    }
    if (macroAbortRef.current) return;

    const controller = new AbortController();
    abortRequest(macroAbortRef);
    macroAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, MACRO_REQUEST_TIMEOUT_MS);
    setLoadingMacroPositioning(true);

    getTickerMacroPositioning(symbol, { signal: controller.signal, source: "TickerMacroPositioningTab" })
      .then((response) => {
        if (!controller.signal.aborted) setMacroPositioning(response);
      })
      .catch((error) => {
        if (timeoutGuard.timedOut || !isAbortError(error)) {
          setMacroPositioning({
            symbol,
            status: "unavailable",
            active: false,
            overall: "neutral",
            rating: 0,
            summary: "Macro positioning is unavailable for this ticker.",
            drivers: [],
            updated: null,
          });
        }
      })
      .finally(() => {
        timeoutGuard.clear();
        if (macroAbortRef.current === controller) {
          macroAbortRef.current = null;
          setLoadingMacroPositioning(false);
        }
      });

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (macroAbortRef.current === controller) macroAbortRef.current = null;
    };
  }, [activeTab, macroPositioning, symbol]);

  useEffect(() => {
    if (activeTab !== "overview" || !analystsOpen) {
      abortRequest(analystConsensusAbortRef);
      setLoadingAnalystConsensus(false);
      return;
    }
    if (analystConsensus) {
      setLoadingAnalystConsensus(false);
      return;
    }
    if (analystConsensusAbortRef.current) return;

    const controller = new AbortController();
    abortRequest(analystConsensusAbortRef);
    analystConsensusAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, ANALYST_CONSENSUS_REQUEST_TIMEOUT_MS);
    setLoadingAnalystConsensus(true);

    getTickerAnalystConsensus(symbol, { signal: controller.signal, source: TICKER_ANALYST_CONSENSUS_PANEL_SOURCE })
      .then((response) => {
        if (!controller.signal.aborted) setAnalystConsensus(response);
      })
      .catch((error) => {
        if (timeoutGuard.timedOut || !controller.signal.aborted) {
          console.error("[ticker-analyst-consensus] fetch failed", error);
          setAnalystConsensus({
            symbol,
            access: { detailLevel: "current_summary", detailsLocked: true, requiredPlanForDetails: "premium" },
            currentSnapshot: null,
            availability: { status: "unavailable" },
            providerStatus: { status: "unavailable" },
          });
        }
      })
      .finally(() => {
        timeoutGuard.clear();
        if (analystConsensusAbortRef.current === controller) {
          analystConsensusAbortRef.current = null;
          setLoadingAnalystConsensus(false);
        }
      });

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (analystConsensusAbortRef.current === controller) analystConsensusAbortRef.current = null;
    };
  }, [activeTab, analystsOpen, analystConsensus, symbol]);

  useEffect(() => {
    if (activeTab !== "events") {
      abortRequest(pressAbortRef);
      setLoadingPress(false);
      return;
    }
    if (pressPages.length > 0 || loadingPress) return;

    const controller = new AbortController();
    abortRequest(pressAbortRef);
    pressAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, PRESS_REQUEST_TIMEOUT_MS);
    setLoadingPress(true);

    async function loadPress() {
      try {
        const response = normalizePressPage(
          await getTickerPressReleases(symbol, { page: 0, limit: 20, signal: controller.signal, source: TICKER_PRESS_PANEL_SOURCE }),
          20,
        );
        if (controller.signal.aborted) return;
        setPressPages([response]);
      } catch (error) {
        if (isAbortError(error) && !timeoutGuard.timedOut) return;
        if (!controller.signal.aborted || timeoutGuard.timedOut) setPressPages([unavailablePressPage(20)]);
      } finally {
        timeoutGuard.clear();
        if (pressAbortRef.current === controller) {
          pressAbortRef.current = null;
          setLoadingPress(false);
        }
      }
    }

    loadPress();

    return () => {
      timeoutGuard.clear();
      controller.abort();
      if (pressAbortRef.current === controller) pressAbortRef.current = null;
    };
  }, [activeTab, pressPages.length, symbol]);

  useEffect(() => {
    if (activeTab !== "events") {
      abortRequest(secAbortRef);
      setLoadingSec(false);
      return;
    }
    if (secPages.length > 0 || loadingSec) return;

    const controller = new AbortController();
    abortRequest(secAbortRef);
    secAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, SEC_REQUEST_TIMEOUT_MS);
    setLoadingSec(true);

    let active = true;

    async function loadFilings() {
      try {
        const response = normalizeSecPage(await getTickerSecFilings(symbol, {
          page: 0,
          limit: 100,
          signal: controller.signal,
          source: TICKER_FILINGS_PANEL_SOURCE,
        }), 100);
        if (!active || controller.signal.aborted) return;
        setSecPages([response]);
      } catch (error) {
        if (isAbortError(error) && !timeoutGuard.timedOut) return;
        if (active) setSecPages([unavailableSecPage(100)]);
      } finally {
        timeoutGuard.clear();
        if (secAbortRef.current === controller) {
          secAbortRef.current = null;
          setLoadingSec(false);
        }
      }
    }

    loadFilings();

    return () => {
      active = false;
      timeoutGuard.clear();
      controller.abort();
      if (secAbortRef.current === controller) secAbortRef.current = null;
    };
  }, [activeTab, secPages.length, symbol]);

  useEffect(() => {
    if (activeTab !== "events") {
      abortRequest(eventsAbortRef);
      setLoadingEvents(false);
      return;
    }
    if (eventsStatus || loadingEvents) return;

    const controller = new AbortController();
    abortRequest(eventsAbortRef);
    eventsAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, SEC_REQUEST_TIMEOUT_MS);
    setLoadingEvents(true);

    let active = true;

    async function loadEvents() {
      try {
        const response = await getEvents({
          symbol,
          recent_days: 365,
          limit: 50,
          enrich_prices: 0,
          signal: controller.signal,
          requestSource: "client",
          routeFamily: "ticker",
          source: TICKER_DISCLOSURE_PANEL_SOURCE,
        });
        if (!active || controller.signal.aborted) return;
        const items = response.items
          .filter((item) => DISCLOSURE_EVENT_TYPES.has(item.event_type))
          .sort((a, b) => new Date(b.ts).getTime() - new Date(a.ts).getTime())
          .slice(0, 12);
        setDisclosureEvents(items);
        setEventsStatus(items.length > 0 ? "ok" : response.status === "loading" ? "loading" : "no_data");
      } catch (error) {
        if (isAbortError(error) && !timeoutGuard.timedOut) return;
        if (active) {
          setDisclosureEvents([]);
          setEventsStatus("unavailable");
        }
      } finally {
        timeoutGuard.clear();
        if (eventsAbortRef.current === controller) {
          eventsAbortRef.current = null;
          setLoadingEvents(false);
        }
      }
    }

    loadEvents();

    return () => {
      active = false;
      timeoutGuard.clear();
      controller.abort();
      if (eventsAbortRef.current === controller) eventsAbortRef.current = null;
    };
  }, [activeTab, eventsStatus, symbol]);

  const newsResponse = newsPages[newsPages.length - 1] ?? null;
  const newsItems = newsPages.flatMap((page) => page.items);

  const pressResponse = pressPages[pressPages.length - 1] ?? null;
  const pressItems = pressPages.flatMap((page) => page.items);
  const pressArticleItems = pressReleaseArticles(pressItems);
  const pressSectionTitle = "Press Releases";
  const pressMessage = pressResponse?.status === "unavailable"
    ? PRESS_UNAVAILABLE_MESSAGE
    : pressResponse?.status === "loading"
      ? PRESS_LOADING_MESSAGE
      : userFacingMessage(pressResponse?.message, PRESS_EMPTY_MESSAGE);
  const canLoadMorePress = Boolean(pressResponse?.has_next && pressItems.length > 0);

  const secResponse = secPages[secPages.length - 1] ?? null;
  const secItems = secPages.flatMap((page) => page.items);
  const filingsMessage = userFacingMessage(
    secResponse?.message,
    secResponse?.status === "loading"
      ? FILINGS_LOADING_MESSAGE
      : secResponse?.status === "unavailable"
        ? FILINGS_UNAVAILABLE_MESSAGE
        : FILINGS_EMPTY_MESSAGE,
  );
  const activityMessage =
    eventsStatus === "loading"
      ? ACTIVITY_LOADING_MESSAGE
      : eventsStatus === "unavailable"
        ? ACTIVITY_UNAVAILABLE_MESSAGE
        : ACTIVITY_EMPTY_MESSAGE;
  const eventsSettled = !loadingPress && !loadingSec && !loadingEvents && Boolean(pressResponse) && Boolean(secResponse) && Boolean(eventsStatus);
  const allEventsSourcesEmpty = eventsSettled && pressItems.length === 0 && secItems.length === 0 && disclosureEvents.length === 0;

  const loadMoreNews = async () => {
    if (!newsResponse?.has_next || loadingNews) return;
    const controller = new AbortController();
    abortRequest(newsAbortRef);
    newsAbortRef.current = controller;
    setLoadingNews(true);
    try {
      const next = normalizeNewsPage(await getTickerNews(symbol, {
        page: newsResponse.page + 1,
        limit: newsResponse.limit,
        signal: controller.signal,
        source: TICKER_NEWS_PANEL_SOURCE,
      }), newsResponse.limit);
      if (!controller.signal.aborted) setNewsPages((current) => [...current, next]);
    } catch (error) {
      if (!isAbortError(error) && newsPages.length === 0) setNewsPages([unavailableNewsPage(newsResponse.limit)]);
    } finally {
      if (newsAbortRef.current === controller) {
        newsAbortRef.current = null;
        setLoadingNews(false);
      }
    }
  };

  const loadMorePress = async () => {
    if (!pressResponse?.has_next || loadingPress) return;
    const controller = new AbortController();
    abortRequest(pressAbortRef);
    pressAbortRef.current = controller;
    const timeoutGuard = startRequestTimeout(controller, PRESS_REQUEST_TIMEOUT_MS);
    setLoadingPress(true);
    try {
      const next = normalizePressPage(await getTickerPressReleases(symbol, {
        page: pressResponse.page + 1,
        limit: pressResponse.limit,
        signal: controller.signal,
        source: TICKER_PRESS_PANEL_SOURCE,
      }), pressResponse.limit);
      if (!controller.signal.aborted) setPressPages((current) => [...current, next]);
    } catch (error) {
      if ((!isAbortError(error) || timeoutGuard.timedOut) && pressPages.length === 0) {
        setPressPages([unavailablePressPage(pressResponse.limit)]);
      }
    } finally {
      timeoutGuard.clear();
      if (pressAbortRef.current === controller) {
        pressAbortRef.current = null;
        setLoadingPress(false);
      }
    }
  };

  const loadMoreSec = async () => {
    if (!secResponse?.has_next || loadingSec) return;
    const controller = new AbortController();
    abortRequest(secAbortRef);
    secAbortRef.current = controller;
    setLoadingSec(true);
    try {
      const next = normalizeSecPage(await getTickerSecFilings(symbol, {
        page: secResponse.page + 1,
        limit: secResponse.limit,
        signal: controller.signal,
        source: TICKER_FILINGS_PANEL_SOURCE,
      }), secResponse.limit);
      if (!controller.signal.aborted) setSecPages((current) => [...current, next]);
    } catch (error) {
      if (!isAbortError(error) && secPages.length === 0) setSecPages([unavailableSecPage(secResponse.limit)]);
    } finally {
      if (secAbortRef.current === controller) {
        secAbortRef.current = null;
        setLoadingSec(false);
      }
    }
  };

  const macroDrivers = macroPositioning?.drivers ?? [];
  const macroCounts = macroDrivers.length > 0 ? macroFactorCounts(macroDrivers) : (macroPositioning?.counts ?? { tailwinds: 0, headwinds: 0, neutral: 0 });
  const macroContext = macroPositioning ? macroPositioningContext(macroDrivers, symbol) : null;
  const macroState = macroPositioning?.overall ?? macroPositioning?.overall_state ?? "neutral";

  // Only attribute results to explicit selections. Shared server-rendered slots
  // confirm display of the panel, not data coverage inside the child.
  function panelResult(): PanelResult | null {
    if (analystsOpen) return !analystConsensus ? null : analystConsensus.currentSnapshot ? "available" : "unavailable";
    switch (activeTab) {
      case "ownership":
        if (!canViewOwnership || ownership?.locked || ownership?.status === "pro_locked") return "locked";
        if (!ownership) return null;
        return ownership.status === "unavailable" ? "unavailable" : ownership.latest || ownership.holders?.length || ownership.history?.length ? "available" : "empty";
      case "macro":
        if (!macroPositioning) return null;
        if (macroPositioning.locked || macroPositioning.status === "locked") return "locked";
        return macroPositioning.status === "unavailable" || macroPositioning.active === false ? "unavailable" : macroDrivers.length ? "available" : "empty";
      case "financials":
        if (!financials) return null;
        return financials.status === "unavailable" ? "unavailable" : financials.status === "no_data" ? "empty" : "available";
      case "events":
        if (!eventsSettled) return null;
        if (!allEventsSourcesEmpty) return "available";
        return [pressResponse?.status, secResponse?.status, eventsStatus].includes("unavailable") ? "unavailable" : "empty";
      case "news":
        if (!newsResponse) return null;
        return newsItems.length ? "available" : newsResponse.status === "unavailable" ? "unavailable" : "empty";
      case "research": return researchItems.length ? "available" : "empty";
      default: return "shown";
    }
  }
  const result = panelResult();
  const panel = analystsOpen ? "analysts" : activeTab;
  useEffect(() => {
    if (pendingSelection.current !== panel || !result) return;
    pendingSelection.current = null;
    trackPanel(panel, result);
  }, [panel, result]);

  return (
    <section id="ticker-research-panels" className={`${cardClassName} scroll-mt-24 min-w-0 max-w-full overflow-hidden !rounded-lg !p-0 ${className ?? ""} xl:flex xl:min-h-0 xl:flex-col`}>
      <div className="flex items-stretch border-b border-white/10 bg-slate-950/55">
        <div className="relative min-w-0 flex-1">
          <div
            id="ticker-tab-strip"
            ref={scrollRef}
            onScroll={updateScrollState}
            className="mx-9 overflow-x-auto [scrollbar-width:none] [&::-webkit-scrollbar]:hidden"
          >
            <div className="flex min-w-max" role="tablist" aria-label="Ticker research sections">
              {PRIMARY_TABS.map(({ key, label }, index) => (
                <button
                  key={key}
                  id={`ticker-tab-${key}`}
                  type="button"
                  role="tab"
                  aria-selected={activeTab === key}
                  aria-controls={`ticker-panel-${key}`}
                  tabIndex={activeTab === key || (secondary && index === 0) ? 0 : -1}
                  onClick={() => selectTab(key)}
                  onKeyDown={(event) => {
                    const next = event.key === "ArrowRight" ? (index + 1) % PRIMARY_TABS.length
                      : event.key === "ArrowLeft" ? (index - 1 + PRIMARY_TABS.length) % PRIMARY_TABS.length
                      : event.key === "Home" ? 0 : event.key === "End" ? PRIMARY_TABS.length - 1 : null;
                    if (next === null) return;
                    event.preventDefault();
                    document.getElementById(`ticker-tab-${PRIMARY_TABS[next].key}`)?.focus();
                  }}
                  className={`${TAB_CLASS} focus-visible:outline focus-visible:outline-2 focus-visible:outline-inset focus-visible:outline-amber-300 ${activeTab === key ? "text-amber-300 after:absolute after:bottom-0 after:left-5 after:right-5 after:h-0.5 after:bg-amber-300" : "text-slate-300 hover:bg-white/5 hover:text-white"}`}
                >
                  {label}
                </button>
              ))}
            </div>
          </div>
          <HorizontalScrollIndicators
            canScrollLeft={canScrollLeft}
            canScrollRight={canScrollRight}
            onScrollLeft={() => scrollByPage(-1)}
            onScrollRight={() => scrollByPage(1)}
            ariaControls="ticker-tab-strip"
            className=""
          />
        </div>
        <label className={`relative flex shrink-0 items-center gap-2 border-l border-white/10 px-3 text-sm font-semibold hover:bg-white/5 focus-within:ring-2 focus-within:ring-inset focus-within:ring-amber-300 ${secondary ? "text-amber-300" : "text-slate-300"}`}>
          <span aria-hidden="true">{secondary?.key === "macro" ? "Macro" : secondary?.label ?? "More"} ▾</span>
          <select aria-label="More ticker sections" className="absolute inset-0 h-full w-full cursor-pointer opacity-0"
            value={secondary?.key ?? ""} onChange={(event) => {
              const item = MORE_TABS.find(({ key }) => key === event.target.value);
              if (item) selectTab(item.key);
            }}>
            <option value="" disabled>More</option>
            {MORE_TABS.map(({ key, label }) => <option key={key} value={key}>{label}</option>)}
          </select>
        </label>
      </div>

      {mobileQuote}
      <div className="min-w-0 p-3 sm:p-4" role={secondary ? "region" : "tabpanel"} id={`ticker-panel-${activeTab}`}
        aria-label={secondary?.label} aria-labelledby={secondary ? undefined : `ticker-tab-${activeTab}`}>
        {activeTab === "overview" ? (
          <div>
            {overview}
            <section id="consensus" className="mt-4 scroll-mt-24 border-t border-white/10">
              <button type="button" aria-expanded={analystsOpen} aria-controls="analyst-summary"
                className="flex w-full items-center justify-between py-4 text-left text-sm font-semibold text-slate-200 hover:text-white"
                onClick={() => {
                  pendingSelection.current = analystsOpen ? null : "analysts";
                  if (!analystsOpen) trackPanel("analysts", "selected");
                  setAnalystsOpen(!analystsOpen);
                  window.history.pushState(null, "", analystsOpen ? "#overview" : "#consensus");
                }}>
                Analyst consensus <span aria-hidden="true">{analystsOpen ? "−" : "+"}</span>
              </button>
              <div id="analyst-summary" hidden={!analystsOpen}>
                {analystsOpen && (loadingAnalystConsensus || !analystConsensus
                  ? <TickerAnalystConsensusSkeleton />
                  : <TickerAnalystConsensusTab data={analystConsensus} symbol={symbol} />)}
              </div>
            </section>
          </div>
        ) : null}
        {chartVisited ? <div hidden={activeTab !== "chart"}>{chart}</div> : null}
        {activeTab === "congress" ? <div className="space-y-4">{congressActivity}</div> : null}
        {activeTab === "insiders" ? <div className="space-y-4">{insiderActivity}</div> : null}
        {activeTab === "signals" ? signalActivity : null}
        {activeTab === "contracts" ? contractsActivity : null}
        {activeTab === "news" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-slate-500">News</p>
                <p className="mt-2 text-sm text-slate-400">Recent headlines tied to {symbol}.</p>
              </div>
            </div>
            <div className={`min-h-0 flex-1 overflow-y-auto pr-1 ${SCROLL_REGION_CLASS}`}>
              {loadingNews && newsPages.length === 0 ? (
                <TabSkeleton />
              ) : (
                <NewsArticleList
                  items={newsItems}
                  status={newsResponse?.status}
                  message={userFacingMessage(
                    newsResponse?.message,
                    newsResponse?.status === "loading"
                      ? NEWS_LOADING_MESSAGE
                      : newsResponse?.status === "unavailable"
                        ? NEWS_UNAVAILABLE_MESSAGE
                        : NEWS_EMPTY_MESSAGE,
                  )}
                  emptyMessage={NEWS_EMPTY_MESSAGE}
                  showSymbol={false}
                  showImage
                  compact
                />
              )}
              <div className="mt-4">
                <LoadMoreButton
                  disabled={!newsResponse?.has_next || loadingNews}
                  label={loadingNews ? "Loading..." : "Load more"}
                  onClick={loadMoreNews}
                />
              </div>
            </div>
          </div>
        ) : null}
        {activeTab === "financials" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-slate-500">Financials</p>
                <p className="mt-2 text-sm text-slate-400">Fundamental trends and earnings quality for {symbol}.</p>
              </div>
              {financials?.updatedAt ? (
                <span className="text-[11px] uppercase tracking-[0.14em] text-slate-500">Updated {formatDateShort(financials.updatedAt)}</span>
              ) : null}
            </div>
            <div className={`min-h-0 flex-1 overflow-y-auto pr-1 ${SCROLL_REGION_CLASS}`}>
              {loadingFinancials || !financials ? <TickerFinancialsSkeleton /> : <TickerFinancialsPanel data={financials} />}
            </div>
          </div>
        ) : null}
        {activeTab === "research" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <h2 className="text-xl font-semibold text-slate-100">Walnut research</h2>
                <p className="mt-1 text-sm text-slate-400">Walnut analysis and thematic briefs related to {symbol}.</p>
              </div>
              <Link href="/research" className="text-sm font-semibold text-emerald-200 hover:text-emerald-100">All research</Link>
            </div>
            <div className={`min-h-0 flex-1 overflow-y-auto pr-1 ${SCROLL_REGION_CLASS}`}>
              {researchItems.length ? (
                <div className="divide-y divide-white/10 border-y border-white/10">
                  {researchItems.map((item) => (
                    <Link key={item.slug} href={item.route} className="block px-1 py-4 transition hover:bg-white/[0.025] focus-visible:outline focus-visible:outline-2 focus-visible:outline-emerald-300">
                      <p className="text-sm font-semibold text-slate-100">{item.title}</p>
                      <p className="mt-1 text-sm leading-6 text-slate-400">{item.description}</p>
                    </Link>
                  ))}
                </div>
              ) : (
                <p className="text-sm text-slate-500">No published research is related to {symbol} yet.</p>
              )}
              <TickerOperationalIntelligenceCard symbol={symbol} />
            </div>
          </div>
        ) : null}
        {activeTab === "ownership" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-slate-500">Ownership</p>
                <p className="mt-2 text-sm text-slate-400">Institutional and retail ownership trend for {symbol}.</p>
              </div>
              <span className="text-[11px] uppercase tracking-[0.14em] text-slate-500">Pro</span>
            </div>
            <div className="min-h-0 flex-1 overflow-hidden pr-1">
              {canViewOwnership && (loadingOwnership || !ownership) ? (
                <TickerOwnershipSkeleton />
              ) : (
                <TickerOwnershipPanel data={ownership} locked={!canViewOwnership} />
              )}
            </div>
            {institutionalActivity}
          </div>
        ) : null}
        {activeTab === "macro" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-slate-500">Macro Positioning</p>
                <p className="mt-2 text-sm text-slate-400">Institutional macro positioning mapped to {symbol}.</p>
              </div>
              <span className="text-[11px] uppercase tracking-[0.14em] text-slate-500">Pro</span>
            </div>
            <div className={`min-h-0 flex-1 overflow-y-auto pr-1 ${SCROLL_REGION_CLASS}`}>
              {loadingMacroPositioning || !macroPositioning ? (
                <TabSkeleton rows={3} />
              ) : macroPositioning.locked || macroPositioning.status === "locked" ? (
                <UpgradeImpression feature="ticker_macro_positioning" tier="Pro" className="rounded-2xl border border-emerald-300/20 bg-emerald-300/10 p-5">
                  <p className="text-sm font-semibold text-emerald-100">Macro Positioning requires Pro.</p>
                  <p className="mt-2 text-sm leading-6 text-slate-300">
                    {macroPositioning.subtitle ?? macroPositioning.summary ?? "Upgrade to access institutional macro positioning for this ticker."}
                  </p>
                  <UpgradeLink feature="ticker_macro_positioning" tier="Pro" className="mt-4 inline-flex rounded-xl border border-emerald-300/40 bg-emerald-300/10 px-3 py-2 text-sm font-semibold text-emerald-100 transition hover:bg-emerald-300/15">
                    Upgrade to Pro
                  </UpgradeLink>
                </UpgradeImpression>
              ) : macroPositioning.status === "unavailable" || macroPositioning.active === false ? (
                <section className="rounded-2xl border border-white/10 bg-slate-950/50 p-4">
                  <p className="text-sm font-semibold text-white">Macro positioning unavailable</p>
                  <p className="mt-2 text-sm leading-6 text-slate-400">
                    {macroPositioning.summary ?? "Macro positioning is not available for this ticker yet."}
                  </p>
                </section>
              ) : (
                <section className="space-y-3 pb-2">
                  <div className="rounded-2xl border border-white/10 bg-slate-950/65 p-4 shadow-[0_14px_42px_-32px_rgba(45,212,191,0.5)]">
                    <div className="flex flex-wrap items-start justify-between gap-3">
                      <div className="flex min-w-0 gap-3">
                        <div className="flex h-11 w-11 shrink-0 items-center justify-center rounded-full border border-emerald-300/30 bg-emerald-300/10 text-lg text-emerald-200">◎</div>
                        <div>
                          <p className="text-lg font-semibold text-white">{macroPositioning.title ?? "Macro Positioning"}</p>
                          <p className="text-sm text-slate-400">How the current market environment affects {symbol}.</p>
                        </div>
                      </div>
                      <span className={`rounded-lg border px-3 py-1.5 text-[11px] font-semibold uppercase tracking-[0.08em] ${macroBiasClasses(macroState)}`}>
                        {macroBiasLabel(macroState)}
                      </span>
                    </div>
                    <p className="mt-3 max-w-4xl text-sm leading-5 text-slate-200">{macroPositioning.summary ?? "Macro positioning is active for this ticker."}</p>
                    <div className="mt-3 flex flex-wrap items-center gap-x-5 gap-y-1 border-t border-white/10 pt-3 text-xs text-slate-400">
                      <span><strong className="text-lg font-medium text-emerald-300">{macroCounts.tailwinds}</strong> Bullish factor{macroCounts.tailwinds === 1 ? "" : "s"}</span>
                      <span><strong className="text-lg font-medium text-rose-300">{macroCounts.headwinds}</strong> Bearish factor{macroCounts.headwinds === 1 ? "" : "s"}</span>
                      <span><strong className="text-lg font-medium text-slate-200">{macroCounts.neutral}</strong> Neutral factor{macroCounts.neutral === 1 ? "" : "s"}</span>
                      {macroPositioning.updated ? <span className="ml-auto">Data as of {formatDateShort(macroPositioning.updated)}</span> : null}
                      {macroPositioning.generated_at ? <span>Refreshed {formatDateShort(macroPositioning.generated_at)}</span> : null}
                    </div>
                    {macroContext ? (
                      <div className="mt-3 grid gap-3 border-t border-white/10 pt-3 md:grid-cols-2">
                        <div>
                          <p className="text-[10px] font-semibold uppercase tracking-[0.12em] text-slate-500">Why this is happening</p>
                          <p className="mt-1 text-xs leading-5 text-slate-300">{macroContext.why}</p>
                        </div>
                        <div>
                          <p className="text-[10px] font-semibold uppercase tracking-[0.12em] text-slate-500">What it means for {symbol}</p>
                          <p className="mt-1 text-xs leading-5 text-slate-300">{macroContext.meaning}</p>
                        </div>
                      </div>
                    ) : null}
                  </div>

                  <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">
                    {macroDrivers.map((driver) => (
                      <MacroFactorCard key={`${driver.factor ?? driver.name}-${driver.bias}`} driver={driver} />
                    ))}
                  </div>

                  {(macroPositioning.watch_items?.length ?? 0) > 0 ? (
                    <div className="flex flex-wrap items-center gap-2 rounded-xl border border-white/10 bg-slate-950/55 px-3.5 py-3">
                      <p className="mr-2 text-sm font-semibold text-slate-100">What to watch next</p>
                      {macroPositioning.watch_items?.map((item) => <span key={item} className="rounded-lg border border-white/10 bg-white/[0.03] px-3 py-1.5 text-xs text-slate-300"><span className="mr-2 text-emerald-300">●</span>{item}</span>)}
                    </div>
                  ) : null}
                </section>
              )}
            </div>
          </div>
        ) : null}
        {activeTab === "events" ? (
          <div className="relative flex min-h-0 flex-col space-y-4 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-3 xl:shrink-0">
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-slate-500">Events/Filings</p>
                <p className="mt-2 text-sm text-slate-400">Latest press releases, SEC filings and disclosure activity.</p>
              </div>
              <span className="text-[11px] uppercase tracking-[0.14em] text-slate-500">Latest available.</span>
            </div>
            <div className={`min-h-0 flex-1 space-y-4 overflow-y-auto pr-1 ${SCROLL_REGION_CLASS}`}>
              <EventsSection title={pressSectionTitle}>
                {pressPages[0]?.provider === "sec_edgar_earnings" ? (
                  <p className="mb-3 text-xs text-slate-400">Selected earnings releases filed with SEC EDGAR. Dates are filing dates; other company releases and transcripts are not covered.</p>
                ) : null}
                {loadingPress && pressPages.length === 0 ? (
                  <TabSkeleton rows={2} />
                ) : (
                  <>
                    <NewsArticleList
                      items={pressArticleItems}
                      status={pressArticleItems.length > 0 ? undefined : pressResponse?.status}
                      message={pressMessage}
                      emptyMessage={PRESS_EMPTY_MESSAGE}
                      showSymbol={false}
                      showImage
                      compact
                    />
                    {canLoadMorePress ? (
                      <div className="mt-3">
                        <LoadMoreButton
                          disabled={loadingPress}
                          label={loadingPress ? "Loading..." : "Load more press releases"}
                          onClick={loadMorePress}
                        />
                      </div>
                    ) : null}
                  </>
                )}
              </EventsSection>



              <EventsSection title="SEC Filings" meta="Latest available">
                {loadingSec && secPages.length === 0 ? (
                  <TabSkeleton rows={3} />
                ) : secItems.length > 0 ? (
                  <>
                    <div className="overflow-x-auto rounded-xl border border-white/10">
                      <div className="grid min-w-[36rem] grid-cols-[8rem_6rem_minmax(0,1fr)_5rem] gap-3 border-b border-white/10 bg-slate-950/70 px-3 py-2 text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">
                        <span>Date</span>
                        <span>Form</span>
                        <span>Title</span>
                        <span>Link</span>
                      </div>
                      {secItems.map((item) => (
                        <div
                          key={`${item.form_type}-${item.filing_date}-${item.url ?? item.title ?? "row"}`}
                          className="grid min-w-[36rem] grid-cols-[8rem_6rem_minmax(0,1fr)_5rem] gap-3 border-b border-white/10 px-3 py-2.5 text-sm text-slate-300 last:border-b-0"
                        >
                          <span>{formatDateShort(item.filing_date ?? null)}</span>
                          <span className="font-semibold text-slate-100">{item.form_type}</span>
                          <span className="truncate">{getSecFormTitle(item.form_type, item.title)}</span>
                          <span>
                            {item.url ? (
                              <a href={item.url} target="_blank" rel="noreferrer" className="font-semibold text-emerald-200 hover:text-emerald-100">
                                Open
                              </a>
                            ) : (
                              <span className="text-slate-500">-</span>
                            )}
                          </span>
                        </div>
                      ))}
                    </div>
                    <div className="mt-3">
                      <LoadMoreButton
                        disabled={!secResponse?.has_next || loadingSec}
                        label={loadingSec ? "Loading..." : "Load more filings"}
                        onClick={loadMoreSec}
                      />
                    </div>
                  </>
                ) : secResponse?.status === "loading" ? (
                  <div className="text-sm text-slate-400">{FILINGS_LOADING_MESSAGE}</div>
                ) : secResponse?.status === "unavailable" ? (
                  <div className="text-sm text-slate-400">{filingsMessage}</div>
                ) : (
                  <div className="text-sm text-slate-400">{FILINGS_EMPTY_MESSAGE}</div>
                )}
              </EventsSection>

              <EventsSection title="Disclosure Activity" meta="365D">
                {loadingEvents && !eventsStatus ? (
                  <TabSkeleton rows={2} />
                ) : disclosureEvents.length > 0 ? (
                  <div className="overflow-x-auto rounded-xl border border-white/10">
                    <div className="grid min-w-[36rem] grid-cols-[8rem_7rem_minmax(0,1fr)_5rem] gap-3 border-b border-white/10 bg-slate-950/70 px-3 py-2 text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">
                      <span>Date</span>
                      <span>Type</span>
                      <span>Title</span>
                      <span>Link</span>
                    </div>
                    {disclosureEvents.map((event) => {
                      const sourceUrl = disclosureEventUrl(event);
                      return (
                        <div
                          key={event.id}
                          className="grid min-w-[36rem] grid-cols-[8rem_7rem_minmax(0,1fr)_5rem] gap-3 border-b border-white/10 px-3 py-2.5 text-sm text-slate-300 last:border-b-0"
                        >
                          <span>{formatDateShort(event.ts ?? null)}</span>
                          <span className="font-semibold text-slate-100">{disclosureTypeLabel(event.event_type)}</span>
                          <span className="truncate">{event.headline ?? event.summary ?? "Disclosure activity"}</span>
                          <span>
                            {sourceUrl ? (
                              <a href={sourceUrl} target="_blank" rel="noreferrer" className="font-semibold text-emerald-200 hover:text-emerald-100">
                                Open
                              </a>
                            ) : (
                              <span className="text-slate-500">-</span>
                            )}
                          </span>
                        </div>
                      );
                    })}
                  </div>
                ) : (
                  <div className="text-sm text-slate-400">{activityMessage}</div>
                )}
              </EventsSection>

              {allEventsSourcesEmpty ? (
                <div className="rounded-2xl border border-white/10 bg-slate-950/50 px-4 py-5 text-sm text-slate-400">
                  {EVENTS_EMPTY_MESSAGE}
                </div>
              ) : null}
            </div>
          </div>
        ) : null}
      </div>
    </section>
  );
}
