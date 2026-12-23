import type { PublicResearchBriefCard, SeoEntitySnapshot } from "@/lib/api";
import type { TickerProfile } from "@/lib/types";

export function hasResolvedTickerProfile(profile: TickerProfile | null | undefined): boolean {
  return Boolean(profile?.ticker?.symbol)
    && !["loading", "unknown", "unresolved"].includes(String(profile?.ticker?.identity_status ?? "").toLowerCase());
}

// Only the existing public snapshot endpoint is used here. Never serialize an
// authenticated context bundle or infer values from empty activity arrays.
export function usablePublicTickerSnapshot(snapshot: SeoEntitySnapshot | null, symbol: string): boolean {
  return Boolean(snapshot?.indexable
    && snapshot.entity_type === "ticker"
    && snapshot.payload?.symbol === symbol
    && typeof snapshot.payload.company_name === "string"
    && snapshot.payload.company_name.trim()
    && !/^(unknown|unavailable|loading|company details loading|n\/a)$/i.test(snapshot.payload.company_name.trim())
    && snapshot.data_as_of
    && Number.isFinite(Date.parse(snapshot.data_as_of))
    && Array.isArray(snapshot.payload.sections)
    && snapshot.payload.sections.some(isPublicResearchSection));
}

export function isPublicResearchSection(section: { heading: string; body: string }) {
  return typeof section?.heading === "string" && Boolean(section.heading.trim())
    && section.heading.trim() !== "Research Read"
    && typeof section.body === "string" && Boolean(section.body.trim());
}

// Directories and sitemaps should advertise the same canonical public evidence.
export function listedTickerSnapshot(item: SeoEntitySnapshot) {
  return item.canonical_path === `/ticker/${item.entity_key}`
    && /^\/ticker\/[^/?#]+$/.test(item.canonical_path)
    && usablePublicTickerSnapshot(item, item.entity_key);
}

export function tickerSeoTitle(symbol: string, snapshotOnly = false): string {
  return snapshotOnly
    ? `${symbol} Public Stock Research Snapshot | Walnut`
    : `${symbol} Stock Analysis, Insider Trades & Congress Data | Walnut`;
}

export function tickerSeoDescription(symbol: string, companyName?: string | null, snapshotOnly = false): string {
  const name = companyName?.trim();
  const identity = name && name.toUpperCase() !== symbol.toUpperCase() ? `${name} (${symbol})` : symbol;
  const description = snapshotOnly
    ? `Live analysis is temporarily unavailable. Review dated public research for ${identity} from Walnut Markets.`
    : `Analyze ${identity} with fundamentals, technicals, insider activity, Congress trades, analyst data and institutional holdings on Walnut.`;
  return description.length <= 165 || identity === symbol
    ? description
    : tickerSeoDescription(symbol, null, snapshotOnly);
}

// Use the existing public card list. Do not fetch articles or expose gated content.
export function publicCompanyBriefs(cards: PublicResearchBriefCard[], symbol: string) {
  const byRoute = new Map<string, PublicResearchBriefCard>();
  for (const card of cards) {
    if (card.premium || card.requiredPlan || !card.title?.trim() || !/^\d{4}-\d{2}-\d{2}/.test(card.publishedAt)
        || !Number.isFinite(Date.parse(card.publishedAt))
        || !/^\/research\/[a-z0-9]+(?:-[a-z0-9]+)*$/.test(card.route)
        || card.route !== `/research/${card.slug}`
        || !card.tickers?.some(ticker => ticker.toUpperCase() === symbol)) continue;
    if (!byRoute.has(card.route)) byRoute.set(card.route, card);
  }
  return [...byRoute.values()].sort((a, b) => Date.parse(b.publishedAt) - Date.parse(a.publishedAt)).slice(0, 3);
}
