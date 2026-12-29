import { campaignParamKeys } from "./lib/campaignAttribution";
import { NextResponse, type NextRequest } from "next/server";
import { isBioguideId, nameToSlug } from "./lib/memberSlug";
import { isApprovedSeoPilotPath } from "./lib/seoQuality";
import { departmentHref } from "./lib/departments";
import { missingTickerResponse, publicTickerReady, unavailableTickerResponse } from "./lib/publicTickerReadiness";

const authSessionCookieName = "ct_session";
const authHintCookieName = "ct_auth_hint";
const landingHeaderName = "x-walnut-public-landing";
const anonymousPublicRenderHeaderName = "x-walnut-anonymous-public-render";
const publicTickerEdgeCacheControl = "public, s-maxage=60, stale-while-revalidate=300";
const protectedPrefixes = ["/admin", "/account", "/backtesting", "/signal-mixer", "/watchlists", "/monitoring"];
const publicStaticPaths = new Set([
  "/retirement-calculator",
  "/options-calculator",
  "/landing",
  "/congress-trades",
  "/insider-trading-tracker",
  "/insider-trading-analysis-software",
  "/government-contracts",
  "/institutional-filings",
  "/institutional-activity-tracker",
  "/stock-confirmation-score",
  "/stock-research-app",
  "/stock-research-software",
  "/stock-analysis-tools",
  "/stock-analysis-platform",
  "/alternative-data-stock-analysis",
  "/compare",
]);
// These pages are part of the terminal experience. Keep the public marketing
// site focused on acquisition pages and send requests for app-owned content
// straight to the app host.
const appHostedPaths = new Set(["/about", "/pricing", "/terms", "/privacy", "/contact", "/editorial-policy"]);
const publicAccountPaths = new Set(["/account/verify-email", "/account/reactivate"]);
const API_BASE =
  process.env.NEXT_PUBLIC_API_BASE_URL ??
  process.env.NEXT_PUBLIC_API_BASE ??
  process.env.API_BASE_URL ??
  process.env.API_BASE ??
  "https://congress-tracker-api.fly.dev";
const canonicalMarketingHost = "walnutmarkets.com";
const canonicalMarketingHosts = new Set([canonicalMarketingHost]);
const legacyMarketingHosts = new Set(["walnut-intel.com", "www.walnut-intel.com", "www.walnutmarkets.com"]);
const publicLandingHosts = new Set([canonicalMarketingHost]);
const appHost = "app.walnutmarkets.com";
const legacyAppHosts = new Set(["app.walnut-intel.com"]);
const localDevHosts = new Set(["localhost", "127.0.0.1", "::1"]);
const terminalRouteFamilies = ["ticker", "insider", "member", "institution"] as const;
const robotsDisallowPaths = [
  "/api/",
  "/account",
  "/billing",
  "/settings",
  "/admin",
];
const noindexAppRoutePrefixes = [
  "/",
  "/login",
  "/reset-password",
  "/signals",
  "/screener",
  "/watchlists",
  "/monitoring",
  "/feed",
  "/walnut-public",
  "/account",
  "/billing",
  "/admin",
  "/backtesting", "/signal-mixer",
  "/search",
];

function routeFamily(pathname: string): string {
  const normalized = (pathname || "/").toLowerCase();
  const segment = normalized.split("/").filter(Boolean)[0] ?? "feed";
  if ((terminalRouteFamilies as readonly string[]).includes(segment)) return segment;
  if (segment === "signals" || segment === "screener") return segment;
  if (normalized === "/" || segment === "feed") return "feed";
  return segment || "unknown";
}

function isTerminalRoute(pathname: string): boolean {
  return (terminalRouteFamilies as readonly string[]).some((family) => pathname === `/${family}` || pathname.startsWith(`/${family}/`));
}

function isPublicTickerRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase();
  return normalized === "/ticker" || normalized.startsWith("/ticker/");
}

function isPublicMemberRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase().replace(/\/+$/, "");
  return /^\/member\/[^/]+$/.test(normalized);
}

function isPublicInsiderRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase().replace(/\/+$/, "");
  return /^\/insider\/[^/]+$/.test(normalized);
}

function isPublicInstitutionRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase().replace(/\/+$/, "");
  return /^\/institution\/[^/]+$/.test(normalized);
}

function isPublicSeoEntityRoute(pathname: string): boolean {
  return isPublicTickerRoute(pathname) || isPublicMemberRoute(pathname) || isPublicInsiderRoute(pathname) || isPublicInstitutionRoute(pathname);
}

function isApprovedTickerPilotPath(pathname: string): boolean {
  const normalized = (pathname || "/").replace(/\/+$/, "");
  return /^\/ticker\/[^/]+$/i.test(normalized) && isApprovedSeoPilotPath(normalized);
}

function isPublicMarketingAsset(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase();
  return normalized === "/sitemap.xml"
    || normalized === "/sitemap-research.xml"
    || normalized.startsWith("/og/")
    || normalized.startsWith("/ad-thumbnails/")
    || normalized === "/walnut-intel-logo-mark.png"
    || normalized === "/walnut-intel-logo-mark.svg"
    || normalized === "/apple-touch-icon.png";
}

function isPublicResearchRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase();
  return normalized === "/research" || normalized.startsWith("/research/");
}

function isPublicComparisonRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase();
  return normalized === "/compare" || normalized.startsWith("/compare/walnut-markets-vs-");
}

function isMarketingComparisonSlugRoute(pathname: string): boolean {
  return (pathname || "/").toLowerCase().startsWith("/compare/walnut-markets-vs-");
}

function isNoindexAppRoute(pathname: string): boolean {
  const normalized = (pathname || "/").toLowerCase();
  return noindexAppRoutePrefixes.some((prefix) => {
    if (prefix === "/") return normalized === "/";
    const exact = prefix.replace(/\/$/, "");
    return normalized === exact || normalized.startsWith(`${exact}/`);
  });
}

function hasNonCanonicalQueryState(search: string): boolean {
  if (!search) return false;
  const params = new URLSearchParams(search);
  for (const [key, value] of params.entries()) {
    if (!value) continue;
    if (key === "_gl" || key === "_ga" || key === "gclid" || key === "fbclid" || key === "msclkid") continue;
    if (key.startsWith("_ga_") || key.startsWith("utm_")) continue;
    return true;
  }
  return false;
}

function withNoindex(response: NextResponse): NextResponse {
  response.headers.set("x-robots-tag", "noindex, follow");
  return response;
}

function robotsTxtResponse(host: string): NextResponse {
  if (!isProductionSeoHost(host)) {
    return new NextResponse("User-agent: *\nDisallow: /\n", {
      headers: { "content-type": "text/plain; charset=utf-8", "x-robots-tag": "noindex, nofollow" },
    });
  }
  const disallow = robotsDisallowPaths.map((path) => `Disallow: ${path}`).join("\n");
  const sitemap = publicLandingHosts.has(host)
    ? "Sitemap: https://walnutmarkets.com/sitemap.xml\nSitemap: https://walnutmarkets.com/sitemap-research.xml"
    : host === appHost
      ? "Sitemap: https://app.walnutmarkets.com/sitemap-index.xml"
      : "";
  return new NextResponse(`User-agent: *\nAllow: /\n${disallow}\n${sitemap ? `\n${sitemap}\n` : ""}`, {
    status: 200,
    headers: {
      "cache-control": "public, max-age=300",
      "content-type": "text/plain; charset=utf-8",
    },
  });
}

function isPrefetchRequest(request: NextRequest): boolean {
  const headers = request.headers;
  return (
    headers.get("purpose")?.toLowerCase() === "prefetch" ||
    headers.get("sec-purpose")?.toLowerCase().includes("prefetch") === true ||
    headers.get("next-router-prefetch") === "1" ||
    headers.get("x-middleware-prefetch") === "1" ||
    headers.get("x-nextjs-data") === "1"
  );
}

function isBotUserAgent(userAgent: string): boolean {
  return /googlebot|google-inspectiontool|adsbot-google|bot|crawler|spider|slurp|duckduckbot|baiduspider|yandex|semrush|ahrefs|bytespider|gptbot|claudebot|anthropic|perplexity|facebookexternalhit|twitterbot|linkedinbot|discordbot|telegrambot|whatsapp|preview/i.test(userAgent);
}

function isInteractiveBrowserUserAgent(userAgent: string): boolean {
  const ua = userAgent.toLowerCase();
  if (!ua) return false;
  if (/googlebot|google-inspectiontool|adsbot-google|bot|crawler|spider|headless|preview|prerender|curl|wget|python|go-http|uptime|monitor/.test(ua)) return false;
  return /mozilla|chrome|safari|firefox|edg\//.test(ua);
}

function publicTickerEdgeCacheResponse(): NextResponse {
  const response = NextResponse.next();
  // This branch is only reached after the caller verified that no Walnut auth
  // cookie is present. It is therefore safe to share the full public ticker
  // shell at the edge without caching account, entitlement, or watchlist data.
  response.headers.set("cache-control", publicTickerEdgeCacheControl);
  response.headers.set("x-walnut-ticker-edge-cache", "public");
  return response;
}

function hasWalnutAuthCookie(request: NextRequest): boolean {
  return Boolean(request.cookies.get(authSessionCookieName)?.value) || request.cookies.get(authHintCookieName)?.value === "1";
}

function isAnonymousPublicPageRenderCandidate(request: NextRequest, host: string, pathname: string): boolean {
  if (host !== appHost || request.method !== "GET") return false;
  if (request.headers.get(anonymousPublicRenderHeaderName) === "1") return false;
  if (hasWalnutAuthCookie(request)) return false;
  if (request.headers.get("authorization")) return false;
  if (request.headers.get("x-ct-entitlement-tier")) return false;
  if (isPrefetchRequest(request)) return false;
  const userAgent = request.headers.get("user-agent") ?? "";
  const bot = isBotUserAgent(userAgent);
  const cacheControl = (request.headers.get("cache-control") ?? "").toLowerCase();
  const pragma = (request.headers.get("pragma") ?? "").toLowerCase();
  if (!bot && (cacheControl.includes("no-cache") || cacheControl.includes("no-store") || pragma.includes("no-cache"))) return false;
  const normalized = (pathname || "/").toLowerCase();
  const isScreenerPage = normalized === "/screener";
  if (!isScreenerPage) return false;
  const accept = (request.headers.get("accept") ?? "").toLowerCase();
  return !accept || accept.includes("text/html") || accept.includes("*/*");
}

function safeRefererPath(referer: string, request: NextRequest): string {
  if (!referer) return "";
  try {
    return new URL(referer, request.nextUrl).pathname;
  } catch {
    return "";
  }
}

function terminalShellResponse(pathname: string, host: string, reason: "bot" | "prefetch" | "inactive"): NextResponse {
  const family = routeFamily(pathname);
  const body = reason === "prefetch"
    ? null
    : `<!doctype html><html><head><meta name="robots" content="noindex,follow"><title>Walnut Market Terminal</title></head><body><main><h1>Walnut Market Terminal</h1><p>This app page is available to interactive users.</p></main></body></html>`;
  const response = new NextResponse(body, {
    status: reason === "prefetch" ? 204 : 200,
    headers: {
      "cache-control": "no-store",
      "x-robots-tag": "noindex, follow",
      "x-walnut-terminal-shell": reason,
    },
  });
  console.info(
    "terminal_ssr_bypass",
    JSON.stringify({
      path: pathname,
      host,
      family,
      reason,
    }),
  );
  return response;
}

async function resolveMemberCanonicalSlug(slug: string): Promise<string | null> {
  if (!isBioguideId(slug)) return null;

  try {
    const response = await fetch(`${API_BASE}/api/members/by-slug/${encodeURIComponent(slug)}?include_trades=0`, {
      headers: { accept: "application/json" },
      cache: "no-store",
    });
    if (!response.ok) return null;
    const data = await response.json();
    const name = typeof data?.member?.name === "string" ? data.member.name : "";
    const canonicalSlug = name ? nameToSlug(name) : "";
    return canonicalSlug && canonicalSlug !== slug ? canonicalSlug : null;
  } catch {
    return null;
  }
}

function anonymousPublicRenderPath(pathname: string): string | null {
  const normalized = (pathname || "/").toLowerCase();
  if (normalized === "/screener") return "/walnut-public/screener";
  return null;
}

function rewriteAnonymousPublicRender(request: NextRequest, pathname: string): NextResponse {
  const publicPath = anonymousPublicRenderPath(pathname);
  if (!publicPath) return NextResponse.next();
  const requestHeaders = new Headers(request.headers);
  requestHeaders.delete("cookie");
  requestHeaders.delete("authorization");
  requestHeaders.delete("x-ct-entitlement-tier");
  requestHeaders.set(anonymousPublicRenderHeaderName, "1");
  const rewriteUrl = request.nextUrl.clone();
  rewriteUrl.pathname = publicPath;
  const response = NextResponse.rewrite(rewriteUrl, {
    request: {
      headers: requestHeaders,
    },
  });
  response.headers.set("cache-control", "private, no-store");
  response.headers.set(anonymousPublicRenderHeaderName, "rewrite");
  return response;
}

function isProductionSeoHost(host: string): boolean {
  if (process.env.VERCEL_ENV && process.env.VERCEL_ENV !== "production") return false;
  return publicLandingHosts.has(host) || host === appHost;
}

export async function middleware(request: NextRequest) {
  const response = await routeRequest(request);
  const host = (request.headers.get("x-forwarded-host") ?? request.headers.get("host") ?? "").split(":")[0]?.toLowerCase();
  if (!isProductionSeoHost(host)) response.headers.set("x-robots-tag", "noindex, nofollow");
  return response;
}

async function routeRequest(request: NextRequest) {
  const { pathname, search } = request.nextUrl;
  const host = (request.headers.get("x-forwarded-host") ?? request.headers.get("host") ?? "").split(":")[0]?.toLowerCase();
  const requestHeaders = new Headers(request.headers);
  const userAgent = request.headers.get("user-agent") ?? "";
  const referer = request.headers.get("referer") ?? "";
  const hasBackendSession = Boolean(request.cookies.get(authSessionCookieName)?.value);
  const hasAuthHint = request.cookies.get(authHintCookieName)?.value === "1";
  const prefetch = isPrefetchRequest(request);
  const bot = isBotUserAgent(userAgent);
  const family = routeFamily(pathname);
  const shouldNoindex = host === appHost && (isNoindexAppRoute(pathname) || (!isPublicTickerRoute(pathname) && hasNonCanonicalQueryState(search)));
  const forwardedProto = request.headers.get("x-forwarded-proto")?.split(",")[0]?.trim().toLowerCase();
  const requestProto = forwardedProto || request.nextUrl.protocol.replace(/:$/, "");
  const isHttpCanonicalMarketingRequest = host === canonicalMarketingHost && requestProto === "http";

  // Preserve existing campaign bookmarks without carrying arbitrary query data.
  if ((pathname === "/reddit/stock-research" || pathname === "/reddit/stock-research/") &&
      (isProductionSeoHost(host) || legacyMarketingHosts.has(host) || legacyAppHosts.has(host))) {
    const home = new URL(`https://${canonicalMarketingHost}/`);
    for (const key of campaignParamKeys) {
      const value = request.nextUrl.searchParams.get(key);
      if (value) home.searchParams.set(key, value);
    }
    return NextResponse.redirect(home, 308);
  }

  // Retired generated research links should land directly on the working tab.
  const legacyTickerTab = pathname.match(/^\/ticker\/([A-Za-z0-9.^-]+)\/(earnings|financials)\/?$/i);
  if (legacyTickerTab && (isProductionSeoHost(host) || legacyMarketingHosts.has(host) || legacyAppHosts.has(host) || localDevHosts.has(host))) {
    const target = request.nextUrl.clone();
    if (!localDevHosts.has(host)) { target.protocol = "https:"; target.hostname = appHost; target.port = ""; }
    target.pathname = `/ticker/${legacyTickerTab[1].toUpperCase()}`;
    target.search = "";
    target.hash = "financials";
    return NextResponse.redirect(target, 308);
  }

  // FAQ has one marketing canonical. Keep its existing page shell while
  // sending www, app and legacy aliases directly to the preferred URL.
  if (pathname === "/faq" && (publicLandingHosts.has(host) || legacyMarketingHosts.has(host) || host === appHost || legacyAppHosts.has(host))) {
    if (host === canonicalMarketingHost && !isHttpCanonicalMarketingRequest) return NextResponse.next();
    const faqUrl = request.nextUrl.clone();
    faqUrl.protocol = "https:";
    faqUrl.hostname = canonicalMarketingHost;
    faqUrl.port = "";
    return NextResponse.redirect(faqUrl, 308);
  }

  if (pathname === "/market-intelligence-terminal") {
    const canonicalUrl = request.nextUrl.clone();
    canonicalUrl.protocol = "https:";
    canonicalUrl.hostname = canonicalMarketingHost;
    canonicalUrl.port = "";
    canonicalUrl.pathname = "/";
    canonicalUrl.search = "";
    return NextResponse.redirect(canonicalUrl, 308);
  }

  if ((publicLandingHosts.has(host) || legacyMarketingHosts.has(host)) && appHostedPaths.has(pathname)) {
    const appUrl = request.nextUrl.clone();
    appUrl.protocol = "https:";
    appUrl.hostname = appHost;
    appUrl.port = "";
    return NextResponse.redirect(appUrl, 308);
  }

  if (legacyMarketingHosts.has(host) || isHttpCanonicalMarketingRequest) {
    const canonicalUrl = request.nextUrl.clone();
    canonicalUrl.protocol = "https:";
    canonicalUrl.hostname = canonicalMarketingHost;
    canonicalUrl.port = "";
    return NextResponse.redirect(canonicalUrl, 301);
  }

  if (legacyAppHosts.has(host)) {
    const canonicalUrl = request.nextUrl.clone();
    canonicalUrl.protocol = "https:";
    canonicalUrl.hostname = appHost;
    canonicalUrl.port = "";
    return NextResponse.redirect(canonicalUrl, 301);
  }

  if (pathname === "/market-pressure" || pathname === "/market-pressure/") {
    return withNoindex(new NextResponse("The market map has been retired.", { status: 410 }));
  }

  if (pathname === "/robots.txt") {
    return robotsTxtResponse(host);
  }

  if (pathname === "/landing" && publicLandingHosts.has(host)) {
    const canonicalUrl = request.nextUrl.clone();
    canonicalUrl.pathname = "/";
    return NextResponse.redirect(canonicalUrl, 308);
  }

  // Public pages load live data through the shared API rewrite. Do not send
  // those background requests to the terminal host first: a cross-origin
  // redirect turns the response into a failed browser fetch and leaves public
  // views such as /research showing only their static fallback cards.
  if (pathname.startsWith("/api/")) {
    return NextResponse.next();
  }

  if (isAnonymousPublicPageRenderCandidate(request, host, pathname)) {
    const response = rewriteAnonymousPublicRender(request, pathname);
    return shouldNoindex ? withNoindex(response) : response;
  }

  if (isTerminalRoute(pathname)) {
    console.info(
      "terminal_page_request",
      JSON.stringify({
        path: pathname,
        host,
        family,
        referer: safeRefererPath(referer, request),
        user_agent: userAgent.slice(0, 180),
        bot,
        prefetch,
        authenticated: hasBackendSession || hasAuthHint,
      }),
    );
  }

  const isMarketingHost = publicLandingHosts.has(host) || localDevHosts.has(host);
  // The research archive stays public on walnutmarkets.com, but uses the
  // Market Terminal shell so its navigation matches Insights. Individual
  // articles retain their article-specific public header.
  const isResearchArticle = isPublicResearchRoute(pathname) && pathname !== "/research";
  const isMarketingStaticPage = (publicStaticPaths.has(pathname) || isResearchArticle || isPublicComparisonRoute(pathname)) && isMarketingHost;
  if (isMarketingStaticPage || publicAccountPaths.has(pathname)) {
    requestHeaders.set(landingHeaderName, "1");
    const response = NextResponse.next({
      request: {
        headers: requestHeaders,
      },
    });
    return shouldNoindex ? withNoindex(response) : response;
  }

  if (pathname === "/" && publicLandingHosts.has(host)) {
    requestHeaders.set(landingHeaderName, "1");
    const landingUrl = request.nextUrl.clone();
    landingUrl.pathname = "/landing";
    return NextResponse.rewrite(landingUrl, {
      request: {
        headers: requestHeaders,
      },
    });
  }

  if (canonicalMarketingHosts.has(host) && isPublicMarketingAsset(pathname)) {
    return NextResponse.next();
  }

  if (canonicalMarketingHosts.has(host) && isPublicTickerRoute(pathname)) {
    const appUrl = request.nextUrl.clone();
    appUrl.protocol = "https:";
    appUrl.hostname = appHost;
    appUrl.port = "";
    return NextResponse.redirect(appUrl, 301);
  }

  if (host === appHost && (pathname || "/").toLowerCase() === "/compare") {
    const appCompareUrl = request.nextUrl.clone();
    appCompareUrl.pathname = "/compare/_/_";
    return NextResponse.redirect(appCompareUrl, 307);
  }

  if (host === appHost && isPublicResearchRoute(pathname)) {
    const marketingUrl = request.nextUrl.clone();
    marketingUrl.protocol = "https:";
    marketingUrl.hostname = canonicalMarketingHost;
    marketingUrl.port = "";
    return NextResponse.redirect(marketingUrl, 301);
  }

  if (pathname === "/top-stocks") {
    const leaderboardsUrl = request.nextUrl.clone();
    leaderboardsUrl.protocol = localDevHosts.has(host) ? request.nextUrl.protocol : "https:";
    leaderboardsUrl.hostname = localDevHosts.has(host) ? host : appHost;
    leaderboardsUrl.port = localDevHosts.has(host) ? request.nextUrl.port : "";
    leaderboardsUrl.pathname = "/leaderboards";
    leaderboardsUrl.hash = "top-stocks";
    return NextResponse.redirect(leaderboardsUrl, 301);
  }

  if (host === appHost && isMarketingComparisonSlugRoute(pathname)) {
    const marketingUrl = request.nextUrl.clone();
    marketingUrl.protocol = "https:";
    marketingUrl.hostname = canonicalMarketingHost;
    marketingUrl.port = "";
    return NextResponse.redirect(marketingUrl, 307);
  }

  const departmentMatch = pathname.match(/^\/departments\/([A-Za-z0-9_-]+)\/?$/);
  if (host === appHost && departmentMatch) {
    const canonicalPath = departmentHref(departmentMatch[1]);
    if (canonicalPath && canonicalPath !== pathname) {
      const target = request.nextUrl.clone();
      target.pathname = canonicalPath;
      return NextResponse.redirect(target, 308);
    }
  }

  if (publicLandingHosts.has(host) && !publicStaticPaths.has(pathname) && !isPublicResearchRoute(pathname) && !isPublicComparisonRoute(pathname) && !publicAccountPaths.has(pathname)) {
    const appUrl = request.nextUrl.clone();
    appUrl.protocol = "https:";
    appUrl.host = appHost;
    return NextResponse.redirect(appUrl, 307);
  }

  // Crawlers need a truthful status before streaming. Interactive visitors must
  // reach the app so a cold public cache can recover through its client loaders.
  const tickerMatch = pathname.match(/^\/ticker\/([A-Za-z0-9.^_-]+)\/?$/);
  // Reserved placeholders are rejected by normalize_symbol before any
  // database lookup. Do not send them to either research reader.
  if (host === appHost && tickerMatch && /^(NONE|NULL|UNKNOWN|SYMBOL|NOTAVAILABLE)$/i.test(tickerMatch[1])) {
    const missing = missingTickerResponse("missing");
    return new NextResponse(missing.body, { status: missing.status, headers: missing.headers });
  }
  if (host === appHost && tickerMatch && !hasBackendSession && !hasAuthHint && !isInteractiveBrowserUserAgent(userAgent) && !prefetch) {
    const ready = await publicTickerReady(API_BASE, tickerMatch[1].toUpperCase(), request.nextUrl.searchParams);
    if (ready !== true) {
      const unavailable = ready === false ? unavailableTickerResponse() : missingTickerResponse(ready);
      return new NextResponse(unavailable.body, { status: unavailable.status, headers: unavailable.headers });
    }
  }

  if (
    host === appHost &&
    isPublicTickerRoute(pathname) &&
    !hasBackendSession &&
    !hasAuthHint &&
    !prefetch &&
    isInteractiveBrowserUserAgent(userAgent)
  ) {
    return publicTickerEdgeCacheResponse();
  }

  if (isTerminalRoute(pathname) && !isPublicSeoEntityRoute(pathname) && !hasBackendSession && !hasAuthHint && (prefetch || bot || !isInteractiveBrowserUserAgent(userAgent))) {
    return terminalShellResponse(pathname, host, prefetch ? "prefetch" : bot ? "bot" : "inactive");
  }

  const memberMatch = pathname.match(/^\/member\/([^/]+)\/?$/);
  if (memberMatch) {
    const slug = (memberMatch[1] ?? "").trim();
    const canonicalSlug = await resolveMemberCanonicalSlug(slug);
    if (canonicalSlug) {
      const redirectUrl = request.nextUrl.clone();
      redirectUrl.pathname = `/member/${canonicalSlug}`;
      const response = NextResponse.redirect(redirectUrl, 307);
      return shouldNoindex ? withNoindex(response) : response;
    }
  }

  const protectedRoute = protectedPrefixes.some((prefix) => pathname === prefix || pathname.startsWith(`${prefix}/`));
  if (!protectedRoute || hasBackendSession || hasAuthHint) {
    const response = NextResponse.next();
    return shouldNoindex ? withNoindex(response) : response;
  }

  const loginUrl = request.nextUrl.clone();
  loginUrl.pathname = "/login";
  loginUrl.search = "";
  loginUrl.searchParams.set("return_to", `${pathname}${search}`);
  const response = NextResponse.redirect(loginUrl);
  return shouldNoindex ? withNoindex(response) : response;
}

export const config = {
  matcher: [
    "/admin/:path*",
    "/account/:path*",
    "/screener",
    "/backtesting", "/signal-mixer",
    "/((?!_next/static|_next/image|favicon.ico|apple-icon.png|icon.png).*)",
  ],
};
