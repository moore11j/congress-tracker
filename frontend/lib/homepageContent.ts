/**
 * Canonical public-homepage positioning. The marketing route is rendered on
 * the server and hydrated in the browser, so its shared copy must originate
 * here rather than from a client-side replacement or crawler fallback.
 */
export const homepageContent = {
  hero: {
    eyebrow: "Stock Research & Analysis",
    title: "Know What You’re Buying.",
    hook: "Stop jumping between financial statements, charts and trading disclosures.",
    description:
      "Research stocks in one place and see where financials, price trends, insider trades and institutional holdings agree or conflict.",
  },
  metadata: {
    title: "Walnut Markets — Stock Research from SEC Filings, Insider Trades & 13F Holdings",
    description:
      "Research stocks in one place. Compare financials, price trends, insider trades and institutional holdings with Walnut Markets. Start exploring for free.",
    socialDescription:
      "Know what you’re buying. Research stocks in one place and see where financials, price trends and disclosed trading activity agree or conflict.",
  },
  differentiation: {
    description:
      "Most platforms give you one slice of the market. Walnut connects the data, ranks the opportunities, tracks the participants and strategies, and measures the outcome afterward, so every conclusion remains inspectable.",
  },
  confirmationScore: {
    description:
      "Walnut ranks stocks with a proprietary Confirmation Score built from fundamentals, technical analysis, disclosures and other available data. Inspect which sources support the ranking, which conflict, and when they last changed.",
    disclaimer:
      "It is not a probability of future returns, a guaranteed prediction, or a recommendation. Its purpose is to summarize the strength and alignment of available evidence.",
  },
  monitoring: {
    title: "Follow the stocks you care about.",
    description:
      "Save tickers to watchlists and get alerted when meaningful disclosures, news, press releases, institutional activity, or other monitored evidence changes.",
  },
  strategies: {
    title: "See how data-driven strategies performed historically.",
    description:
      "Explore strategies built from Walnut datasets, including Congress activity, insider activity, fundamentals, technical conditions, and multi-source confirmation. Historical and backtested results are research context, not forecasts.",
  },
  pricing: {
    title: "Start with the best ideas. Go deeper when you need to.",
  },
} as const;
