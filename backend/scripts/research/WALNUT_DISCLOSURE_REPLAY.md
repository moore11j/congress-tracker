# Offline disclosure replay

Run from this worktree using Python 3.12. Only the standard library is needed for the replay. No database or provider is contacted. Historical extracts remain private and are excluded from Git.

```powershell
python backend/scripts/research/walnut_disclosure_replay.py <frozen-research-directory> <dated-13f.json> <results.json>
```

The root holds the existing September 2026 exports from the SEC pilot, reserved sample, normalized insiders, disclosure archive, security classifications and price panels. The output contains hashes for every input. For this run the root was the parent checkout's frontend/test-results/confirmation-research. The local adapter artifacts/w1-lab25/filings.py writes dated.json from the archived holdings. The 13F input is a dictionary keyed by ticker, each value a list of pairs containing the ISO public filing date and +1 or −1 for an increase or reduction. Use one vote per continuing manager/security, the later of the two report publication dates, stable identifiers, and exclude estimated dates. Never use the date of the report period as the publication date.

## Interpretation

The weekly decision panel is a historical reconstruction. Simulate entry at the following session open and exit at close on session 20 or 60. Require at least $5 at the adjusted decision close, $5 million mean daily dollar volume over 60 sessions and finite recent volatility. Both price legs must use the same vendor and adjustment category. Missing outcomes never affect selection or control assignment. Use no filing on or after the decision day. Fundamental positives require positive quarterly return on assets and dated filing references. Exclude unknown profitability from both sides of that comparison.

Price strength requires positive 20-session momentum in the top fifth. For the baseline compare with weaker names on the same date. For additional signals compare within the price-strength group. Pair greedily without replacement within each test and date by log liquidity and volatility, adding prior momentum distance for incremental tests. Weight dates equally. Use a 20 basis point assumed round trip for the selected stocks versus SPY. Matched return gaps compare two long alternatives with the same assumed costs. They do not represent an investable long-short strategy.

Volume requires a five-day to 60-day volume ratio of at least 1.5. Insider purchases require distinct identified officers or directors, direct open-market common-stock purchases, an accession, no flagged trading plan and no matching purchase observed from that actor for 180 days. First sightings may be left-censored. The cluster requires two buyers within ten sessions. Congress stock purchases and positive institutional breadth use a 20-session window. Three-way agreement requires all three within the strong-price sample.

The early period ends before July 2025. The later period starts in July 2025. Discard cross-boundary outcomes. For sensitivity, take the first available entry then skip all windows overlapping its exit, and separately omit each ticker from the already formed pairs. Observations are correlated. There is no adjustment for multiple selection, delisting bias, point-in-time sector, market cap or trading impact. The historical files lack complete original ingestion timestamps. Repeat on untouched future dates before making any claim. Daily volume cannot establish order flow.
