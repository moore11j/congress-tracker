# Fixed 13F history for Q3 2026

This is an offline build. It reads nine [SEC quarterly archives](https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets) ending November 2024 through November 2026. The first quarter is the opening balance. The eight visible quarters end September 2026. No request to Walnut, a broker or a market data provider is required.

## Reproduce

Use Python 3.12 with assertions enabled. From this directory, run the following with a new local work directory. Supply the nine ZIP paths in chronological order in place of ZIP_PATHS. Copy the reviewed local refs.json into WORK. Its digest is recorded in proof.json. The source archives, security mappings, exclusions and individual manager records remain outside the application image.

```
python extract.py WORK/raw.db ZIP_PATHS
python invalid.py WORK/raw.db WORK/invalid.json ZIP_PATHS
python build.py WORK
python test_build.py
```

The source hashes, amendment counts and cohort digest go to proof.json. Compare input hashes with the qualified set before using an output. Never reuse a cache with different files. Validate the membership list and the price screens independently before updating the application file and its SHA. The HTML preview uses local copies of the previously observed profile rows. Installing this work would require separate approval.

## What is measured

- Full-report balances and the top ten are unchanged SEC summary-page observations across reporting managers. They include options and potential overlap and exclude supplemental additions. This is a separate population from the charts.
- For trend analysis one filing manager (CIK) must have a valid portfolio in all nine snapshots. Use the last unambiguous full report or restatement and only later sequential nonoverlapping additions. Exclude confidential omissions, missing reports, ambiguous sequences, held identities and mismatched counts or sums. Include positive SH entries without put or call flags. Combine rows within a manager by CUSIP before differencing. This definition includes funds and other share-denominated instruments. It does not represent just common stocks.
- Exclude malformed identifiers at manager level if they cannot be tied to a security. Remove invalid quantity/value pairs for that manager and security across the entire period. For a security with ten or more observations of at least 100 shares, screen each implied price against the median. Flag discrepancies above 20% where the larger of filed and peer-implied value is at least $50,000. Exclude a manager if at least half of tested positions fail in any period. Mask remaining flagged pairs everywhere. No price substitution.
- The attribution screen separately checks both dates. Large price moves require evidence of stable share units across continuing managers. At least 25 pairs of at least 100 shares on each date must have prices inside the 20% band. At least 10 and at least 10% must show exactly unchanged quantities. More than half must be within 10% of their prior shares. Hold the Vivmark merger transition regardless. An unidentified corporate action can still affect the results. This is a descriptive screen with hindsight, unsuitable for a point-in-time backtest.
- For a comparable holding, the share effect is the change in shares times the prior average reported unit value, rounded to cents. The remainder is the price effect. Entries and exits use the full current or previous value. Unallocated change contains the entire difference on withheld comparisons. Counts are manager-security pairs. Security rankings include both increases and reductions on comparable legs. Tickers are display labels only.
- The fixed sector reference uses the archived November 2026 S&P 500 membership classifications for identifiers that map unambiguously. The same reference is used for all dates. Every other dollar remains in Other or unclassified. This is not a reconstruction of historical index membership.

## Identifier checks

[State Street](https://www.ssga.com/us/en/intermediary/library-content/products/fund-docs/etfs/us/information-schedules/ap-notice/notice-to-aps-ticker-fund-name-and-benchmark-index-name-changes-10-31-25.pdf) changed SPLG to SPYM on October 31, 2025. [Vivmark](https://investors.vivmarkresidential.com/news-events/press-releases/detail/113/vivmark-residential-launches-as-one-of-the-countrys-leading-real-estate-companies) began using VMRK in August 2026. September SEC settlement records confirm both current symbols. The security identifier remains the join key.

## Isolation and rollback

Only an eligible verified report with matching SEC source digest gets the additional file. Scoring and published receipt data never consume this derived series. A missing or altered file suppresses the affected panels. Reverting the local application changes restores the previous read path with no database work.
