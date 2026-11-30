# Prepared financial share-class cache identity

November 30, 2026. The migration warmer completed ten batches but its universe still included BRK.B while the prepared reader returned BRK-B. SEC identity lookup deliberately normalizes explicit single-letter share classes; the product cache and callers use the requested normalized symbol. Reusing the SEC key as the output key left BRK.B pending on every batch and unavailable to exact-key readers.

Retain canonical SEC keys for preparation, directory and Finnhub verification. After combination, restore the requested normalized symbol before market enrichment and cache storage. This preserves the original source identity and uses the same key for market reuse and consumer lookup. No financial value or formula changes.

All eighteen focused tests pass. Three actual in-memory cache/consumer cases cover BRK.B, BRK/B and BRK-B with unchanged verified CIK and metrics. Final Linux CI and deployment remain pending. Existing completed financial warming is retained; the missing spelling will be filled by the ordinary next batch after deployment.
