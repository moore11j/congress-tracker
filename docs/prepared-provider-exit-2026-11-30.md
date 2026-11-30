# Prepared financial reader for the FMP exit

November 30, 2026. The owner approved completing the FMP migration with clearly disclosed financial gaps, retaining current scoring rules and historical records. Separate financial-sector scoring and unsupported-source improvements are deferred. The owner also requested one meaningful validation rather than duplicate full passes.

The default-off prepared reader uses the existing SEC preparation version, freshness, issuer, currency and dependency checks, then the existing Finnhub combination policy. It does not request SEC filings again. Missing or unsupported financial fields remain absent; current financial panels explain that comparable metrics are unavailable. No FMP values fill these gaps.

Massive independently supplies current reference capitalization and adjusted daily price/volume evidence. Symbol and available SEC CIK must agree. Currency-sensitive ratios remain unavailable for non-USD financials, and existing financial fields are preserved. Market evidence can be reused for 24 hours; source observation times remain separate from market observation times.

`python -m app.jobs.warm_prepared_fundamentals --limit 10` fills only the separate `free_direct` cache, using at most 100 symbols per invocation. It does not select the provider, alter snapshots or send alerts. Public selection uses `FUNDAMENTALS_PROVIDER=free_direct` and `FUNDAMENTALS_PREPARED_READER_ENABLED=1` after warming. Existing provider-transition versioning handles monitoring rebaselines.

Fifteen focused local cases passed before the final disclosure copy change. Exact CI covers the final reader and existing financial/source regressions. Production warming, consumer acceptance and source selection remain pending at preparation. Institutional continuation preserves 3,425 completed filings, incorporates the twelve saved references, revisits only fifty affected completed filings, and omits the second full publication pass. It remains a separate running check on deployed application code.
