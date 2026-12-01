# Restore independent metrics in the prepared financial reader

The prepared reader selected November 30 requires a qualified SEC financial period before combining Finnhub metrics. The older direct reader also supports an identity-only SEC base when financial qualification fails. The prepared path omitted that fallback.

This change reuses the preparation's verified SEC company identity and company-source digest, checks its CIK against the current directory identity, and applies the existing independent-metrics combination policy. It admits no rejected SEC amount, reporting period, currency assumption, or debt estimate. Finnhub fields retain their own observation and period evidence. A missing company proof remains unavailable; altered company URL, CIK or digest format is rejected. Source freshness, reverse-acquisition holds and existing financial thresholds remain enforced.

Local validation: 23 prepared-reader tests pass. A single offline comparison captured 60 current public cache scopes; 35 had current, compatible inputs, 19 lacked an input and six were stale. The 35 comparisons add 90 metric fields and restore classifications for AB, BABA and DX. Existing populated metrics are unchanged. This is a bounded recovery measurement, not a universe-wide coverage claim. No provider requests, production writes, model calls or sends were made by the comparison.

Deployment remains pending. After release, refresh only eligible identity-qualified unavailable caches through the existing serialized worker. Preserve original financial and alert history and use ordinary provider-version rebaselining where applicable.

Evidence retained outside the release tree: `artifacts/independent-metric-candidates-dec1.json`, `artifacts/independent-metric-recovery-dec1.json`, and `artifacts/measure_independent_metric_recovery_dec1.py`.
