# Institutional publication progress, December 1

The production inventory has 16,726 parsed filings: 16,644 have never reached the publisher, 77 are waiting, and five are held. Two newly qualified current filings have complete saved prior-quarter originals that have not been published. Preparation and acquisition completion therefore did not imply canonical publication completion.

Prepared publication now visits new filings in filing-date order, followed by the unchanged rotating retry selection. The legacy nonprepared path retains its existing acquisition-ID order. Batch sizes, target byte bounds, collector serialization, source controls and transaction locks remain unchanged.

Complete preparation still checks every source-bound cached payload. PostgreSQL then records a SHA-256 digest of the ordered document, selected source-revision and prepared-row physical versions before that preparation and verifies it afterward. Each writer checks those versions again while holding the existing shared table locks. Any change, including an edit without updating a saved hash, invalidates the cohort. The transaction-age bound prevents wraparound reuse. SQLite retains complete-byte checks. Parser-version inputs are unchanged, so this does not invalidate 16,726 saved parses.

These uses follow PostgreSQL's documented [row-version semantics](https://www.postgresql.org/docs/16/ddl-system-columns.html) and [SHA-256 binary function](https://www.postgresql.org/docs/16/functions-binarystring.html). Physical versions are invalidation tokens, never event or filing identities.

A manual maintenance command visits up to 100 never-published originals per run, within the existing 200-target and byte limits. It uses the same serialized data lane and has no calendar trigger or automatic retry. The ordinary hourly rotation is unchanged. The operator can drain first visits without spending half of every batch on holds whose evidence has not changed.

Tests cover prior-first publication when acquisition order is reversed, prepared publisher output, mutation of sources/preparations/metadata/membership, same-byte row updates, transaction age and absence of repeated payload reads. The initial PostgreSQL suite passes 205 tests; the capture suite exposed one test-only schema initialization issue, now corrected and its two affected cases pass. The manual queue contract has an additional focused test. Final exact-head CI and deployment remain pending.
