# Disconnected 13F processing lab

This directory is separate from the deployed worker entry point and Docker build. The benchmark never accepts a connection string. It uses the local Docker socket, pinned cached images, an empty PostgreSQL 17 data volume per database, private loopback, no published ports and no outbound network. Remove neither the isolation checks nor the image and input pins when reviewing a run. A fresh output folder is required.

## Run locally

From a checkout with the pinned worker image and PostgreSQL image already cached, use Python 3.12 or later. No host Python packages are needed. The archive command takes the three read-only files in the order shown. Keep both inputs and results out of Git.

```powershell
$lab = 'backend/isolated13f/offline/lab.py'
$files = 'C:/Development/Walnut/artifacts'
python -B $lab parity "$files/new-parity"
python -B $lab archive "$files/institutional-streaming-snapshot-nov23/verified-originals/originals.jsonl.gz" "$files/w1-weekend-metadata-1798070295.json" "$files/institutional-frozen-union-nov23/canonical-union.sqlite3" "$files/new-archive"
```

## Work and checks

* The seed verifies three pinned SHA-256 digests, restores only institutional filings and positions, checks every parsed original against its archived digest, and prepares the entire peer set. Historical candidates must match the saved queue by document ID, length and day. The first 5,000 matches retain their relative order. The queue is pinned to the October 7, 2026 historical cutoff. Skips are recorded in `plan.json`. No live source revision, canonical freshness or current production eligibility is inferred.
* The offline adapter reads every verified prepared parse once, checks row versions before and after, then reuses a frozen index by period and CUSIP. For the pinned unit check it excludes work only if the median cannot cross either threshold even after deleting one manager. Date and amendment rules match the original. Potential discrepancies go to the original Decimal check with all matching observations. Every receipt retains ordered cohort hashes. The index is process-local and subject to the 4 GiB container limit. This uses more memory than the production disk-backed implementation.
* The installed publisher performs each source check, position COPY, queue update and receipt in its original transaction with the change guard. A new session after 2,500 rechecks the queue. A completed replay must write nothing. Only a rolled-back PostgreSQL lock refusal with an unchanged receipt count can be retried locally, up to ten times. No external health monitor or production permission is simulated.
* The read-only export checks the queue again, independently recomputes the canonical filing, position and state hashes, and records all decisions in pages of up to 50 filings and 32 MiB uncompressed. The manifest is written last. A SHA-256 root detects accidental edits within this local experiment. It is not a signature or an independent production trust anchor.
* The processing database is removed before a fresh shadow database starts. The receiver validates all pages and copies only eligible historical filings and positions into inert tables with natural keys. Output rows retain no local filing or position IDs. The receiver verifies all rows on readback, rejects tampered or reordered pages, tests rollback and duplicate delivery, and cannot promote data to the website. Waiting, held and existing decisions remain only in the local packet. The receiver also excludes any projection that adopted an existing empty filing. The local output directory includes nonpublic evidence. Keep it private.
* The parity command checks 1,000 deterministic peer cases, the complete frozen 5,000-decision synthetic baseline including source hashes and total positions, and receiver fault injection. Archive mode compares a fixed sample of eligible real peer decisions to the stock evaluator. The local snapshot omits live reference services, unrelated canonical tables and customer data.

## Reading the result

`drain.json` contains timings inside the worker, both halves, receipt totals, checks and progress. `metrics.jsonl` contains host wall time including container orchestration and database cgroup CPU seconds for each stage. The clocks are independent. `manifest.json` and `shadow.json` reconcile projected and staged rows. Require a complete successful run and all receipts before interpreting throughput. The databases are disposable. An interrupted host run requires rebuilding from the pinned inputs. A queue restart inside the live sandbox can reuse its PostgreSQL receipts.

To check potential mapping coverage without resolving any symbols, run the optional local report. It compares all missing equity keys against the hash-pinned November 29 saved reference manifest. A key match does not establish that the reference agrees with other evidence or is approved for publication.

```powershell
python -B backend/isolated13f/offline/coverage.py "$files/new-archive" "$files/combined-reference-2953-sources-nov29/manifest.json"
python -B backend/isolated13f/offline/report.py "$files/new-archive" "$files/new-parity" "$files/combined-reference-2953-sources-nov29/manifest.json"
```

## Before any real transfer

This is a local rehearsal only. A separate reviewed integration would need a fresh consistent source export and canonical baseline, current reference data, independent source and generation checks at the destination, explicit conflict handling, idempotent production receipts, a bounded apply budget, rollback and signed-in verification. A local status of published means the disconnected publisher accepted the filing. There is no change to the production backlog or website.
