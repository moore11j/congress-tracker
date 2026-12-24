# Local qualification of the 13F transfer

This is a disconnected integration test of a proposed historical writer. It has no production connection argument. The destination guard requires the disposable shadow13f database and a private loopback namespace. No Fly API, app endpoint, provider or paid job is involved.

## Inputs and scope

Use the cached worker and PostgreSQL 17 images pinned in lab.py. Source artifacts stay local. The production model definitions, feed source control, reference resolver and feed receipt definitions were compared with local revision 39787cda. The projection and change guard come from the separate c789f37e worker. This does not establish a current production schema, eligibility or customer latency.

* The accepted prior manifest is pinned in qualified_inputs.py. The packet is from the archived 5,000-filing run and is never a live transfer ticket.
* The 389 candidates represent 672 missing equities and 468 distinct CUSIP and quarter combinations. Check both compressed and decompressed digests, source query and response, timestamps, instrument identity, exact saved decision and eligible legacy symbols. Preserve the November observation times. A later observation must never be treated as available on the SEC filing date.
* Rebuild an empty processor from the frozen holdings and all 16,675 verified parsed originals. Run the actual guarded publisher on the candidates and 1,765 prior accepted controls in their original relative order. Compare every field except permitted symbol additions and their proof. Existing filings, including empty shells, cannot enter this transfer.
* Bind the destination to the independently retained qualified.sha256 and previous manifest. Validate every original, the complete peer inventory, order, candidate membership, evidence, report and position hashes. Each transaction takes the ordinary feed writer lock, rechecks the source and current symbol candidates, rejects pre-existing holder-quarters, checks the source change token, bulk inserts positions under a savepoint, and commits the publication receipt and queue proof together. The original full peer list is restored in the receipt for compatibility.
* The receiving side uses the actual database models. The control uses the lab's default lookup indexes. The indexed run restores the normalized holder period lookups documented in the December 1 receipts, the partial event and activity indexes from December 20, and the December 19 covering lookup. It omits two lab-only filing indexes. No index is installed outside the disposable containers.
* The driver injects a concurrent writer, a changed revision, a wrong source, a conflicting quarter and two rollback points. After 100 commits a new session verifies all receipts and resumes. A second complete replay must have zero pending rows. Each filing and position is read back and checked. The indexed run also checks PostgreSQL counters for unrelated changes.
* The read workload polls three SQL queries every 100 ms on a second connection. Each run gets a 12-second baseline and a maximum of ten attempted first visits per second with one writer. A missing sample, failed query, locked session or invalid source stops the test. The queries cover a ticker, a holder and recent events. They do not exercise authenticated HTTP, scheduled enrichment or the complete production catalog. Both database containers use a one-CPU quota. Host contention can vary.

## Reproduction

Run from the worker checkout using Python 3.12 with the same local inputs and fresh output directories. Never overwrite an accepted result. These examples use an independent artifacts directory populated with the pinned input snapshots and prior packet.

```powershell
$lab = 'backend/isolated13f/offline'
$base = 'C:/path/to/independent-local-artifacts'
python -B "$lab/qualify.py" checks $base "$base/w1-qualified-checks23"
python -B "$lab/qualify.py" source $base "$base/w1-qualified-source23"
python -B "$lab/qualify.py" destination $base "$base/w1-qualified-dest23"
python -B "$lab/qualify.py" indexed $base "$base/w1-qualified-indexed23"
python -B "$lab/qualify.py" compact $base "$base/w1-qualified-compact23"
python -B "$lab/qualification_report.py" $base
```

The report also checks the December 23 receipt history and previous queue membership using four pinned local artifacts. These records are private. Never commit or execute a prior job ticket. No live access is involved.

A different packet root requires investigation. Never substitute an unreviewed digest. Keep raw SEC and reference files, report pages and output databases out of version control. The packet pin is a local integrity check. Production needs authenticated independent authorization binding the fresh source, references, source generation, queue ownership, complete target order and expiration.

## Shared peer evidence experiment

The third run uses the same indexes, writer and traffic probes. It adds two experimental local tables for a hash-checked peer set and a per-document link. One link, receipt, queue proof and holding projection commit atomically. During replay the standard queue checks the compact receipt. A separate audit rehydrates every original report and verifies its exact digest. A changed list must fail. The measured writer interval excludes the initial insertion of the two shared peer sets and the final readback in every variant.

This storage experiment is incompatible with readers that require the inline comparison list. In particular the ordinary 13F publisher compares evidence on repeat visits. Do not enable this format until all readers, queue recovery, backup restore, compatibility with older receipts and rollback have been reviewed and tested. The receipt format change and database migration both require production approval.

## Release boundary

Only local behavior is tested. A live trial requires explicit approval, fresh original and destination reconciliation including already queued documents, confirmed index and trigger parity, recovery verification, a storage and WAL budget, signed-in baselines and supervision with all existing safety stops. After any uncertain commit, reconcile durable receipts before any further attempt. No automatic deployment, retry, production SQL or provider acquisition is configured.
