# Rehearsing a 13F transfer with existing queue owners

This lab handles only the frozen December 23 inputs and disconnected PostgreSQL 17. It has no live database parameters, production migration, permission to publish, worker launch, or paid provider connection. Keep local originals and evidence outside Git. Use the dedicated checkout with the historical API and worker commits present and the exact images already cached by `lab.py`.

## Scope and ownership

The first read-only census supplied 16,850 parsed document identities and 105 queue slots. The independent final census matched the source, image, indexes, triggers, owners and publication IDs. Its server-side check recomputed the 65 completed slot proofs from the receipt identifiers, original and metadata digests, generation, boundary, status and report digest. The archived replay includes the 105 slots as ownership records. It does not recreate those 65 prior publications.

The baseline checks all 16,675 archived originals locally against the recorded source and metadata hashes. The delta adds 175 verified originals. Both disconnected databases prepare all 16,850 records from bytes. Reconciliation covers the entire inventory even though only the March and June 2026 comparison groups affect the transfer. Any change to the peer inventory, target order, queue or source authority invalidates this packet.

Of 2,152 potential first visits, twelve still belong to the original queue. Keep them there, including their order and original source evidence. The remaining 2,140 receive a new ordered plan. A second owner arriving during admission must abort the write before the filing, positions, receipt or queue checkpoint can become visible. Recheck ownership under the writer lock on every visit. Never mark excluded claims complete. Resolve their five archived mapping candidates through their original plan's evidence policy.

## Reproduction

From the repository root, use a private input directory with the original archive, frozen SQLite union, saved reference responses, prior packet and the two census captures, canonical snapshot and delta named in `release_lab.py` and `production_report.py`. The original runs used the root project's ignored artifacts directory. Use fresh output directories. The production report expects the following names.

```powershell
$lab = 'backend/isolated13f/offline'
$files = 'C:/Development/Walnut/artifacts'
python -B "$lab/release_lab.py" refresh $files "$files/w1-prodqual-refresh"
python -B "$lab/release_lab.py" restore $files "$files/w1-prodqual-guarded"
python -B "$lab/release_lab.py" guard $files "$files/w1-prodqual-retire"
python -B "$lab/production_report.py" $files
```

The receiver checks a separately pinned refresh digest. A different digest requires independent review. Do not automatically accept a new digest or treat this local hash as production authorization. The historical API modules are extracted from 339ec304. The worker code comes from c789f37e. The guard regression loads only the first-visit listener function from the exact worker revision. It records requested waits and uses a simulated clock. It exercises 100 synthetic first visits, including failures after COPY and before commit. It also tests a two-receipt final conversion batch, quiet removal of both test tables and a full subsequent replay. The full guarded transfer uses the corrected outer-transaction receipt writer with the same listener, two sessions and the local ten-per-second benchmark cap. Its clock and sleep are test doubles. This is not the authorized production pace.

## Recovery and compatibility

The unchanged queue checks stored receipt bytes. The ordinary publishers verify canonical state and re-evaluate the current comparison inputs on explicit replay. They do not independently hydrate a missing historical peer list. Full evidence readers need the dual-format decoder, independent report hashes and a verified link to an ordered peer set. Missing links, changed groups and altered receipt bytes must fail. The shadow reader fetches only requested document IDs and their linked groups. Check both the full plan and a two-document mixed subset. The fallback retirement test assumes a database dedicated to this lab.

First stop new transfers and reconcile the durable queue. Keep the dual reader available. Under one writer and bounded locks, restore at most eight compact receipts per transaction. Verify the original claim and queue proof, recover the exact original report, replace the proof and remove its link in the same transaction. Resume from remaining links after an unknown commit outcome. Reconcile all original hashes and queue proofs before returning to an inline-only reader. Keep the published filings and positions. This is a receipt-format rollback, not an undo of a publication or a backup restore.

The first teardown hit a 100 ms lock timeout after conversion. An empty link table may safely remain. Validate recovery before any cleanup. Cleanup is optional and separate, and the test requires an open reader to defer it immediately. Only the disposable lab takes nonwaiting exclusive locks and drops its two test tables. Do not run that DDL on the website database. The earlier recovery exercise reconstructed the mixed fixture from verified inline reports. A two-second update timeout at the 497th conversion left 496 completed and 1,544 remaining. Reopening verified the queue and every logical receipt, then finished from the first unconverted link. No second filing insert was needed. The separate final guarded rehearsal starts with a fresh database.

## Production decision

Hold live transfer. Verify in a current isolated production copy, including all live reference and legacy identities, events, other publications and busy scheduled jobs. Require independently authorized fresh inputs, a plan-scoped reader and migration, current recovery and WAL headroom for conversion, signed-in latency and operational supervision. An idle website and fast local SQL probes cannot establish safety under production load. Require separate approval before changing production or spending.
