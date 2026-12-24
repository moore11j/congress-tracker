# Walnut 1.0 supervised transfer candidate

This branch has no launch command for the operator, signed ticket or standing spending authority. The worker still defaults to the original queue when neither transfer marker is present. A partial opt-in fails closed. The proposed transfer uses a new isolated worker image only. No API, frontend, pricing, email, provider or scheduler release is required.

## Exact scope

The release candidate pins the five historical documents 34226, 34230, 35263, 35279 and 35357 in that order. Their 216 positions include one archived mapping. The separate first-visit plan cannot take over any of the 105 prior claims, including the 40 pending. Its authenticated supervisor must deliver the separately reviewed packet and the matching manifest digest. A digest on its own does not grant permission.

The new packet is the result of a second projection with the 13 reviewed N-PORT originals. It differs from the earlier archive-only packet. The queue proof now includes all 13 original identifiers, their content hashes and URLs. The five economic records and the 216 position payloads were identical before and after the additional evidence. Verified reference observation time is retained. Never imply the mapping was available on the historical filing date.

## Reproduce without production access

Run from the repository root with the original private inputs documented in offline/TRANSFER.md, the two December 23 integration snapshots and the existing cached c789f37e worker and PostgreSQL 17 images. Use fresh output directories. Copy the 13 reviewed originals from the local institutional-overlay-nov29/identifiers archive to w1-canary23-input/identifiers under the evidence root. Keep the originals, packet and all output outside Git.

```powershell
$lab = 'backend/isolated13f/offline'
$files = 'C:/Development/Walnut/artifacts'
python -B "$lab/build_canary.py" $files "$files/w1-canary23-input/transfer.json"
python -B "$lab/test_integration.py" $files "$files/new-integration-trial"
```

The offline driver reconstructs a disconnected destination, projects the first five records inside a transaction it rolls back, then tests the integrated worker child functions under real pacing with a local permit. Its destination override exists only in the test process. The test does not create a Fly machine. Production code has no shadow database override. Run the normal isolated worker contracts and verify the packaged worker, transfer, receipt reader, common and packet file hashes before release.

## Prerequisites after separate approval

1. Run the existing isolated CI contracts, dependency audit and secret scan. Pin the released runtime digest. Verify rollback to the previous c789f37e worker, current API and web deployments and installed hashes. Leave the website unchanged.
2. Recheck backup completion and age, WAL delivery under five minutes, verified staging reserve, actual free space, WAL and backup activity. Require the existing recovery monitor and capacity calculation to pass. Do not overlap backup or enrichment jobs. No resize or new service.
3. Bind the new approved worker and current serving image in the independent supervisor. Do not reuse the December 19â€“23 tickets, deadlines, prior release constants or ordinary queue selection. Require the existing traffic, ownership, source, schedule and receipt controls. Capture current metadata, raw targets and all 13 staged identifier hashes. Revalidate canonical holdings, queue order, all old claims, source generation, parser compatibility, indexes and always-enabled change triggers. Any mismatch requires requalification.
4. Under separate schema approval, call transfer_receipts.provision once in a dedicated transaction on the confirmed public destination. This adds only direct_13f_peer_set and direct_13f_peer_receipt. Its 100 ms lock timeout and two-second statement timeout remain mandatory. Roll back on any error. Verify both empty tables, constraints, primary keys and foreign keys, and recheck the signed-in website after DDL.
5. Require the usual signed-in Feed, Outcomes, Institutions, Leaderboards and chart navigation checks and fresh five-minute preflight. Require all 26 monitor samples, six rounds of four endpoints, NBIS below five seconds and healthy authenticated traffic. Keep existing resource, monitoring, I/O, permission, source and effects limits. Refuse stale evidence or job overlap.
6. Only after an approved release and run, issue a new one-use trial ticket with the exact groups from production_input.json. Bind the approved release digest and file to the existing supervisor using offline/canary_plan.attach on both construction and admission verification. Confirm the exact Fly file transport and echoed configuration on the stopped machine before starting. It must have no services, scheduler, mounts, restart policy beyond no restart, or secrets other than DATABASE_URL. A failed transport closes the attempt. No fallback to the ordinary writer.
7. Bound to one writer, one group, five filings, 600 seconds including startup and no automatic continuation. Confirm the approved cost envelope including cleanup and current rate before creating anything. Retain independent witness, short-lived permits, elapsed-time, signed-in and public checks through teardown. Verify removal and lock release even on a timeout.

## Recovery and acceptance

Stop admission or revoke the short-lived permit on a safety failure. Preserve the journal and reconcile against the database after uncertain acknowledgement. Never start a second writer. Verify the exact committed prefix including original and metadata hashes, queue proofs, ordered peer evidence, canonical state and positions. A failed admission after queue creation can leave reserved rows. Preserve them for a separately approved recovery. Do not mark pending rows complete or issue another plan.

Require five exact receipts, five new filings and 216 positions, no new changes, activity, Feed events, alerts, email or provider calls, and no change to prior claims. Confirm receipt readback, authenticated checks and background health before declaring success. No larger group is authorized.

A binary rollback stops new transfers and restores the prior worker with ordinary mode only. Keep the dual reader available. If separately authorized, use transfer_receipts.restore_inline under exclusive writer control with the pinned plan, expected records and a fresh bounded maintenance permit. Validate every link, receipt digest and proof, then recheck queue replay and the full inline reader. Leave the empty additive tables in place. No production drop, destructive migration or reversal of published holdings is part of this procedure.

## December 24 follow-up for 100 historical filings

The five-filing pilot is closed at receipt 29041. Its 110 total queue claims include 40 open claims from earlier work. Do not reuse that pilot ticket. This candidate permits one exact continuation payload only after separate production approval. No new tables or API deployment are required.

- Use a disconnected PostgreSQL 17 shadow with the baseline and peer restore from the five-filing rehearsal. Mount the reviewed selection, previous packet and current claims under /scope as selected.json, previous.json and claims.json. Mount the worker directory read-only under /candidate. Keep the earlier inventory and peer evidence mounts. Run offline/scale_project.py and then offline/scale_verify.py in the same disposable database. Keep all inputs, payloads and reports outside source control.
- Check the version 2 hashes in transfer_wire.py, 100 ordered documents, 8,985 positions, and the existing 7,968-member peer group. Verify every source, reference, identifier, parser, hash, receipt and owner before admission. Recheck current health, backup age and WAL, traffic, signed-in use, installed images, triggers, indexes, scheduled job clearance and rate. Recompute offline/canary_plan.capacity from both writer-check.json and reversed.json. Keep every pilot safety condition. If a prerequisite changes, requalify.
- Bind the reviewed isolated image by digest. Use offline/canary_plan.attach_hundred with the worker directory on the module path when building and independently checking the stopped machine. Verify both file paths, sizes and byte hashes before start. Require one 100-document group, no pending or preparation work, a fresh independent permit and the existing change guard. The request must be under 1,000,000 bytes. The XZ file must match both pinned digests and limits. Do not attach a substitute packet or create the peer set on a mismatch.
- Require a new, single-use authorization. Allow at most 600 seconds, with cleanup reserved in the proposed US$0.012 ceiling. Check actual remaining time before creation and the existing 260-second admission reserve before starting a batch. Preserve monitor, lock, pacing, deadline, no-retry and cleanup behavior. Reconcile all committed records in order and any uncommitted reservations on every exit. Require all 110 earlier claims unchanged. Check all holdings, receipts and queue proofs, zero side effects, no worker or lock, and signed-in health before considering a larger window.
- Binary rollback returns to 6e2d5226 with new writes held. Preserve the five previous compact receipts. Only under separate authorization, convert new receipts to inline form five at a time with health and permit checks between pages. This preserves published holdings. Never replay the pilot, drop receipt tables or overwrite an unfinished plan.
