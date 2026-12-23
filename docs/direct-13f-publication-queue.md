# Resumable institutional first visits

This opt-in PostgreSQL path uses the existing SEC parser, peer preparation, publication decisions, canonical reconciliation and source locks. It is local only. No schedule, worker command, automatic table creation, provider requests or delivery paths are enabled.

## Transaction contract

Provision the separate `direct_13f_queue` table explicitly from `app.services.direct_13f_queue.queue_metadata` in the target schema. The table is outside automatic application metadata creation. Preserve it and every receipt on rollback.

Use a dedicated PostgreSQL session with the existing isolated worker transaction, permit, customer-effect, time and budget guards. The required `check(stage)` callback must return exactly true on fresh authorization. Bind the day's approved IDs and identifier originals before calling `enqueue`. Keep its returned plan digest in the supervisor's durable record outside the worker. A plan contains at most 5,000 ordered first visits. Reference mode, parser, source generation, publication boundary and original hashes are pinned.

Call `resume` with that digest, the same evidence and an explicit remaining per-invocation limit. Pass the existing pacing and progress callback as `after_commit`. The publisher prepares at most 200 targets at once and retains the normal byte bounds. It uses a single writer. It only bulk-loads a new, empty filing after merging duplicate positions. The writer checks permission on both sides of each COPY of at most 500 positions. The positions, publication receipt and queue checkpoint commit in one transaction. Any exception propagates. A waiting or held receipt counts as a completed first visit and keeps its original decision.

After failure, revoke the old permit, prove shutdown and reconcile the database independently. Run fresh health, cost, deadline, source, ownership and customer checks before any authorized continuation. The next invocation checks the committed prefix and receipt proofs before working on the suffix. A different source, changed or missing receipt, unrecognized first visit, gap or contested writer blocks advancement. A lost acknowledgement cannot cause a duplicate append. Retain previous plans for evidence if new sources require a replacement plan.

## Local verification

Use the existing disposable PostgreSQL 17 fixture in `tests/test_direct_13f_preparation_postgres.py`. Run `tests/test_direct_13f_queue.py` in that environment. Set `QUEUE_TEST_SIZE=5000` for the full load test. The default smoke test uses 20 targets. External requests and email delivery are disabled.

The December 22 local rehearsal processed 5,000 distinct synthetic filings across twelve quarters, committed 34,893 positions and verified zero writes on replay. Publication took 373.18 seconds, plus 7.48 seconds of fixture setup. The harness injected an interruption after the first COPY and a lost acknowledgement after commit 2,500. A separate lock refusal at 667 triggered a new local session after rollback and receipt verification. The fixture used small synthetic filings with periodic large filings, a local database and no production pacing. This timing cannot establish a production processing rate. A separate parity test compared 7,720 merged positions across all 16 business fields using a captured 34,064-row JPMorgan original.

Production requires separate approval for the additive table, release and processing window. Keep the previously deployed worker disabled for this path until live supervision, recovery, signed-in checks and release gates pass.

## Reducing database work per filing

The API, the temporary publication worker and PostgreSQL have separate Fly performance vCPUs. Scheduled refreshes share the API machine. Website requests, scheduled work and the worker still use the same PostgreSQL primary. Measure the primary separately. An extra publishing process would add another reader to that primary and contend for the same writer lock.

### Workflow

1. Retain the ordered, source-pinned manifest, original hashes and resumable queue. Keep a single writer. The isolated worker prepares the bounded page and its complete comparison data on temporary disk. The existing 100-filing, 100 MB production limits still apply.
2. Prepare and verify the full cohort with the existing row-version digest. For the first filing, check it again before projection and under the three existing SHARE locks before commit. Only the latter can establish a reusable baseline. No proof persists across a page or a restart.
3. When explicitly enabled, check the database change counter and catalog identities at both boundaries of each subsequent transaction. A changed token requires a full comparison against the original digest. Missing or disabled triggers, a changed cohort, an expired transaction identity, lock contention or a failed permit prevent commit. An uncommitted writer conflicts with the final NOWAIT locks. The worker cannot adopt an unlocked snapshot.
4. Keep the existing original-byte check, parser, identifier and historical date rules, position COPY, customer-effect checks and receipt verification. Commit each filing, receipt and queue checkpoint together. A failed transaction leaves no partial positions. Resume only after supervised reconciliation and fresh checks.

### Migration and removal

This is an opt-in local candidate. No DDL runs from the worker. Provisioning needs separate production approval. Use a transaction with the intended schema first on the search path, with all three ordinary, nonpartitioned source tables in that schema. The migration in `app.services.direct_13f_change_guard.provision` creates a bigint sequence with cache 1 and no cycling, one invoker-rights function and three AFTER STATEMENT triggers. They cover insert, update, delete and truncate, including unrelated feed changes on the same tables. A rollback can advance the sequence and cause a harmless full recheck.

Before committing the migration, confirm every source writer has sequence USAGE, schema access and function EXECUTE, the reader has sequence SELECT, and writers cannot reset the counter. Treat sequence resets, restores, failover, trigger changes and schema maintenance as requiring a stopped worker and a new manifest verification. Verify the trigger definitions and exercise each writer role on a restored copy first. Abort on permission or lock errors. No automatic privilege grants.

Enable only in an approved standalone worker with `WALNUT_13F_CHANGE_GUARD=1`. The default is the original full check. To roll back, stop and reconcile the worker, return to the previous image without the flag, and use `remove` in one transaction to drop only the three triggers, function and sequence. Retain sources, queue, receipts and published rows.

### Throughput target

For 5,000 in seven hours the overall average must stay below 5.04 seconds per filing. With 50 groups of 100, the existing 4,950 one-second yields and 50 thirty-second cooldowns take 6,450 seconds. The supervisor reserves 120 seconds of the seven hours outside its 25,080-second maximum worker window. This leaves at most 18,630 seconds for preparation, publication, health, start and stop work, or 3.726 seconds per filing. Actual downtime or additional queue segments reduce this allowance.

Measure a representative mixed-size group on a restored copy and then a supervised live group. Include the carry-over 59 rows, the 781-identifier filing, existing enrichment traffic, per-phase times and real committed receipts. Compare database CPU and I/O, worker CPU, two chart timings, NBIS, errors and duplicate or missing receipts. Maintain every existing stop. If the application alone saturates PostgreSQL, first reduce the competing read workload. A standby can offload suitable reads but cannot commit the queue. Increasing primary capacity would require a separate cost decision.

### Reproduce the PostgreSQL comparison

Use only the disposable local PostgreSQL 17 fixture with its existing loopback, database name and CI checks. Run `tests/test_direct_13f_queue.py::test_load` twice, first with `QUEUE_TEST_GUARD=full` and then with `QUEUE_TEST_GUARD=changes`. Set `QUEUE_TEST_SIZE=5000` and use distinct `QUEUE_TEST_REPORT` paths. On a dedicated disposable Linux cgroup v2 PostgreSQL container, `QUEUE_TEST_CGROUP=1` measures database-container CPU time from the start of publication through the last acknowledgement. Leave it unset elsewhere. Run sequentially. No host CPU counter, worker CPU or live rate is inferred from this measurement.

Compare the ordered digest of document ID, status and source hash, counts, positions, events, emails and zero replay writes. The test injects a lost permit during COPY and a lost acknowledgement halfway through. Only the disposable test retries lock refusal after rollback and a receipt count check. It uses up to 200 targets per page, small synthetic holdings with periodic larger filings and no overnight pacing. Run the isolated image contract tests for the actual entry point, including both settings of the worker flag.
