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
