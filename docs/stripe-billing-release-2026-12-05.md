# Independent research-credit billing release

December 5, 2026 (America/Vancouver). Director approval covers the additive schema, billing-only deployment, dedicated webhook, unpaid Checkout permission probe and initialization dry run. Public checkout, subscriber initialization and real payment remain gated.

## Recovery assurance for this release

Production is a single Fly Postgres Flex/repmgr primary, PostgreSQL17.7, yyz, performance1CPU/2GiB and encrypted20GiB pg_data volume. There are zero replicas. This is self-managed Fly Postgres, not Fly Managed Postgres.

- Volume snapshots: automatic, five-day retention. Latest verified snapshot `vs_pO86byXBgJQwTeMJAkwqyMnl`, `2026-12-05T04:17:39Z` (December4 8:17:39PM Vancouver). Restore to a NEW PostgreSQL app using the original postgres-flex image and snapshot ID, never over live storage. [Supported procedure](https://fly.io/docs/postgres/managing/backup-and-restore/).
- WAL: archive_mode on, archive_timeout1min,73,145 archived segments at observation. Last successful upload `2026-12-06T00:57:47Z`; storage independently confirms that WAL object's existence. Last failure was December1. This proves ongoing archiving, not PITR readiness.
- Inventory cause: more than1,000 base-backup directories. Full Fly/Barman listing timed out; bounded direct S3 metadata reads completed in under one second. The12 newest checked records all report `FAILED`, `end_time=None`, and `failure uploading data ([Errno 28] No space left on device)`. Root/tmp currently have7.89GB free and data3.34GB free, so the exact filesystem exhausted during backup is not established. Do not delete data or enlarge cloud resources without a reviewed remedy. No same diagnostic loop is running.
- General PITR remains unverified because no usable recent base backup and complete recovery chain have been qualified. Fixing general backup capacity is a separate follow-up; it is not concealed by the release-specific backup.
- The Director approved one temporary LOCAL PostgreSQL17 restore ($0 cloud cost). A consistent read-only snapshot exported seven account/billing tables,76,681bytes, SHA256 `278c2e4c855a8d41bded8e336a55de1b28c9384fdabc9a945234ceca5df92df1`, at `2026-12-06T01:06:27.753855Z` (December5 5:06:27PM Vancouver).
- Windows DPAPI CurrentUser encryption stores the backup at `C:/Development/Walnut/artifacts/stripe-recovery-dec5/billing.dump.dpapi`; the plaintext never persists to the workstation filesystem. This recovery file requires this Windows user/machine and is not a general off-machine disaster backup.
- Restored PostgreSQL17.12 records exactly match:22accounts,93webhook receipts,34billing transactions,6plan prices,172plan limits,43feature gates,28app settings. The exact nine-table DDL preserves every restored record. Injected transaction failure leaves zero new tables and all prior records unchanged. Successful DDL produces nine tables with unchanged existing records.
- Local restore/compare took0.72s; total container verification4.06s. No port published, no network, no production credentials, no persistent volume. Container removed. Only the encrypted targeted backup and redacted receipt remain.

| Recovery method | Potential loss window | Recovery time |
| --- | --- | --- |
| Application rollback for this release | Zero database records: retain additive tables, revert application/config only | Estimated5-10min operationally; not a measured rollout rehearsal |
| Targeted seven-table backup | Changes after December5 5:06:27PM Vancouver; unrelated market/history tables are outside its scope | Measured0.72s local restore; allow5-15min for a scoped operational restoration/reconciliation, estimate only |
| Latest volume snapshot | Writes after December4 8:17:39PM Vancouver, about21hours at qualification | Provision/restore/verify estimated30-120min, unmeasured; temporary cloud restore requires approval |
| General PITR | Cannot establish an independently verified recoverable point | Unverified; do not claim one-minute RPO from archive_timeout alone |

This limited migration neither alters nor deletes existing tables or customer records. Transaction rollback, preserved original application image and a verified targeted backup provide sufficient assurance for the approved additive billing release. Whole-database disaster recovery remains a disclosed separate limitation.

## Exact release scope

Base current main `0c49a9b1646de5878f61004eaf5014f5e7570114`; branch `codex/stripe-billing-release-dec5`. No conversational UI, main-entry, dependency, provider, scheduler or resource changes. The existing account billing page remains; a public credit purchase UI is not part of this backend release.

Adds opt-in ledger/checkout/subscription-credit fulfillment, explicit live account/product/price/mode/database pins, separately gated public checkout, signature/account-bound webhooks, async payment handling and bounded reconciliation. Premium/Pro subscription IDs, prices, billing cycles, payment methods and feature entitlements are preserved.

Compatibility review added a narrow guard to the EXISTING subscription handler: Walnut credit payment-mode Checkouts are recorded as ignored rather than relinking a subscriber's customer ID. Dedicated credit fulfillment ignores subscription-mode Checkouts. The regression proves every existing account field remains identical after a credit event and its duplicate.

Production configuration comparison: all pre-existing environment values and processes match. `auto_stop_machines=false` versus tracked `off` is an equivalent serialization, not a service change. Added16 non-secret billing settings only, with fulfillment1/public checkout0 and explicit existing production database pins. Existing credentials stay separate; no secret is committed.

## Schema and validation

`backend/config/research-credits.postgres.sql` creates exactly nine new tables and indexes in one transaction. No ALTER/DROP/DELETE/UPDATE/INSERT/COPY or references to existing account tables. Lock timeout2s, statement timeout30s. If any target table exists unexpectedly, stop and reconcile; do not overwrite or use IF NOT EXISTS to mask drift.

Prior accepted122 synthetic cases plus the two new webhook-isolation tests and one initialization dry-run test pass locally. The exact DDL has been restored and transaction-tested on PostgreSQL17. CI now runs billing, PostgreSQL17 concurrency and the existing account/subscription regression suite. Final candidate CI/deployment receipts are appended after completion.

## Webhook and remaining gates

Created only new dedicated endpoint `we_1UjTxDK3NDC6TIQptAQsT2NG`, direct account `acct_1TLRIcK3NDC6TIQp`, version `2026-11-18.endive`, exact14events from `backend/config/research-credits.webhook.json`. It is DISABLED while the owner stages its signing secret. The existing destination `we_1TfXGMK3NDC6TIQpPg0P9Yv9` is unchanged. Runtime restricted key remains separate from legacy Stripe credentials.

After CI, apply exact approved schema, deploy under the existing scheduler reservation, verify installed hashes/config/catalogue and health, then enable only the new webhook. Verify an unpaid owned Checkout create/expire and actual signed expiration delivery. Do not create charges or artificial live grants. Initialization CLI has no apply option: source PostgreSQL is read-only; proposed grants and repeated-delivery proof use SQLite RAM and cached Stripe GETs only.

## Application rollback independent of restoration

Existing Fly release2145/image `registry.fly.io/congress-tracker-api@sha256:5f1591eb34fb4693fa742334369529ecb2c8722ba02f4e30d427a622a5c8c029` is still installed and verified by Fly image inventory. Its original configuration is retained locally in `artifacts/stripe-existing-fly-config-dec5.json`. The new schema does not change any columns/records consumed by that image.

Before any real credit payments, use the same guarded scheduler reservation to redeploy that immutable image with the original config, leave the nine additive tables intact, and disable only the new credit endpoint if necessary. Existing subscription webhook remains enabled. Never restore an older database merely to roll back this application release.

After real credit payments become possible, first disable checkout at both layers and keep qualified fulfillment plus the new legacy-webhook credit exclusion. Do not blindly revert to the old image while credit payments are in flight: that image predates the subscription-binding protection. Use a qualified forward fix or a rollback retaining that protection. No DROP ledger, invoice rewrite or subscription mutation is part of rollback.

## Controlled purchase and public activation

Final review must accept installed signed delivery/idempotency, restricted-key write permission, current-subscriber dry-run selection/holds and independent purchase/balance UI. Then prepare a separate owner-only $5USD/250credit purchase; show any applicable tax and let the owner approve and pay manually. Verify one grant, unchanged existing subscription and immediate balance confirmation. Subscriber initialization, refunds and public checkout each retain their explicit approval gates. This release does not deploy the unfinished Walnut2.0 application.
