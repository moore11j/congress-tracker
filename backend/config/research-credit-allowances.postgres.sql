-- Explicit additive migration. Do not apply until reviewed release approval.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '10s';
CREATE TABLE research_credit_allowances (
 source VARCHAR(180) PRIMARY KEY,
 user_id VARCHAR(80) NOT NULL,
 tier VARCHAR(20) NOT NULL,
 kind VARCHAR(20) NOT NULL,
 authority VARCHAR(180) NOT NULL,
 period_start INTEGER NOT NULL,
 period_end INTEGER NOT NULL,
 credits INTEGER NOT NULL,
 created_at INTEGER NOT NULL,
 CHECK (credits >= 0 AND period_end > period_start)
);
CREATE INDEX ix_research_credit_allowances_user_id ON research_credit_allowances(user_id);
COMMIT;
