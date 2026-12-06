-- Prepared only. Explicit production schema approval and destination verification required.
-- New credit ledger tables only; no edits to existing subscriptions/accounts.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

CREATE TABLE research_credit_wallets (
	user_id VARCHAR(80) NOT NULL, 
	version INTEGER NOT NULL, 
	billing_hold BOOLEAN NOT NULL, 
	PRIMARY KEY (user_id)
);

CREATE TABLE research_credit_grants (
	source VARCHAR(180) NOT NULL, 
	user_id VARCHAR(80) NOT NULL, 
	kind VARCHAR(20) NOT NULL, 
	total INTEGER NOT NULL, 
	remaining INTEGER NOT NULL, 
	expires_at INTEGER, 
	PRIMARY KEY (source), 
	CHECK (remaining >= 0 AND remaining <= total AND total > 0)
);

CREATE INDEX ix_research_credit_grants_user_id ON research_credit_grants (user_id);

CREATE TABLE research_credit_jobs (
	job_id VARCHAR(180) NOT NULL, 
	user_id VARCHAR(80) NOT NULL, 
	credits INTEGER NOT NULL, 
	state VARCHAR(20) NOT NULL, 
	parent_job_id VARCHAR(180), 
	evidence_key VARCHAR(64), 
	question_hash VARCHAR(64), 
	allocations JSON NOT NULL, 
	PRIMARY KEY (job_id)
);

CREATE INDEX ix_research_credit_jobs_user_id ON research_credit_jobs (user_id);

CREATE TABLE research_credit_clarifications (
	parent_job_id VARCHAR(180) NOT NULL, 
	job_id VARCHAR(180) NOT NULL, 
	PRIMARY KEY (parent_job_id), 
	UNIQUE (job_id)
);

CREATE TABLE research_credit_orders (
	order_id VARCHAR(80) NOT NULL, 
	user_id VARCHAR(80) NOT NULL, 
	amount_cents INTEGER NOT NULL, 
	session_id VARCHAR(180), 
	payment_intent VARCHAR(180), 
	state VARCHAR(20) NOT NULL, 
	PRIMARY KEY (order_id), 
	UNIQUE (session_id), 
	UNIQUE (payment_intent)
);

CREATE INDEX ix_research_credit_orders_user_id ON research_credit_orders (user_id);

CREATE TABLE research_credit_holds (
	event_id VARCHAR(180) NOT NULL, 
	payment_intent VARCHAR(180) NOT NULL, 
	reason VARCHAR(60) NOT NULL, 
	PRIMARY KEY (event_id)
);

CREATE TABLE research_credit_payment_locks (
	payment_intent VARCHAR(180) NOT NULL, 
	version INTEGER NOT NULL, 
	PRIMARY KEY (payment_intent)
);

CREATE TABLE research_credit_subscriptions (
	subscription_id VARCHAR(180) NOT NULL, 
	user_id VARCHAR(80) NOT NULL, 
	customer_id VARCHAR(180) NOT NULL, 
	status VARCHAR(40) NOT NULL, 
	event_created INTEGER NOT NULL, 
	PRIMARY KEY (subscription_id)
);

CREATE INDEX ix_research_credit_subscriptions_user_id ON research_credit_subscriptions (user_id);

CREATE TABLE research_credit_subscription_coverage (
	invoice_id VARCHAR(180) NOT NULL, 
	subscription_id VARCHAR(180) NOT NULL, 
	user_id VARCHAR(80) NOT NULL, 
	tier VARCHAR(20) NOT NULL, 
	interval VARCHAR(10) NOT NULL, 
	period_start INTEGER NOT NULL, 
	period_end INTEGER NOT NULL, 
	PRIMARY KEY (invoice_id)
);

CREATE INDEX ix_research_credit_subscription_coverage_subscription_id ON research_credit_subscription_coverage (subscription_id);

CREATE INDEX ix_research_credit_subscription_coverage_user_id ON research_credit_subscription_coverage (user_id);
COMMIT;
