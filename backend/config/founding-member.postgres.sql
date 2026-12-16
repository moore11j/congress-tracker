-- Apply before setting FOUNDING_INSTALLED. Keep after closing enrollment.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE founding_member_claims (
    user_id INTEGER PRIMARY KEY,
    identity_hash VARCHAR(64) NOT NULL UNIQUE,
    customer VARCHAR UNIQUE,
    session VARCHAR UNIQUE,
    subscription VARCHAR UNIQUE,
    attempt VARCHAR NOT NULL,
    tier VARCHAR NOT NULL CHECK (tier IN ('premium', 'pro')),
    price VARCHAR NOT NULL,
    expires INTEGER NOT NULL,
    trial_start INTEGER,
    trial_end INTEGER,
    ended INTEGER,
    cancel_requested INTEGER
);
COMMIT;
