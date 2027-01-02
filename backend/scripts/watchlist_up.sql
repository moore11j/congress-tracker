-- Apply once BEFORE the app version that knows about the new table.
BEGIN;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
CREATE TABLE watchlist_research_links (
 id serial PRIMARY KEY,
 delivery_id integer NOT NULL REFERENCES email_deliveries(id) ON DELETE CASCADE,
 member_hash text NOT NULL UNIQUE,
 token_hash text NOT NULL UNIQUE,
 symbol text NOT NULL,
 clicked_at timestamptz, click_checked_at timestamptz, landed_at timestamptz,
 returned_at timestamptz, researched_at timestamptz, panel text
);
CREATE INDEX ix_watchlist_research_links_delivery_id ON watchlist_research_links(delivery_id);
COMMIT;
