-- Only for an unused deployment with all new application instances removed.
BEGIN;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
LOCK TABLE watchlist_research_links IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM watchlist_research_links) THEN
   RAISE EXCEPTION 'Preserve delivery claims. Disable grouping in place.';
 END IF;
END $$;
DROP TABLE watchlist_research_links;
COMMIT;
