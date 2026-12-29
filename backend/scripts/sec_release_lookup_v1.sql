-- Operator-only PostgreSQL migration. Use a fresh autocommit session with
-- live pressure monitoring. Never execute as part of startup or a transaction.
SET lock_timeout = '1s';
SET statement_timeout = '30s';
SET maintenance_work_mem = '24MB';
SET max_parallel_maintenance_workers = 0;
SET max_parallel_workers_per_gather = 0;

-- Superset of the original LIKE. Its underscore matches one arbitrary
-- character. Leave the closing quote for the exact LIKE recheck so even
-- overlapping keys in malformed evidence are found. Never cast text to JSON.
CREATE FUNCTION public.walnut_sec_release_hashes_v1(body text) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT SET search_path = pg_catalog
AS $body$
    SELECT ARRAY(
        SELECT m[1] FROM regexp_matches(body, '"text.sha256": "([0-9a-f]{64})', 'g') AS m
    )
$body$;

CREATE INDEX CONCURRENTLY ix_walnut_sec_release_hashes_v1
    ON public.direct_feed_documents USING gin (public.walnut_sec_release_hashes_v1(parsed_json))
    WHERE feed = 'sec_earnings_release';

-- Roll back application first and drain sessions. Then in autocommit:
-- DROP INDEX CONCURRENTLY public.ix_walnut_sec_release_hashes_v1;
-- DROP FUNCTION public.walnut_sec_release_hashes_v1(text);
