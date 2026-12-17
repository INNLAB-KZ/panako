-- Proxy tables for workers that reach a replica but not the server with the unmatched
-- tables (production: 46.224.159.198 reaches replica 10.0.0.12, not ch01 at 10.0.1.2).
--
-- The proxies hold no data: every INSERT and SELECT goes to ch01 through remote(), and
-- insert_deduplication_token reaches ch01 too, so retried inserts are still skipped.
-- Point UNMATCHED_CLICKHOUSE_URL of those workers at the replica.
--
-- 1. On the replica, add config.d/unmatched-main.xml (mode 640, owner clickhouse); it is
--    loaded without a restart. Credentials are those of the server with the tables:
--
--    <clickhouse>
--        <named_collections>
--            <unmatched_main>
--                <addresses_expr>10.0.1.2:9000</addresses_expr>
--                <database>default</database>
--                <user>...</user>
--                <password>...</password>
--            </unmatched_main>
--        </named_collections>
--    </clickhouse>
--
-- 2. Then, on the replica (needs NAMED COLLECTION access for the user):

CREATE TABLE IF NOT EXISTS olaf_unmatched_hot AS remote(unmatched_main, table = 'olaf_unmatched_hot');

CREATE TABLE IF NOT EXISTS olaf_unmatched_cold AS remote(unmatched_main, table = 'olaf_unmatched_cold');

-- Check: both counts match ch01, and the remote host is ch01.
-- SELECT (SELECT count() FROM olaf_unmatched_hot), (SELECT count() FROM olaf_unmatched_cold),
--        (SELECT any(hostName()) FROM remote(unmatched_main, database = 'system', table = 'one'));
--
-- Roll back: DROP TABLE olaf_unmatched_hot; DROP TABLE olaf_unmatched_cold; remove the file.
