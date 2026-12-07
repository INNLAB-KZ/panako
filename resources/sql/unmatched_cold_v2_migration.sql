-- One-off migration of olaf_unmatched_cold from the first schema (daily partitions,
-- 8192-row granules, plain String recording_id) to the one in unmatched_tables.sql.
-- Applied on ch01 on 2026-12-07. Workers keep running: they only see the table name.
--
-- 1. Create the new table under a temporary name (schema from unmatched_tables.sql,
--    table name olaf_unmatched_cold_g1024) and copy the rows:
INSERT INTO olaf_unmatched_cold_g1024 SELECT hash, recording_id, t_abs, created_at
FROM olaf_unmatched_cold SETTINGS insert_deduplicate = 0, max_threads = 8, max_insert_threads = 4;

-- 2. Swap atomically. olaf_unmatched_cold_g1024 now holds the old table, including
--    rows written after the copy.
EXCHANGE TABLES olaf_unmatched_cold AND olaf_unmatched_cold_g1024;

-- 3. Copy the recordings written between step 1 and step 2. Each recording is
--    written by one insert, so a recording id is either fully present or missing.
INSERT INTO olaf_unmatched_cold SELECT hash, recording_id, t_abs, created_at
FROM olaf_unmatched_cold_g1024
WHERE recording_id NOT IN (SELECT DISTINCT recording_id FROM olaf_unmatched_cold)
SETTINGS insert_deduplicate = 0;

-- 4. Compare row counts, keep the old table a few days, then drop it:
-- RENAME TABLE olaf_unmatched_cold_g1024 TO olaf_unmatched_cold_old;
-- DROP TABLE olaf_unmatched_cold_old;
