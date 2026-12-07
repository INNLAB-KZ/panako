-- Fingerprints of unrecognized parts of monitored recordings.
--
-- Apply once, by hand, on the ClickHouse server that UNMATCHED_CLICKHOUSE_URL points to
-- (production: ch01 on Main). Workers never create these tables, so a worker connected
-- to a replica cannot create a local copy by mistake. Plain MergeTree on purpose: the
-- tables are not replicated. If the database uses the Replicated engine, create a
-- separate Atomic database for them first.
--
-- t_abs is the absolute OLAF block index in the recording (OLAF_STEP_SIZE / OLAF_SAMPLE_RATE
-- seconds per block, 8 ms with the defaults).
--
-- non_replicated_deduplication_window lets a retried insert with the same
-- insert_deduplication_token be skipped, so at-least-once delivery cannot double rows.

-- Stage-1 writes every gap here; refine reads it by recording.
CREATE TABLE IF NOT EXISTS olaf_unmatched_hot (
    recording_id String,
    t_abs        Int32,
    hash         Int64,
    created_at   Date DEFAULT today()
) ENGINE = MergeTree
PARTITION BY created_at
ORDER BY (recording_id, t_abs)
TTL created_at + INTERVAL 3 DAY
SETTINGS non_replicated_deduplication_window = 10000;

-- Refine writes what it could not recognize either; new catalog tracks are matched against it.
-- Sorted by hash, so the recording id of neighbouring rows is random: LowCardinality
-- keeps it small (it was 80% of the table as plain String). Weekly partitions keep the
-- number of parts low, since every hash lookup reads one granule per part; TTL drops
-- whole weeks. 1024-row granules read 8x fewer rows per lookup than the default.
CREATE TABLE IF NOT EXISTS olaf_unmatched_cold (
    hash         Int64 CODEC(Delta, ZSTD(1)),
    recording_id LowCardinality(String),
    t_abs        Int32 CODEC(ZSTD(1)),
    created_at   Date DEFAULT today()
) ENGINE = MergeTree
PARTITION BY toMonday(created_at)
ORDER BY hash
TTL created_at + INTERVAL 90 DAY
SETTINGS index_granularity = 1024, ttl_only_drop_parts = 1, non_replicated_deduplication_window = 10000;

-- Backfill uploads the prints of one batch of new tracks here and searches cold for
-- all of them at once. Rows are only needed during the search; track_id = -1 marks
-- hashes too common in cold to use. Short TTL, not replicated.
CREATE TABLE IF NOT EXISTS olaf_backfill_batch (
    batch_id     String,
    track_id     Int64,
    hash         Int64,
    t1           Int32,
    created_at   Date DEFAULT today()
) ENGINE = MergeTree
PARTITION BY created_at
ORDER BY (batch_id, hash)
TTL created_at + INTERVAL 1 DAY;
