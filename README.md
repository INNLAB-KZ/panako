# Ozen Panako

Acoustic fingerprinting system for radio monitoring. Identifies tracks playing in long audio recordings with precise start/end timestamps. Based on [Panako](https://github.com/JorenSix/Panako) by Joren Six / IPEM, Ghent University.

## Features

- **Radio monitoring** — identify all tracks in a radio recording with start/end times
- **BPM/pitch tolerance** — PANAKO strategy handles speed and pitch changes up to +/-20%
- **Scalable storage** — ClickHouse backend for catalogs up to 30M+ tracks
- **Async processing** — Kafka integration for batch store and monitor operations
- **REST API** — HTTP endpoints for store, query, monitor, delete
- **Waveform** — monitor response includes per-second peak amplitude
- **Boundary refinement** — automatic precision improvement for track start/end detection
- **False positive filtering** — configurable score and match percentage thresholds

## Quick Start

```bash
docker compose up
```

This starts:
- **Panako** API on `http://localhost:8344`
- **ClickHouse** on `localhost:8123`
- **Kafka** on `localhost:9092`

### Store a track

```bash
curl -X POST http://localhost:8344/api/v1/store -F "audio=@ISRC.mp3"
```

Or by URL:

```bash
curl -X POST http://localhost:8344/api/v1/store/url \
  -H "Content-Type: application/json" \
  -d '{"audio_url": "https://example.com/ISRC.mp3", "filename": "ISRC.mp3"}'
```

### Monitor a radio recording

```bash
curl -X POST http://localhost:8344/api/v1/monitor -F "audio=@radio_recording.mp3"
```

Response:

```json
{
  "status": "ok",
  "processing_time_ms": 15230,
  "unique_tracks_count": 17,
  "matches": [
    {
      "identifier": 1612789453,
      "isrc": "USRC17607839",
      "filename": "USRC17607839.mp3",
      "query_start_seconds": 60.0,
      "query_start_time": "00:01:00",
      "query_end_seconds": 255.4,
      "query_end_time": "00:04:15",
      "score": 4500,
      "match_percentage": 1.0,
      "window_hits": 9
    }
  ],
  "waveform": [0.125, 0.340, 0.892, ...]
}
```

### Query a fragment

```bash
curl -X POST http://localhost:8344/api/v1/query -F "audio=@fragment.mp3"
```

## Build

Requires Java 17 and ffmpeg.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
./gradlew shadowJar
```

Build Docker image:

```bash
./gradlew shadowJar
docker buildx build --platform linux/amd64,linux/arm64 -t innlabkz/ozen-panako:latest --push .
```

## Architecture

```
                          +-------------------+
  HTTP API (8344) ------->|                   |
                          |   Panako Server   |------> ClickHouse (fingerprints)
  Kafka consumer -------->|                   |
                          +-------------------+
                                |
                          ffmpeg (audio decode)
```

### Strategy: PANAKO (recommended)

Uses Gabor transform with pitch-invariant fingerprints. Handles BPM and speed differences between reference and radio versions up to +/-20%.

### Storage: ClickHouse

Columnar database with LZ4 compression (4-5x). Scales to 30M+ tracks. Supports concurrent reads and writes.

| Tracks | Disk | RAM needed |
|---|---|---|
| 100K | ~30 GB | 8 GB |
| 1M | ~300 GB | 32 GB |
| 10M | ~3 TB | 128 GB |
| 30M | ~8 TB | 256 GB+ |

### Kafka (optional)

Async store and monitor via topics. Enable with `KAFKA_ENABLED=TRUE`.

| Topic | Description |
|---|---|
| `panako-store-requests` | Store audio by URL (JSON) |
| `panako-store-results` | Store results |
| `panako.monitor.request` | Monitor audio by URL (JSON) — Stage 1 |
| `panako.monitor.response` | Monitor results — Stage 1 |
| `panako.monitor.refine.request` | Monitor audio by URL (JSON) — Stage 3 refine |
| `panako.monitor.refine.response` | Monitor results — Stage 3 refine |

#### Worker modes

A single `panako-api` binary runs in one of four worker modes, selected via
the `PANAKO_WORKER_MODE` env var:

| Mode | Topics consumed / produced | Consumer group |
|---|---|---|
| `stage1` *(default)* | `panako.monitor.request` → `panako.monitor.response` (+ store topics if `KAFKA_MODE=ALL\|STORE`) | `panako` (or `KAFKA_GROUP_ID`) |
| `refine` | `panako.monitor.refine.request` → `panako.monitor.refine.response` | `panako-worker-refine` |
| `both` | Both pools at once — one stage1 consumer + one refine consumer in the same JVM | `panako` **and** `panako-worker-refine` (one consumer each) |
| `device` | Redis Streams only. Recognizes box chunks on `panako.device.request` → `panako.device.response` and compares prints with known tracks on `panako.device.compare.request` → `panako.device.compare.response`. Both run without audio or storage writes. With OLAF on ClickHouse, the worker caches track metadata in memory for 5 minutes. See [API_README.md](API_README.md#post-apiv1comparefingerprints) | `panako-device-workers` |

Request/response JSON schemas are identical across modes — only the topic names
and consumer group differ. All three modes can coexist in the same cluster;
refine and stage1 consumers never compete because they use distinct consumer
groups and subscribe to different topics.

In `both` mode, `KAFKA_WORKER_THREADS` is applied per pool — setting it to `N`
spawns `N` stage1 workers **and** `N` refine workers in the same JVM.

Run a refine-only worker (example snippet):

```yaml
services:
  panako-refine-1:
    image: innlabkz/ozen-panako:latest
    environment:
      STRATEGY: OLAF
      OLAF_STORAGE: CLICKHOUSE
      OLAF_CLICKHOUSE_URL: "jdbc:ch://10.0.0.6:8123/default?user=default&password=${CLICKHOUSE_PASSWORD}"
      KAFKA_ENABLED: "TRUE"
      KAFKA_MODE: MONITOR
      KAFKA_BOOTSTRAP_SERVERS: "10.0.0.6:39092"
      PANAKO_WORKER_MODE: refine          # <-- picks refine topics + group
```

Run a combined worker that handles both Stage 1 and refine traffic:

```yaml
services:
  panako-both-1:
    image: innlabkz/ozen-panako:latest
    environment:
      # ... same Panako / ClickHouse / Kafka config as above ...
      PANAKO_WORKER_MODE: both            # <-- spawns stage1 + refine pools
```

Keep existing stage1 workers untouched (no env change needed — default is `stage1`).

See `docker-compose.worker.yml` for a full multi-instance example.

## Configuration

Via environment variables (Docker), CLI arguments, or config file.

| Parameter | Default | Description |
|---|---|---|
| `STRATEGY` | OLAF | `OLAF` or `PANAKO` |
| `PANAKO_STORAGE` | LMDB | `LMDB`, `CLICKHOUSE`, or `MEM` |
| `PANAKO_CLICKHOUSE_URL` | `jdbc:ch://localhost:8123/default` | ClickHouse connection |
| `KAFKA_ENABLED` | FALSE | Enable Kafka integration |
| `KAFKA_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka brokers |
| `REDIS_SHUTDOWN_WAIT_MS` | 8000 | Shared time in milliseconds for Redis workers to finish current tasks on SIGTERM. Set to 0 for immediate release. |
| `MONITOR_STEP_SIZE` | 30 | Monitor window size (seconds) |
| `MONITOR_OVERLAP` | 10 | Monitor window overlap (seconds) |
| `MATCH_MIN_SCORE` | 20 | Minimum score to accept a match |
| `MATCH_MIN_PERCENTAGE` | 0.5 | Minimum match percentage (0.0-1.0) |
| `AUDIO_CDN_HOST` | empty | Exact CDN hostname eligible for direct-origin routing; empty disables rewrite |
| `AUDIO_ORIGIN_BASE_URL` | empty | Object-storage base URL prepended to CDN paths; empty disables rewrite |
| `AUDIO_ORIGIN_FALLBACK_TO_CDN` | TRUE | Retry original CDN URL after origin download failure |

Redis monitor workers resolve matching CDN URLs immediately before download. For example,
`https://cdn-broadcast.ozenx.io/recordings/a.m4a` becomes
`https://hel1.your-objectstorage.com/broadcast/recordings/a.m4a`. Path and query are preserved,
while query parameters are omitted from logs. Failed origin downloads remove partial files and
fall back once to original CDN URL when fallback is enabled.

Redis workers execute fresh and reclaimed messages through the same serial dispatcher.
With multiple regular streams, the worker checks each in turn without `BLOCK` until it
finds a task, so an empty stream cannot delay work already queued on another stream.
If all are empty, the worker waits on each in turn for up to 250 ms at a time, with
a total wait budget of `REDIS_BLOCK_MS` (default 5000 ms).
Each worker owns at most one task at a time; reclaim does not create an extra processing
thread. A heartbeat refreshes the active message's pending-entry idle time every
`min(30 seconds, REDIS_CLAIM_IDLE_MS / 3)`. The Redis user needs
permission for `EVAL`, `XPENDING`, `XCLAIM`, and `XAUTOCLAIM`, in addition to the existing
stream commands. Connection pools allow at least three connections for processing,
result publication, and heartbeat.

On SIGTERM, Redis workers stop reading new messages and wait up to
`REDIS_SHUTDOWN_WAIT_MS` (default 8000 ms) to publish results and acknowledge current
messages. All workers in the JVM share this timeout. Once it expires, other consumers
in the group can immediately reclaim unfinished messages. The container's stop timeout
must exceed this wait (Docker defaults to 10 seconds). After a crash, heartbeats stop
and messages remain pending until their idle time reaches `REDIS_CLAIM_IDLE_MS`.

**Priority Stage 1 (opt-in).** With `PANAKO_PRIORITY_ENABLED=true` (default `false`), a
`stage1` worker that handles monitor (`KAFKA_MODE` `ALL` or `MONITOR`) creates the group on
`PANAKO_PRIORITY_REQUEST_STREAM` (default `panako.monitor.priority.request`, `XGROUP CREATE ... 0 MKSTREAM`)
and polls the priority stream once without `BLOCK` at the start of each dispatch cycle
(stale entries via `XAUTOCLAIM` first, then fresh). Entries have the same format as
`panako.monitor.request`; the response goes to `panako.monitor.response` and the ACK to the
priority stream. `BLOCK` applies only to the regular queue. Containers with the flag unset/false,
`refine` workers and `STORE`-only workers never touch the priority stream.

This limit is per Redis worker, not per JVM: `REDIS_WORKER_THREADS`, both worker modes,
Kafka consumers, and HTTP requests can add concurrent tasks. With one Redis worker,
`MONITOR_PARALLEL_WINDOWS=2` permits two window tasks for that worker. Delivery remains
at least once: process pauses, network outages, or a crash between result publication
and acknowledgment can still cause retries.

Window failures, cancellations, and timeouts invalidate the recording instead of returning
partial success. Redis refine segment failures also return an error. Fatal JVM errors leave
the input pending for recovery. Cancelled windows must exit before the worker starts another
recording; a window that ignores interruption blocks that worker and logs a warning every
30 seconds. Database hit objects are released incrementally during match conversion to
reduce peak live memory; this does not impose a hard bound on query result size.

See [API_README.md](API_README.md) for full API documentation and all configuration options.

## ClickHouse CLI

```bash
docker exec -it ozen-clickhouse clickhouse-client
```

```sql
SELECT count() FROM panako_metadata FINAL;
SELECT count() FROM panako_fingerprints;
SELECT table, formatReadableSize(total_bytes) FROM system.tables WHERE database = 'default';
```

## License

AGPL-3.0 (based on upstream Panako).

docker compose kill panako-api && docker compose up -d panako-api 
