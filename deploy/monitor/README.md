# Monitor worker hosts

Every monitor worker host runs exactly one Compose project, `panako`, from
`/home/bekzat/panako/`:

- `docker-compose.yml`: this directory's file, identical on every host.
- `.env` (mode 600): per-host replica counts, CPU quotas, ClickHouse endpoint and
  secrets. Start from `.env.example`. Never commit a real `.env`.

Services:

| Service | Mode | Windows (step/overlap, fine) | Priority stream |
|---|---|---|---|
| `stage1-priority` | stage1 | 45/15, 15/5 | reads `panako.monitor.priority.request` first |
| `stage1` | stage1 | 45/15, 15/5 | never touches it |
| `refine` | refine | 30/10, 15/5 | n/a |

All services set `MONITOR_GAP_MIN_SECONDS=99999`, `MONITOR_REFINE_THRESHOLD=99999`,
two parallel windows, one Redis worker thread, a 3584 MiB heap and a 4608 MiB
container limit.

## Fleet layout (2026-12-02)

| Host | stage1-priority | stage1 | refine | ClickHouse |
|---|---:|---:|---:|---|
| 167.233.105.74 | 4 | | | Main 10.0.1.2 |
| 167.233.61.228 | 5 | | 1 | Main |
| 167.233.61.250 | 6 | | | Main |
| 157.180.26.0 | 5 | 1 | | Main |
| 167.233.52.194 | | 6 | | Main |
| 46.224.159.198 | | 3 | 1 | replica 10.0.0.12 (no route to 10.0.1.2) |
| 62.238.0.200 | | | 6 | Main |
| 167.233.62.118 | | | 6 | replica 10.0.0.10 |
| 167.233.105.218 | | | 4 | Main |
| 91.99.52.184 | | | 4 | Main |

Totals: 20 stage1-priority, 10 stage1, 22 refine, all on Redis 10.0.0.2.

## Unmatched fingerprints

Off by default. To enable on a host, add to its `.env`:

```bash
UNMATCHED_ENABLED=TRUE
UNMATCHED_CLICKHOUSE_URL=jdbc:ch://10.0.1.2:8123/default?user=...&password=...
REFINE_SOURCE=AUTO   # refine services only; AUDIO keeps the old behaviour
```

The tables exist only on ch01 (Main, `resources/sql/unmatched_tables.sql`), so the URL
points at 10.0.1.2, also on hosts whose `OLAF_CLICKHOUSE_URL` is a replica.

46.224.159.198 has no route to 10.0.1.2. Its URL points at replica 10.0.0.12, which has
proxy tables that forward every insert and read to ch01
(`resources/sql/unmatched_replica_proxy.sql`, set up 2026-12-05). Use the credentials of
10.0.0.12 for that URL.

The 2026-12-05 setup also added `users.d/query-log-size.xml` on ch01, 10.0.0.12 and
10.0.0.10 (`log_queries_min_type=QUERY_FINISH`, `log_queries_cut_to_length=2000`).
Before it, `query_log` on ch01 grew 70-175 GiB per day, because every catalog lookup logs
a 1000-hash `IN` list.

## Operations

```bash
cd /home/bekzat/panako
docker compose ps
docker compose logs -f stage1-priority
# change replica counts or the image in .env, then:
docker compose up -d
```

`docker compose up -d` recreates changed containers immediately, which interrupts the
task in progress (it is redelivered after `REDIS_CLAIM_IDLE_MS`). For a rollout
without interruption, drain the old consumers first so each finishes its current task.

Before pointing a host at a ClickHouse endpoint, check that the host can reach it:
`timeout 5 bash -c '</dev/tcp/10.0.1.2/8123'`.

The image repository `innlabkz/ozen-panako` is private and the worker hosts are not
logged in to Docker Hub; ship images with `docker save | ssh <host> docker load`.
