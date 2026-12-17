# Recognition comparison

`RecognitionProbe` calls the monitor pipeline directly without starting Redis, Kafka,
or HTTP. It writes raw detections, the final monitor response, elapsed time, and a
sampled heap peak. Compile once against the candidate JAR, then run the same probe
in separate JVMs with the baseline and candidate JARs:

```sh
javac --release 11 -cp candidate.jar -d classes RecognitionProbe.java
java -Xmx3584m -cp classes:baseline.jar be.panako.http.RecognitionProbe recording.m4a baseline
java -Xmx3584m -cp classes:candidate.jar be.panako.http.RecognitionProbe recording.m4a candidate
python3 compare.py baseline candidate
```

Use the same audio bytes, config.properties, environment, JVM, CPU/memory limits,
and database for both runs. The probe imports Key environment overrides like the
production server. It does not consume messages or publish results. The existing
ClickHouse storage constructor executes `CREATE TABLE IF NOT EXISTS`; use an existing
test database or ensure the configured production tables already exist.

Raw output retains duplicate detections and all numeric recognition fields, excluding
temporary query paths. Results are sorted before aggregation to remove thread completion
order from the comparison. Response comparison ignores only elapsed time and match-list
order. Metadata is included, so edits to titles/URLs can also cause a difference.

A live database can change between runs. Exact equality is useful evidence for the
sample, not proof for every recording. Investigate differences and repeat against a
fixed database snapshot when needed. Sampled heap includes uncollected garbage and
can miss brief spikes; use it as a diagnostic, not a guaranteed memory bound. Inspect
logs for failed windows/database queries even when an older build returns success.
Keep production configuration, credentials, audio, and result artifacts outside Git.

## Refine source comparison

`RefineSourceProbe` compares the two refine sources on one recording and one set of
segments. It writes nothing to Redis or to the unmatched tables. `audio` cuts each
segment with ffmpeg and runs the monitor, like `REFINE_SOURCE=AUDIO`. `prints` extracts
the segment fingerprints the way Stage-1 stores gaps and scans them with the same windows,
like `REFINE_SOURCE=AUTO`. Use the refine window settings (`MONITOR_STEP_SIZE=30`,
`MONITOR_OVERLAP=10`) and the same catalog for both sources:

```sh
javac --release 11 -cp candidate.jar -d classes RefineSourceProbe.java
MONITOR_STEP_SIZE=30 MONITOR_OVERLAP=10 OLAF_STORAGE=CLICKHOUSE OLAF_CLICKHOUSE_URL=... \
  java -Xmx3584m --add-opens=java.base/java.nio=ALL-UNNAMED -cp classes:candidate.jar \
  be.panako.http.RefineSourceProbe recording.m4a "120-400,1500-1800" rec1
```

Each run writes `rec1.audio.json`, `rec1.prints.json` and `rec1.tsv`. Every TSV line is
one track: prefix, identifier, `both|audio_only|prints_only`, then start and end for each
source and the score for each source. The last stdout line gives track counts and timings.

## Recorded checks

- [2026-09-24: production baseline vs candidate](reports/2026-09-24.md)
- [2026-09-24: Redis pilot deployment and first check](reports/2026-09-24-pilot.md)
- [2026-09-25: 30-minute result and OOM recovery](reports/2026-09-25-pilot-30m.md)
- [2026-09-25: six-worker host rollout](reports/2026-09-25-host-rollout.md)
- [2026-09-25: unattended rollout and performance gates](reports/2026-09-25-overnight.md)
- [2026-09-25: input parsing and download integrity pilot](reports/2026-09-25-input-pilot.md)
- [2026-09-25: input-handling fleet rollout](reports/2026-09-25-input-rollout.md)

## Watcher error detection

`monitor_errors.py` distinguishes Java OOM errors from JVM option names printed
at startup. Run its regression tests from the repository root:

```sh
python3 -m unittest discover -s resources/scripts/quality -p 'test_*.py'
```
