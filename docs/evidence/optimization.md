# Optimization evidence: 45 s vs 300 s batches

**What this answers:** did the five-minute window cut S3 objects and requests
without hurting freshness? The hypothesis is that file count scales with commits,
not rows, so fewer larger commits should reduce objects by roughly 6×.

**Status:** arm B (current) started **2026-12-03T18:40Z** at commit `f48e56e`,
with 7 symbols and no backfill. Run it for 24–48 h, take a snapshot, then run arm A
for the same length and compare.

## Variables

| Setting | A (baseline) | B (current) |
|---|---|---|
| `TICKSTREAM_BATCH_INTERVAL_S` | 45 | 300 |
| `TICKSTREAM_BATCH_MAX_ROWS` | 20000 | 50000 |
| `TICKSTREAM_TICKER_BATCH_INTERVAL_S` | 45 | 300 |
| `TICKSTREAM_TICKER_BATCH_MAX_ROWS` | 20000 | 20000 |
| `TICKSTREAM_METRICS_INTERVAL_S` | 45 | 900 |

Everything else stays fixed: 7 symbols, no backfill during the arm, the same git
SHA, and the same maintenance settings.

## Run one arm

1. Edit `.env` to the arm's values (the file is gitignored).
2. Recreate the writers so they read the new values:

   ```bash
   docker compose up -d --force-recreate --scale consumer=3 consumer ticker-consumer
   ```

3. Record the start time, the SHA, and the values:

   ```bash
   date -u +"%Y-%m-%dT%H:%M:%SZ"
   git rev-parse HEAD
   ```

4. Wait 24–48 h. Do not backfill, compact, or change symbols during the arm.
5. Take the snapshot:

   ```bash
   make evidence HOURS=24 FORMAT=markdown | tee /tmp/arm-b.md
   ```

6. Record the end time and repeat for arm A.

## Metrics

| Metric | A (45 s) | B (300 s) | Change |
|---|---:|---:|---|
| S3 objects, total | | | |
| `bronze/` objects | | | |
| `athena-results/` objects | | | |
| dbt elapsed (s) | | | |
| Ingest lag p95 (s) | | | |
| Queue lag p95 | | | |
| Duplicates (latest check) | | | |
| Cost Explorer, daily | | | |

`make evidence` reports every row except cost. Cost Explorer is daily and lags a
day; use the same service-level query for both arms.

## Caveats to state in the write-up

- Both arms run the **new code**: batch-scoped dedup, Arrow anti-join, aggregated
  metrics. The comparison isolates the cadence, not the scan rewrite. The rewrite's
  effect is argued from the code and the unit test, not this A/B.
- The rebuild and any backfill are not comparable to a steady-state arm. Start each
  arm after a quiet day.
- The object total includes Iceberg metadata (manifests, manifest lists, metadata
  JSON) as well as Parquet data. The ratio still holds because metadata also scales
  with commits.
- Queue lag depends on the symbol mix and broker health. Hold both arms to the same
  seven symbols and note any restart.
- The 50k row cap can fire before 300 s at ~200 events/s, so arm B's trade cadence
  is “300 s or 50k rows”, not exactly 300 s.
