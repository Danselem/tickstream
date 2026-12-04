# Optimization evidence: 45 s vs 300 s batches

**What this answers:** did the five-minute window cut S3 write objects and requests
without hurting freshness? The hypothesis is that file count scales with commits,
not rows, so fewer and larger commits should reduce bronze writes by roughly 6×.

**Status:** clean arm **B** started **2026-12-04T22:06Z** with the host kept awake
(`caffeinate -dimsu`). Start snapshot: `docs/evidence/arm-B-start.json`, taken at
22:10Z. Arm B runs to **2026-12-05T22:06Z**; arm A then runs 24 h; B is restored
afterward.

The earlier 3 Dec window was not clean: the host slept, the scheduler was up only
~13 h, and the consumers restarted. Its numbers are context, not results.

## Scope (read this before the table)

The original **34.6k** figure was **bronze data files plus metrics**. It did not
count Iceberg metadata, dbt files, or Athena result files. A full-bucket count on
3 Dec — indicative only — showed how much that matters:

| Prefix | Objects | Parquet |
|---|---:|---:|
| `bronze/` | 7,167 | 3,150 |
| `dbt/` | 9,313 | 6,622 |
| `warehouse/` | 2,724 | 396 |
| `athena-results/` | 12,943 | 0 |
| **total** | **32,123** | |

So the comparison must be **like-for-like per prefix**. Bronze write objects fell;
the bucket as a whole is now dominated by dbt rewrites and Athena results. Do not
claim “85% fewer S3 objects” for the whole bucket.

## Variables

| Setting | A (baseline) | B (current) |
|---|---|---|
| `TICKSTREAM_BATCH_INTERVAL_S` | 45 | 300 |
| `TICKSTREAM_BATCH_MAX_ROWS` | 20000 | 50000 |
| `TICKSTREAM_TICKER_BATCH_INTERVAL_S` | 45 | 300 |
| `TICKSTREAM_TICKER_BATCH_MAX_ROWS` | 20000 | 20000 |
| `TICKSTREAM_METRICS_INTERVAL_S` | 45 | 900 |

Everything else stays fixed: 7 symbols, no backfill, the same pipeline image, the
same maintenance cadence, and the host kept awake.

## Run the arms

```bash
# Switch and restart the writers + scheduler (rewrites the five keys in .env)
make ab-arm ARM=B

# Start/end snapshots: JSON with per-prefix objects and Parquet counts
make ab-snapshot ARM=B PHASE=start
make ab-snapshot ARM=B PHASE=end

# Compare two snapshots
make ab-diff START=docs/evidence/arm-B-start.json END=docs/evidence/arm-B-end.json
```

`make ab-arm` preserves comments and unrelated `.env` keys. The scheduler is
recreated too, so the cycle count starts clean.

## Sequence and timing

| Step | When (UTC) | Command |
|---|---|---|
| Arm B start | 2026-12-04 22:06 | `make ab-arm ARM=B` |
| Arm B start snapshot | 2026-12-04 22:10 | `make ab-snapshot ARM=B PHASE=start` |
| Arm B end snapshot | 2026-12-05 22:10 | `make ab-snapshot ARM=B PHASE=end` |
| Arm A switch | 2026-12-05 22:15 | `make ab-arm ARM=A` |
| Arm A start snapshot | 2026-12-05 22:20 | `make ab-snapshot ARM=A PHASE=start` |
| Arm A end snapshot | 2026-12-06 22:20 | `make ab-snapshot ARM=A PHASE=end` |
| Restore B | 2026-12-06 22:25 | `make ab-arm ARM=B` |

Each delta is the end snapshot minus that arm's start snapshot, 24 hours apart.
The start snapshot is taken a few minutes after the switch, so the first dbt build
is partially inside the window; over ~140 builds the difference is under 1%.

Name the snapshots by arm and phase; the start snapshot for each arm is the
baseline for that arm's delta.

## Metrics

| Metric | A (45 s) | B (300 s) | Change |
|---|---:|---:|---|
| `bronze/` objects, delta | | | |
| `bronze/` Parquet, delta | | | |
| `dbt/` Parquet, delta | | | |
| `athena-results/` objects, delta | | | |
| `warehouse/` objects, delta | | | |
| Total objects, delta | | | |
| Total Parquet, delta | | | |
| dbt elapsed (s) | | | |
| Ingest lag p95 (s) | | | |
| Queue lag p95 | | | |
| Duplicates (latest check) | | | |
| Cost Explorer, daily | | | |

`make ab-diff` fills every object and Parquet row. dbt, lag, duplicates, and cost
come from the end-of-arm evidence snapshot and Cost Explorer.

## Caveats to state in the write-up

- Both arms run the **same code**: batch-scoped dedup, Arrow anti-join, aggregated
  metrics. The comparison isolates the cadence, not the scan rewrite.
- Iceberg metadata is a large share of bronze objects. A commit writes data files
  plus manifests, manifest lists, and metadata JSON; fewer commits cut both.
- dbt rewrites the incremental lookback windows on every build, and Athena writes
  result files per query. Those are the biggest object groups after the rebuild and
  are not affected by the bronze cadence.
- `OPTIMIZE`/`VACUUM` runs in both arms on the maintenance cadence and deletes old
  snapshots. Keep the cadence identical; note the runs in the results.
- A host sleep invalidates the arm. `caffeinate -dimsu` is running; keep the laptop
  on power and the lid open.
- The 50k row cap can fire before 300 s at ~200 events/s, so arm B is “300 s or
  50k rows”, not exactly 300 s.
- Cost Explorer is daily and lags; use the same service-level query for both arms.
