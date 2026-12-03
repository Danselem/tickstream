# Service-level objectives

**In plain English:** an SLO is a number the pipeline promises to hit, plus the
place that number is measured. These are the promises this project makes. The
`make evidence` snapshot and the ops tables are how each one is checked.

## Objectives

| # | Promise | Target | Measured from |
|---|---|---|---|
| 1 | No duplicate trade keys | exactly 0 | `integrity_results` (latest check) |
| 2 | Ingest freshness, p95 | ≤ 600 s | `pipeline_metrics` (`collected_at − max_event_time`) |
| 3 | Consumer lag, p95 | ≤ 10,000 messages | `pipeline_metrics.lag_messages` |
| 4 | Gold freshness, p95 | ≤ 40 min | `gold_candles_1m` (`now − max(candle_start)`) |
| 5 | Scheduled GX pass rate | 100% over 24 h | `quality_results` |
| 6 | Replay duplicates | exactly 0 | `make integrity` after a replay test |
| 7 | Recovery after a killed consumer | ≤ 15 min to lag 0 | runbook timing |
| 8 | Cost guardrail | ≤ $20/month | AWS Budgets alert + Cost Explorer |

Target 2 is deliberately looser than the five-minute batch window: a batch can
flush a little after its window closes. Target 4 tracks the scheduler cadence
(~30–35 min) plus one build.

## How to measure

```bash
make evidence HOURS=24 FORMAT=markdown
```

`make evidence` is read-only. It reports S3 object counts by prefix, ingest
freshness and queue lag percentiles, medallion row counts, the latest integrity
result, the GX window, and the last dbt run. Paste its output into the review
notes or a dated file under `docs/`.

The consumer also logs `lag_alert` and `freshness_alert` on every flush when a
threshold is crossed. Thresholds are `TICKSTREAM_LAG_ALERT_MESSAGES` and
`TICKSTREAM_INGEST_LAG_ALERT_S`; either can be set to 0 to disable. These are log
lines, not paging.

## Queries

**Duplicate keys (target 1, 6):**

```sql
SELECT checked_at, table_name, total_rows, distinct_keys, duplicates
FROM tickstream.integrity_results
ORDER BY checked_at DESC
LIMIT 1;
```

**Ingest freshness and lag (targets 2, 3):**

```sql
SELECT
    approx_percentile(date_diff('second', max_event_time, collected_at), 0.95) AS ingest_lag_p95_s,
    approx_percentile(lag_messages, 0.95) AS lag_p95,
    max(lag_messages) AS lag_max,
    count(*) AS rows
FROM tickstream.pipeline_metrics
WHERE collected_at >= current_timestamp - interval '24' hour;
```

**Gold freshness per symbol (target 4):**

```sql
SELECT
    symbol,
    max(candle_start) AS newest_candle,
    date_diff('second', max(candle_start), current_timestamp) AS age_s
FROM tickstream.gold_candles_1m
GROUP BY symbol
ORDER BY age_s DESC;
```

**Scheduled quality (target 5):**

```sql
SELECT
    count(*) AS runs,
    sum(CASE WHEN success THEN 1 ELSE 0 END) AS passed,
    max(check_at) AS last_run
FROM tickstream.quality_results
WHERE check_at >= current_timestamp - interval '24' hour;
```

**Cost (target 8):** Cost Explorer, service level, monthly. Keep the AWS Budgets
alert; the project's earlier measured window is in [cost](cost.md).

## Last verified

3 December 2026, after the empty-lake rebuild and before the five-minute trade
cadence was applied:

- 0 duplicates over 574,718 bronze rows (after a SIGKILL and a full consumer
  recreate).
- GX passed on 229,066 rows; the first empty-window cycle failed and blocked dbt,
  as designed.
- Ingest lag p95 17 s; queue lag p95 4,284 messages.
- 66/66 dbt nodes passed; gold had 70 live candles.

Re-run `make evidence HOURS=24` after the five-minute cadence settles for the
numbers that belong in the capstone write-up.

## Limits

- The integrity check runs on the maintenance cadence, not every minute. A
  duplicate can exist between checks; the windowed GX uniqueness test is the
  faster guard.
- `symbol_freshness` only advances on maintenance cycles. Use the gold query
  above for a current view.
- Alerts are log-based. There is no pager, no PagerDuty, and no external
  notification; a reviewer reads `docker logs` or the ops tables.
- The cost target is monthly and lagging. It cannot catch a single expensive
  query.

See [testing](testing.md) for the evidence behind these numbers and
[runbook](runbook.md) for what to do when one is missed.
