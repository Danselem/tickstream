# Zero duplicate rows through a SIGKILL, a rebalance, and an empty bucket

**Status:** draft. The reliability results below are measured. The 45 s vs 300 s
optimization A/B is running (arm B started 3 December 2026, 18:40 UTC); its
numbers will replace the marked paragraph before publication.

*This is a personal engineering case study about my own project, not a vendor
reference. There is no external adopter and no customer quote.*

## The one-sentence version

I built a real-time crypto lakehouse that survives a killed consumer, a group
rebalance, and a catalog that outlived its data — and I can prove the duplicate
count is zero.

## The system

Seven Binance USDT pairs stream over one WebSocket connection: BTC, ETH, SOL, ADA,
DOGE, LINK, and AVAX. A producer validates every message with pydantic, keys it by
symbol, and writes it to a three-partition Kafka topic. Three consumers share a
group, one partition each. Every five minutes, or at 50,000 rows, a consumer
drains its window, checks which `(symbol, trade_id)` keys already exist, appends
only the new rows to an Apache Iceberg table on S3, and then commits its Kafka
offset. Glue holds the
catalog. Great Expectations scans the recent window. dbt builds typed silver and
gold tables on Athena. Superset reads gold. A small Python scheduler runs the
quality gate, dbt, and maintenance.

That is the whole architecture. The interesting parts are the failure
boundaries.

## The before-state

The first version wrote every 45 seconds or 20,000 rows. Iceberg writes one
Parquet file per partition per commit, and bronze is partitioned by event day and
symbol. Nineteen hundred and twenty commits a day across seven symbols is not
1,920 files; it is roughly 13,400 for trades and the same for quotes. Add the
per-flush metrics rows and the pipeline was producing about **34,600 data and
metrics objects a day** — before counting Iceberg metadata, dbt files, or Athena
results.

The dbt suite had 114 tests, many of them `not_null` checks on every column. Great
Expectations already validated the same columns in the recent bronze window. The
tests were duplicated work, and the uniqueness tests scanned whole tables on every
build.

The catalog was treated as durable. That assumption was wrong.

## The alternatives I rejected

**Spark or Flink.** The stream runs at 150–225 trades per second. One Python
process keeps up. A cluster would add operational surface for throughput I do not
need.

**Airflow.** The workflow is one linear loop: quality, then dbt, then occasional
maintenance. The scheduler is a few hundred lines. Airflow would add a metadata
database, an executor, and a scheduler for one DAG.

**A managed lakehouse.** It would hide the parts I wanted to learn: Iceberg
snapshots, manifest pruning, compaction, and catalog failure modes. It also moves
the cost from requests I can measure to a platform bill I cannot.

**Plain Parquet plus Athena.** Without snapshots and merges, every replay would
need a full rewrite to deduplicate. Iceberg's merge-on-read and manifest pruning
are the reason the write path is cheap.

**Schema Registry.** There is one producer and one consumer, both Python, and
pydantic already validates at the edge. A registry buys compatibility guarantees I
do not need yet.

**Kafka transactions.** At-least-once delivery is fine if the write is idempotent.
Transactions would add a coordinator and a new failure mode for a guarantee the
anti-join already provides.

Each of these is recorded as an ADR in the repository, with the consequence I
accepted.

## What I built

**Five-minute windows, per stream.** Trades flush at five minutes or 50,000 rows;
tickers at five minutes or 20,000. Gold is rebuilt every ten minutes, so losing
sub-five-minute bronze latency is invisible to the dashboard. The file count falls
because commits fall, not because rows do.

**A batch-scoped dedup scan.** The old scan read most of the event day. A duplicate
key by definition carries the same event time as the incoming row, so the scan now
covers `[min(event_time) − margin, max(event_time) + margin]`. The margin is
defensive cover for producer clock skew and late replays. Keys are deduplicated
within the batch first, then anti-joined against existing keys in Arrow. The work
is batch-sized, and manifest pruning turns the scan into a handful of files.

**Commit after write, refresh before scan.** Each consumer caches its table handle.
Before a scan it refreshes so it sees the other replicas' commits; after a write it
commits the offset. On a clean revoke it flushes the in-flight window. On a lost
partition it stops writing so a former owner cannot append rows the new owner also
writes.

**A gate that actually blocks.** Great Expectations checks schema, nulls, positive
prices and quantities, key uniqueness, row count, and freshness. A failure returns
1 and dbt is never invoked. The freshness cutoff is 600 seconds, deliberately
longer than the 300-second window plus commit time; at 300 it could fail the gate
just before a flush.

**Ops tables, not just logs.** `pipeline_metrics`, `quality_results`,
`integrity_results`, `layer_counts`, `symbol_freshness`, and `malformed_events` are
append-only Iceberg tables in the same catalog. Metrics aggregate to one row per
15 minutes per writer. A payload that fails validation is copied to
`malformed_events` before the consumer commits past it.

**Maintenance and an evidence tool.** `OPTIMIZE` and `VACUUM` cover the medallion
and ops tables every 36 scheduler cycles. A read-only `make evidence` snapshot
counts S3 objects, freshness, lag, quality, row counts, and the last dbt run. It is
the instrument behind most of the numbers here.

## Results

The reliability claims are measured on 3 December 2026, on the live local stack
writing to S3 and Glue.

| Test | Result |
|---|---|
| Whole-table duplicate check | 0 duplicates over 574,718 rows |
| `SIGKILL` one consumer mid-stream | 0 duplicates over 413,858 rows; the group revoked and reassigned partition 0 |
| Full three-replica recreate | 0 duplicates over 574,718 rows; lag drained |
| Scheduled quality gate | Passed on 229,066 rows, then 256,696 on the next cycle |
| dbt build | 66/66 nodes, 421 seconds |
| Live stream | 7 symbols, 150–225 trades/s |
| Ingest lag, p95 | 43 seconds (1-hour window, before the 300-second cadence) |
| Queue lag, p95 | 4,284 messages; 8,205 during catch-up |

The SIGKILL is the important one. Docker did not auto-restart the container
despite `restart: unless-stopped`; `docker compose up -d --scale consumer=3`
restored it. The uncommitted window replayed, the anti-join rejected the duplicates,
and the group carried on. That is the whole at-least-once argument, tested rather
than asserted.

**Optimization (A/B running).** The modeled before-state is ~34.6k data files/day
and the modeled after-state is ~4.6k. Those are arithmetic, not measurements, so
they do not appear as results here. A full-bucket count on 3 December showed that
dbt rewrites and Athena result files were larger object groups than bronze; the
clean 45 s vs 300 s A/B measures each prefix separately, and its table will replace
this paragraph before publication.

Cost is measured but historical: **$3.40 for 16–24 October 2026**, a nine-day
window that included recovery and a backfill. The projection is **$11–12 per
month** against a $20 budget alert. The lake was rebuilt empty on 3 December, so
the next measured cost window starts there.

## What it cost, and what is still unsolved

- **One host, one broker, replication factor one.** There is no high availability.
  A host sleep stops the pipeline.
- **Micro-batch, not stream processing.** Bronze lands every five minutes. Gold is
  ten to thirty-five minutes behind. That is fine for charts, not for trading.
- **Alerts are log lines.** `lag_alert` and `freshness_alert` are visible in
  `docker logs` and the ops tables. There is no pager and no external notification.
- **No schema registry.** Pydantic is the contract at the edge. A breaking producer
  change is caught by validation and `malformed_events`, not by compatibility
  rules.
- **Retention is off by default.** The capability exists (`DELETE` + `VACUUM`), but
  deleting bronze is an approval-gated decision, so the tables grow.
- **The scale is small.** Seven symbols, one machine, a portfolio-sized lake. The
  docs say what would change at larger scale; they do not pretend this is it.
- **The empty-lake root cause is unknown.** On 3 December the S3 objects were gone
  while the Glue catalog still pointed at them. S3 versioning was suspended, so
  there was no restore. I dropped 14 broken Iceberg tables, deleted 5,532 orphaned
  objects, recreated the base tables, rebuilt dbt, and had a gated gold layer back
  in about an hour. The recovery is documented; the cause is not. I will not
  invent one.

## What is next

Finish the A/B and publish the measured object and request counts. Enable retention
after an explicit decision. Add a Kafka roundtrip to CI. Write the scale-up
analysis: more partitions, a multi-broker cluster, Schema Registry, and what would
have to change before this stops being a single-host system.

The lesson I would repeat to a colleague: **file count is a commit problem, not a
row problem; and the catalog is not the data.**

Evidence ledger: [ledger](evidence/ledger.md). Architecture and decisions:
[repository](https://github.com/Danselem/tickstream).
