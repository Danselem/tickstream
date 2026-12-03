# Ten-minute demo

**In plain English:** four beats that show the pipeline works end to end, survives
a crash without duplicating data, stops bad data from reaching the dashboard, and
can be measured. Each beat has a command and a sentence to say.

## Before you start

- Run `make up` at least **40 minutes** before the demo: the first bronze batch
  takes five minutes and the first GX → dbt cycle can take another 30.
- Or populate chart history first with `make backfill FORCE=1` (Binance archive;
  takes a few minutes).
- Confirm `make check` is green and the dashboard is at
  <http://localhost:8088> (credentials in `.env`).
- Keep two terminals: one running `docker compose logs -f consumer`, one for
  commands.
- Do **not** reset offsets, delete lake data, or run `make infra-apply` during the
  demo.

## Beat 1 — One trade, end to end (3 min)

Show a live message, then the same fact in bronze, silver, and gold.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic trades.raw --max-messages 1
```

In Athena or Superset SQL Lab:

```sql
SELECT symbol, trade_id, price, quantity, event_time, ingest_time
FROM tickstream.bronze_trades
ORDER BY ingest_time DESC
LIMIT 5;

SELECT symbol, trade_id, price, quantity, event_time
FROM tickstream.silver_trades
ORDER BY event_time DESC
LIMIT 5;

SELECT symbol, candle_start, open, high, low, close, volume, vwap, trade_count
FROM tickstream.gold_candles_1m
ORDER BY candle_start DESC
LIMIT 5;
```

Then open the candlestick/VWAP chart. Say: **“event time is the exchange clock,
ingest time is when we saw it; the Kafka offset commits only after the Iceberg
write.”**

## Beat 2 — Crash safety (2 min)

Kill a consumer while messages are flowing and let the group recover.

```bash
docker compose kill consumer-1
docker compose up -d --scale consumer=3
docker compose logs --tail=20 consumer
```

Then prove there are no duplicates:

```bash
make integrity
```

Say: **“delivery is at-least-once. The write is an anti-join on
`(symbol, trade_id)`, so replaying the in-flight window appends nothing. The
offset only moves after the write succeeds.”**

## Beat 3 — The quality gate blocks bad data (2 min)

The fastest live failure is to make the freshness threshold impossible, then run
the same check the scheduler runs.

1. In `.env`, set `TICKSTREAM_FRESHNESS_MAX_LAG_S=1`.
2. Recreate the scheduler:

   ```bash
   docker compose up -d --force-recreate scheduler
   ```

3. Run the gate:

   ```bash
   make quality
   ```

   Expected: exit 1, a freshness expectation failure, and the scheduler log line
   `quality_failed_dbts_skipped`. A scheduler cycle skips dbt for the same reason.
4. Restore the original value and recreate the scheduler:

   ```bash
   docker compose up -d --force-recreate scheduler
   ```

Say: **“a failed quality check stops the SQL build; bad recent data does not reach
gold.”**

If you prefer not to edit `.env`, stop the producers and consumers for five
minutes instead, then run `make quality`.

## Beat 4 — Cost and evidence (3 min)

```bash
make evidence HOURS=24 FORMAT=markdown
```

Show the object counts by prefix, ingest lag p95, queue lag p95, latest integrity
result, row counts, and the last dbt run. Then show the before/after optimization
numbers in the README (or the measured table once the A/B is complete).

Optionally compact and show the object count fall:

```bash
make maintenance
make evidence HOURS=24 FORMAT=markdown
```

Say: **“file count scales with commits, not rows; five-minute windows cut it by
about 85%, and compaction keeps the ops tables from creeping back.”**

## Fallbacks

- **No fresh trades:** use `BTCUSDT`; if the dashboard is empty, wait for the next
  five-minute flush.
- **Athena is slow:** use the provisioned Superset chart instead of SQL Lab.
- **GX fails for an unexpected reason:** show
  `SELECT check_at, failed_expectations FROM tickstream.quality_results ORDER BY check_at DESC LIMIT 3;`
- **Superset is not reachable:** show the ops tables via `make evidence` and the
  API docs.

## What the demo deliberately does not show

Schema Registry, exactly-once transactions, multi-broker Kafka, Spark/Flink, and
a full order book. The docs state those as limits and explain why they are out of
scope.
