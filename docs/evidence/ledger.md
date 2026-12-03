# Evidence ledger

**What this is:** one row per claim the case study or blog will make, with the
class of evidence, the instrument behind it, the window, and how a reader can
re-derive it. Built before drafting, not after.

Classes follow the case-study evidence rule:

- **Measured** — both sides from the same instrument.
- **Partially measured** — after-value instrumented, before-value estimated.
- **Modeled** — arithmetic from a known shape, not a measurement.
- **Observed** — seen in logs, not instrumented.

## Claims

| Claim | Class | Instrument | Window | Re-derive with | Status |
|---|---|---|---|---|---|
| Baseline ~34.6k data files/day (13.4k trades + 13.4k tickers + 7.7k metrics) | Modeled | 86,400 s / 45 s × 7 symbols; 4 metric writers | 24 h | arithmetic; old `.env` | Superseded by A/B |
| Current ~4.6k data files/day | Modeled | 86,400 s / 300 s × 7 × 2 + 96 × 4 + 144 | 24 h | arithmetic; `make evidence` | **A/B running** |
| dbt nodes 128 → 66 | Measured | `dbt/target/manifest.json` | current | `dbt parse` + manifest count | Done |
| dbt data tests 114 → 52 | Measured | schema YAML + manifest | current | manifest `resource_type=test` | Done |
| 0 duplicate keys over 574,718 rows | Measured | `make integrity` (PyIceberg scan) | 3 Dec 2026 | same command | Done |
| 0 duplicates after SIGKILL over 413,858 rows | Measured | live kill + integrity | 3 Dec 2026 | repeat on a running stack | Done |
| 0 duplicates after full 3-replica recreate over 574,718 rows | Measured | live recreate + integrity | 3 Dec 2026 | repeat | Done |
| GX passed on 229,066 rows; 256,696 on the next cycle | Measured | scheduler log + `quality_results` | 3 Dec 2026 | `make quality` | Done |
| dbt 66/66 passed in 421 s | Measured | `dbt/target/run_results.json` | 3 Dec 2026 | `make dbt-build` | Done |
| Ingest lag p95 43 s | Measured | `pipeline_metrics` | 1 h, 3 Dec, pre-300 s cadence | `make evidence` | Re-measure |
| Queue lag p95 4,284 (8,205 during catch-up) | Measured | `pipeline_metrics` | 1 h, 3 Dec | `make evidence` | Done, with caveat |
| Gold freshness 30–35 min | Estimated | scheduler cadence + dbt runtime | current | `gold_candles_1m` query | Re-measure |
| $3.40 for 16–24 Oct 2026 | Measured | AWS Cost Explorer, service level | 9 days | Cost Explorer | Historical |
| 14 broken tables, 8 views, 5,532 orphaned objects | Measured | AWS CLI (`glue get-tables`, `s3 ls`) | 3 Dec 2026 | same commands | Done |
| Rebuild to a gated gold layer in about an hour | Observed | scheduler/consumer logs | 3 Dec 2026 | logs | Not instrumented |
| 7 symbols at 150–225 trades/s | Measured | producer `ws_throughput` log | 3 Dec 2026 | `docker logs producer` | Done |
| Bronze 735,078 / silver 703,142 / gold 210 rows | Measured | Iceberg snapshot metadata | 3 Dec 2026, 18:40 | `make evidence` | Snapshot |
| S3 versioning suspended; no restore path | Observed | `get-bucket-versioning`, empty version list | 3 Dec 2026 | same command | Done |
| Empty-lake root cause | Unknown | — | — | — | State as unknown |

## Rules for the write-up

- Do not present a **modeled** figure as measured. Label it or omit it.
- Every shipped number gets its instrument and window in the text or a footnote.
- The A/B rows stay pending until arm B (and preferably arm A) complete.
- The rebuild duration is “about an hour”, not a precise number; the logs were
  not instrumented for it.
- The empty-lake cause is unknown. The evidence is the state, not a culprit.
