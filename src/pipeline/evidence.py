"""Read-only evidence snapshot for the README, SLO doc, and A/B measurement.

Collects what the project's claims rest on: S3 object counts by prefix,
ops-table freshness/lag/quality, medallion row counts, and the last dbt run.
It writes nothing and runs no maintenance, so it is safe while the pipeline is
live. Run it through `make evidence`.
"""

import argparse
import json
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3

from pipeline.common.config import Settings, get_settings
from pipeline.common.iceberg import load_lake_catalog, table_row_count
from pipeline.common.logging import configure_logging, get_logger

logger = get_logger("evidence")

ATHENA_WORKGROUP = "tickstream-pipeline"
DEFAULT_PREFIXES = ("bronze/", "silver/", "gold/", "dbt/", "warehouse/", "athena-results/")
LAYER_TABLES = ("bronze_trades", "silver_trades", "gold_candles_1m")
DBT_RESULTS = Path(__file__).resolve().parents[2] / "dbt" / "target" / "run_results.json"


@dataclass(frozen=True)
class S3Count:
    """Object count under one bucket prefix, split by data files."""

    prefix: str
    objects: int
    parquet: int = 0


@dataclass(frozen=True)
class DbtRun:
    """Last `dbt build` summary from target/run_results.json."""

    generated_at: str | None
    nodes: int
    passed: int
    failed: int
    elapsed_s: float


@dataclass(frozen=True)
class OpsSnapshot:
    """Ops-table window: ingest freshness, queue lag, quality and integrity."""

    window_hours: int
    metric_rows: int | None = None
    last_collected: str | None = None
    newest_event: str | None = None
    ingest_lag_p50_s: float | None = None
    ingest_lag_p95_s: float | None = None
    lag_p95: int | None = None
    lag_max: int | None = None
    integrity_checked_at: str | None = None
    integrity_duplicates: int | None = None
    integrity_total_rows: int | None = None
    quality_runs: int | None = None
    quality_passed: int | None = None
    quality_last_run: str | None = None


@dataclass(frozen=True)
class EvidenceSnapshot:
    """Everything one `make evidence` run records."""

    generated_at: str
    window_hours: int
    s3: list[S3Count]
    s3_total: int
    s3_parquet_total: int
    ops: OpsSnapshot
    tables: dict[str, int] = field(default_factory=dict)
    dbt: DbtRun | None = None


def collect_s3_counts(
    client: Any, bucket: str, prefixes: Sequence[str]
) -> tuple[list[S3Count], int, int]:
    """Count objects and Parquet data files per prefix and for the whole bucket."""

    def count(prefix: str) -> tuple[int, int]:
        total = 0
        parquet = 0
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            contents = page.get("Contents") or []
            total += len(contents) if contents else int(page.get("KeyCount", 0))
            parquet += sum(1 for obj in contents if str(obj.get("Key", "")).endswith(".parquet"))
        return total, parquet

    counts = []
    for prefix in prefixes:
        total, parquet = count(prefix)
        counts.append(S3Count(prefix=prefix, objects=total, parquet=parquet))
    total, parquet_total = count("")
    return counts, total, parquet_total


def _fetch_one(cursor: Any, sql: str) -> dict[str, Any] | None:
    cursor.execute(sql)
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [description[0] for description in cursor.description]
    return dict(zip(columns, row, strict=True))


def _fetch_all(cursor: Any, sql: str) -> list[dict[str, Any]]:
    cursor.execute(sql)
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _as_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _as_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _as_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        aware = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return aware.astimezone(UTC).isoformat(timespec="seconds")
    return str(value)


def collect_ops(cursor: Any, database: str, hours: int) -> OpsSnapshot:
    """Query the ops tables for the last `hours`. Missing tables degrade to None."""
    ops = OpsSnapshot(window_hours=hours)

    try:
        metrics = _fetch_one(
            cursor,
            f"""
            select
                count(*) as metric_rows,
                max(collected_at) as last_collected,
                max(max_event_time) as newest_event,
                approx_percentile(
                    date_diff('second', max_event_time, collected_at), 0.5
                ) as ingest_lag_p50_s,
                approx_percentile(
                    date_diff('second', max_event_time, collected_at), 0.95
                ) as ingest_lag_p95_s,
                approx_percentile(lag_messages, 0.95) as lag_p95,
                max(lag_messages) as lag_max
            from {database}.pipeline_metrics
            where collected_at >= current_timestamp - interval '{hours}' hour
            """,
        )
    except Exception as exc:  # noqa: BLE001 — a missing ops table must not abort
        logger.warning("metrics_query_failed", error=str(exc))
        metrics = None
    if metrics is not None:
        ops = replace(
            ops,
            metric_rows=_as_int(metrics["metric_rows"]),
            last_collected=_as_text(metrics["last_collected"]),
            newest_event=_as_text(metrics["newest_event"]),
            ingest_lag_p50_s=_as_float(metrics["ingest_lag_p50_s"]),
            ingest_lag_p95_s=_as_float(metrics["ingest_lag_p95_s"]),
            lag_p95=_as_int(metrics["lag_p95"]),
            lag_max=_as_int(metrics["lag_max"]),
        )

    try:
        integrity = _fetch_one(
            cursor,
            f"""
            select checked_at, total_rows, duplicates
            from {database}.integrity_results
            order by checked_at desc
            limit 1
            """,
        )
    except Exception as exc:  # noqa: BLE001 — see above
        logger.warning("integrity_query_failed", error=str(exc))
        integrity = None
    if integrity is not None:
        ops = replace(
            ops,
            integrity_checked_at=_as_text(integrity["checked_at"]),
            integrity_duplicates=_as_int(integrity["duplicates"]),
            integrity_total_rows=_as_int(integrity["total_rows"]),
        )

    try:
        quality = _fetch_one(
            cursor,
            f"""
            select
                count(*) as runs,
                sum(case when success then 1 else 0 end) as passed,
                max(check_at) as last_run
            from {database}.quality_results
            where check_at >= current_timestamp - interval '{hours}' hour
            """,
        )
    except Exception as exc:  # noqa: BLE001 — see above
        logger.warning("quality_query_failed", error=str(exc))
        quality = None
    if quality is not None:
        ops = replace(
            ops,
            quality_runs=_as_int(quality["runs"]),
            quality_passed=_as_int(quality["passed"]),
            quality_last_run=_as_text(quality["last_run"]),
        )

    return ops


def collect_table_rows(settings: Settings) -> dict[str, int]:
    """Current row count per medallion table from Iceberg snapshot metadata."""
    catalog = load_lake_catalog(settings)
    counts: dict[str, int] = {}
    for table in LAYER_TABLES:
        try:
            counts[table] = table_row_count(catalog.load_table(f"{settings.glue_database}.{table}"))
        except Exception as exc:  # noqa: BLE001 — report what exists
            logger.warning("table_count_failed", table=table, error=str(exc))
    return counts


def parse_dbt_run(path: Path) -> DbtRun | None:
    """Summarize `dbt/target/run_results.json`; None when dbt has not run here."""
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("dbt_results_unreadable", path=str(path), error=str(exc))
        return None
    results = payload.get("results") or []
    statuses = Counter(str(item.get("status")) for item in results)
    return DbtRun(
        generated_at=(payload.get("metadata") or {}).get("generated_at"),
        nodes=len(results),
        # dbt uses "success" for models and "pass" for tests; failures are
        # "error" (models) and "fail" (tests).
        passed=statuses.get("success", 0) + statuses.get("pass", 0),
        failed=statuses.get("error", 0) + statuses.get("fail", 0),
        elapsed_s=round(sum(float(item.get("execution_time") or 0.0) for item in results), 3),
    )


def _athena_cursor(settings: Settings) -> Any:
    from pyathena import connect  # local import: only needed for a live snapshot

    return connect(
        region_name=settings.aws_region,
        s3_staging_dir=f"s3://{settings.s3_bucket}/athena-results/",
        schema_name=settings.glue_database,
        work_group=ATHENA_WORKGROUP,
    ).cursor()


def collect(settings: Settings, hours: int = 24) -> EvidenceSnapshot:
    """Collect one snapshot. Every section degrades independently on failure."""
    client = boto3.client("s3", region_name=settings.aws_region)
    counts, total, parquet_total = collect_s3_counts(client, settings.s3_bucket, DEFAULT_PREFIXES)
    ops = collect_ops(_athena_cursor(settings), settings.glue_database, hours)
    return EvidenceSnapshot(
        generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
        window_hours=hours,
        s3=counts,
        s3_total=total,
        s3_parquet_total=parquet_total,
        ops=ops,
        tables=collect_table_rows(settings),
        dbt=parse_dbt_run(DBT_RESULTS),
    )


def _fmt(value: Any) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:,.1f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def render_markdown(snapshot: EvidenceSnapshot) -> str:
    """Paste-ready Markdown for a docs update."""
    ops = snapshot.ops
    lines = [
        "# Evidence snapshot",
        "",
        f"**Generated:** {snapshot.generated_at}  ",
        f"**Window:** last {snapshot.window_hours} h",
        "",
        "## S3 objects",
        "",
        "| Prefix | Objects | Parquet |",
        "|---|---:|---:|",
    ]
    lines += [
        f"| `{count.prefix}` | {count.objects:,} | {count.parquet:,} |" for count in snapshot.s3
    ]
    lines += [
        f"| **total** | **{snapshot.s3_total:,}** | **{snapshot.s3_parquet_total:,}** |",
        "",
    ]
    lines += [
        "## Ingestion",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| Metrics rows | {_fmt(ops.metric_rows)} |",
        f"| Last metrics row | {_fmt(ops.last_collected)} |",
        f"| Newest event | {_fmt(ops.newest_event)} |",
        f"| Ingest lag p50 (s) | {_fmt(ops.ingest_lag_p50_s)} |",
        f"| Ingest lag p95 (s) | {_fmt(ops.ingest_lag_p95_s)} |",
        f"| Queue lag p95 | {_fmt(ops.lag_p95)} |",
        f"| Queue lag max | {_fmt(ops.lag_max)} |",
        "",
        "## Rows",
        "",
        "| Table | Rows |",
        "|---|---:|",
    ]
    lines += [f"| `{table}` | {rows:,} |" for table, rows in sorted(snapshot.tables.items())]
    lines += [
        "",
        "## Quality and integrity",
        "",
        "| Check | Value |",
        "|---|---:|",
        f"| Latest integrity check | {_fmt(ops.integrity_checked_at)} |",
        f"| Duplicates (latest check) | {_fmt(ops.integrity_duplicates)} |",
        f"| Rows at last check | {_fmt(ops.integrity_total_rows)} |",
        f"| GX runs (window) | {_fmt(ops.quality_runs)} |",
        f"| GX passed (window) | {_fmt(ops.quality_passed)} |",
        f"| Last GX run | {_fmt(ops.quality_last_run)} |",
        "",
        "## dbt",
        "",
    ]
    if snapshot.dbt is None:
        lines.append("No `dbt/target/run_results.json`; run `make dbt-build` first.")
    else:
        dbt = snapshot.dbt
        lines += [
            "| Nodes | Passed | Failed | Elapsed (s) |",
            "|---:|---:|---:|---:|",
            f"| {dbt.nodes} | {dbt.passed} | {dbt.failed} | {dbt.elapsed_s:,.1f} |",
            "",
            f"Generated at {dbt.generated_at or 'unknown'}.",
        ]
    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only pipeline evidence snapshot")
    parser.add_argument("--hours", type=int, default=24, help="ops window in hours (default 24)")
    parser.add_argument("--format", choices=("markdown", "json"), default="markdown")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    # stdout is the JSON payload; logs go to stderr.
    configure_logging(settings.log_level, stream=sys.stderr)
    snapshot = collect(settings, hours=args.hours)
    if args.format == "json":
        print(json.dumps(asdict(snapshot), indent=2, default=str))
    else:
        print(render_markdown(snapshot))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
