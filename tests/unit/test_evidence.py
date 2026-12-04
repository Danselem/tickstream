"""Evidence snapshot helpers (no AWS, no Athena)."""

import json
from pathlib import Path

from pipeline.evidence import (
    DbtRun,
    EvidenceSnapshot,
    OpsSnapshot,
    S3Count,
    collect_s3_counts,
    parse_dbt_run,
    render_markdown,
)


class _Paginator:
    def __init__(self, pages: dict[str, list[dict[str, object]]]) -> None:
        self._pages = pages

    def paginate(self, **kwargs: object) -> list[dict[str, object]]:
        return self._pages.get(str(kwargs.get("Prefix", "")), [])


class _Client:
    def __init__(self, pages: dict[str, list[dict[str, object]]]) -> None:
        self._pages = pages

    def get_paginator(self, name: str) -> _Paginator:
        assert name == "list_objects_v2"
        return _Paginator(self._pages)


def test_s3_counts_per_prefix_and_total() -> None:
    client = _Client(
        {
            "bronze/": [
                {
                    "Contents": [
                        {"Key": "bronze/a.parquet"},
                        {"Key": "bronze/m.json"},
                    ]
                },
                {"Contents": [{"Key": "bronze/b.parquet"}]},
            ],
            "": [
                {
                    "Contents": [
                        {"Key": "x.parquet"},
                        {"Key": "y.json"},
                    ]
                }
            ],
        }
    )
    counts, total, parquet_total = collect_s3_counts(client, "bucket", ["bronze/", "gold/"])
    assert counts == [S3Count("bronze/", 3, 2), S3Count("gold/", 0, 0)]
    assert total == 2
    assert parquet_total == 1


def test_parse_dbt_run_counts_statuses(tmp_path: Path) -> None:
    payload = {
        "metadata": {"generated_at": "2026-12-03T00:00:00Z"},
        "results": [
            {"status": "success", "execution_time": 1.5},
            {"status": "pass", "execution_time": 2.5},
            {"status": "fail", "execution_time": 0.5},
        ],
    }
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    run = parse_dbt_run(path)

    assert run == DbtRun(
        generated_at="2026-12-03T00:00:00Z",
        nodes=3,
        passed=2,
        failed=1,
        elapsed_s=4.5,
    )


def test_parse_dbt_run_missing_or_bad_file(tmp_path: Path) -> None:
    assert parse_dbt_run(tmp_path / "missing.json") is None
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    assert parse_dbt_run(bad) is None


def test_render_markdown_covers_every_section() -> None:
    snapshot = EvidenceSnapshot(
        generated_at="2026-12-03T00:00:00+00:00",
        window_hours=24,
        s3=[S3Count("bronze/", 1200, 900), S3Count("athena-results/", 30, 0)],
        s3_total=1230,
        s3_parquet_total=900,
        ops=OpsSnapshot(
            window_hours=24,
            metric_rows=96,
            last_collected="2026-12-03T00:00:00+00:00",
            newest_event="2026-12-02T23:58:00+00:00",
            ingest_lag_p50_s=12.3,
            ingest_lag_p95_s=45.6,
            lag_p95=0,
            lag_max=3,
            integrity_checked_at="2026-12-02T21:00:00+00:00",
            integrity_duplicates=0,
            integrity_total_rows=1_000_000,
            quality_runs=24,
            quality_passed=24,
            quality_last_run="2026-12-03T00:00:00+00:00",
        ),
        tables={"gold_candles_1m": 90_000},
        dbt=DbtRun(
            generated_at="2026-12-03T00:00:00Z",
            nodes=66,
            passed=66,
            failed=0,
            elapsed_s=12.0,
        ),
    )

    text = render_markdown(snapshot)

    for heading in ("S3 objects", "Ingestion", "Rows", "Quality and integrity", "dbt"):
        assert f"## {heading}" in text
    assert "`bronze/` | 1,200 | 900" in text
    assert "**total** | **1,230** | **900**" in text
    assert "Ingest lag p95 (s) | 45.6" in text
    assert "`gold_candles_1m` | 90,000" in text
    assert "Duplicates (latest check) | 0" in text
    assert "| 66 | 66 | 0 | 12.0 |" in text


def test_render_markdown_without_dbt_results() -> None:
    snapshot = EvidenceSnapshot(
        generated_at="2026-12-03T00:00:00+00:00",
        window_hours=24,
        s3=[],
        s3_total=0,
        s3_parquet_total=0,
        ops=OpsSnapshot(window_hours=24),
    )
    assert "run `make dbt-build` first" in render_markdown(snapshot)
