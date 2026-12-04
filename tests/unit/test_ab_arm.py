"""A/B arm switching and snapshot diffing (no Docker, no AWS)."""

from pathlib import Path

from pipeline.ab_arm import ARMS, diff_snapshots, render_diff, update_env


def test_update_env_replaces_preserves_and_appends(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text("# comment\nTICKSTREAM_BATCH_INTERVAL_S=45\nOTHER=1\n", encoding="utf-8")

    update_env(
        path,
        {
            "TICKSTREAM_BATCH_INTERVAL_S": "300",
            "TICKSTREAM_BATCH_MAX_ROWS": "50000",
        },
    )

    text = path.read_text(encoding="utf-8")
    assert "# comment" in text
    assert "TICKSTREAM_BATCH_INTERVAL_S=300" in text
    assert "OTHER=1" in text
    assert "TICKSTREAM_BATCH_MAX_ROWS=50000" in text
    assert text.endswith("\n")
    assert text.count("TICKSTREAM_BATCH_INTERVAL_S") == 1


def test_arms_change_the_same_five_keys() -> None:
    assert set(ARMS["A"]) == set(ARMS["B"])
    assert ARMS["A"] != ARMS["B"]
    assert ARMS["A"]["TICKSTREAM_BATCH_INTERVAL_S"] == "45"
    assert ARMS["B"]["TICKSTREAM_BATCH_INTERVAL_S"] == "300"
    assert ARMS["B"]["TICKSTREAM_METRICS_INTERVAL_S"] == "900"


def test_diff_snapshots_handles_all_prefixes() -> None:
    start = {
        "s3": [
            {"prefix": "bronze/", "objects": 100, "parquet": 50},
            {"prefix": "dbt/", "objects": 10, "parquet": 10},
        ]
    }
    end = {
        "s3": [
            {"prefix": "bronze/", "objects": 160, "parquet": 80},
            {"prefix": "athena-results/", "objects": 5, "parquet": 0},
        ]
    }

    rows = {row["prefix"]: row for row in diff_snapshots(start, end)}

    assert rows["bronze/"]["objects_delta"] == 60
    assert rows["bronze/"]["parquet_delta"] == 30
    assert rows["dbt/"]["objects_delta"] == -10
    assert rows["athena-results/"]["objects_delta"] == 5


def test_render_diff_includes_totals_per_prefix() -> None:
    rows: list[dict[str, int | str]] = [
        {
            "prefix": "bronze/",
            "objects_start": 100,
            "objects_end": 160,
            "objects_delta": 60,
            "parquet_delta": 30,
        }
    ]
    text = render_diff(rows)
    assert "| Prefix | Objects start |" in text
    assert "| `bronze/` | 100 | 160 | 60 | 30 |" in text
