"""Switch the live batch cadence between the A/B arms and diff evidence snapshots.

Arm A is the 45-second baseline; arm B is the five-minute state. Switching rewrites
the five cadence keys in `.env` (comments and other values are preserved) and
recreates the writers so they read the new values. `--diff` compares two
`make evidence --format json` snapshots without touching anything.
"""

import argparse
import json
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ENV_PATH = Path(".env")

ARMS: dict[str, dict[str, str]] = {
    "A": {
        "TICKSTREAM_BATCH_INTERVAL_S": "45",
        "TICKSTREAM_BATCH_MAX_ROWS": "20000",
        "TICKSTREAM_TICKER_BATCH_INTERVAL_S": "45",
        "TICKSTREAM_TICKER_BATCH_MAX_ROWS": "20000",
        "TICKSTREAM_METRICS_INTERVAL_S": "45",
    },
    "B": {
        "TICKSTREAM_BATCH_INTERVAL_S": "300",
        "TICKSTREAM_BATCH_MAX_ROWS": "50000",
        "TICKSTREAM_TICKER_BATCH_INTERVAL_S": "300",
        "TICKSTREAM_TICKER_BATCH_MAX_ROWS": "20000",
        "TICKSTREAM_METRICS_INTERVAL_S": "900",
    },
}


def update_env(path: Path, values: dict[str, str]) -> None:
    """Replace or append keys, preserving comments and line order."""
    lines = path.read_text(encoding="utf-8").splitlines()
    seen: set[str] = set()
    updated: list[str] = []
    for line in lines:
        stripped = line.lstrip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            updated.append(line)
            continue
        key = line.split("=", 1)[0].strip()
        if key in values:
            updated.append(f"{key}={values[key]}")
            seen.add(key)
        else:
            updated.append(line)
    for key, value in values.items():
        if key not in seen:
            updated.append(f"{key}={value}")
    path.write_text("\n".join(updated) + "\n", encoding="utf-8")


def restart_writers() -> None:
    """Recreate the consumers and scheduler so they pick up the new `.env`."""
    subprocess.run(
        [
            "docker",
            "compose",
            "up",
            "-d",
            "--force-recreate",
            "--scale",
            "consumer=3",
            "consumer",
            "ticker-consumer",
            "scheduler",
        ],
        check=True,
    )


def load_snapshot(path: Path) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return payload


def diff_snapshots(start: dict[str, Any], end: dict[str, Any]) -> list[dict[str, int | str]]:
    """Per-prefix object and Parquet deltas between two evidence snapshots."""
    start_rows = {str(row["prefix"]): row for row in start.get("s3", [])}
    end_rows = {str(row["prefix"]): row for row in end.get("s3", [])}
    rows: list[dict[str, int | str]] = []
    for prefix in sorted(set(start_rows) | set(end_rows)):
        before = start_rows.get(prefix, {})
        after = end_rows.get(prefix, {})
        rows.append(
            {
                "prefix": prefix,
                "objects_start": int(before.get("objects", 0)),
                "objects_end": int(after.get("objects", 0)),
                "objects_delta": int(after.get("objects", 0)) - int(before.get("objects", 0)),
                "parquet_delta": int(after.get("parquet", 0)) - int(before.get("parquet", 0)),
            }
        )
    return rows


def render_diff(rows: list[dict[str, int | str]]) -> str:
    lines = [
        "| Prefix | Objects start | Objects end | Delta | Parquet delta |",
        "|---|---:|---:|---:|---:|",
    ]
    for row in rows:
        lines.append(
            f"| `{row['prefix']}` | {int(row['objects_start']):,} "
            f"| {int(row['objects_end']):,} | {int(row['objects_delta']):,} "
            f"| {int(row['parquet_delta']):,} |"
        )
    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Switch A/B batch arms or diff snapshots")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--arm", choices=("A", "B"))
    group.add_argument("--diff", nargs=2, metavar=("START", "END"))
    parser.add_argument("--no-restart", action="store_true")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.diff:
        rows = diff_snapshots(load_snapshot(Path(args.diff[0])), load_snapshot(Path(args.diff[1])))
        print(render_diff(rows))
        return 0
    if not ENV_PATH.exists():
        print("ERROR: .env is missing", file=sys.stderr)
        return 1
    update_env(ENV_PATH, ARMS[args.arm])
    print(f"arm={args.arm} started={datetime.now(UTC).isoformat(timespec='seconds')}")
    for key, value in ARMS[args.arm].items():
        print(f"  {key}={value}")
    if not args.no_restart:
        restart_writers()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
