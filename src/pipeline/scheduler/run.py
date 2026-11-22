"""Scheduler loop: GX check -> dbt build (only on pass) -> periodic maintenance.

`python -m pipeline.scheduler --once --quality-only` backs `make quality`.
A failed GX run returns 1 and dbt is never invoked (Brief §6).
"""

import argparse
import signal
import time
from collections.abc import Callable, Sequence

from pipeline.common.config import Settings, get_settings
from pipeline.common.logging import configure_logging, get_logger
from pipeline.quality import run_quality
from pipeline.quality.health import run_pipeline_health
from pipeline.quality.integrity import run_integrity
from pipeline.scheduler.dbt_runner import run_dbt_build
from pipeline.scheduler.maintenance import MAINTENANCE_TABLES, run_maintenance
from pipeline.scheduler.repair import run_dedup, run_dedup_key

logger = get_logger("scheduler")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """CLI: --once (single cycle), --quality-only (skip dbt), --maintenance,
    --maintenance-only (OPTIMIZE/VACUUM only, bypassing the quality gate)."""
    parser = argparse.ArgumentParser(
        description="tickstream scheduler: quality -> dbt -> maintenance"
    )
    parser.add_argument("--once", action="store_true", help="run a single cycle and exit")
    parser.add_argument(
        "--quality-only", action="store_true", help="run GX only, skip dbt and maintenance"
    )
    parser.add_argument(
        "--maintenance",
        action="store_true",
        help="also run OPTIMIZE + VACUUM after a passing dbt build",
    )
    parser.add_argument(
        "--maintenance-only",
        action="store_true",
        help="run OPTIMIZE + VACUUM and exit, bypassing quality and dbt",
    )
    parser.add_argument(
        "--tables",
        default=",".join(MAINTENANCE_TABLES),
        help="comma-separated tables for --maintenance-only (default: all medallion tables)",
    )
    parser.add_argument(
        "--dedup-bronze",
        action="store_true",
        help="one-time bronze dedup rewrite via PyIceberg (stop consumers first)",
    )
    parser.add_argument(
        "--dedup-days",
        type=int,
        default=None,
        help="limit --dedup-bronze to the last N event days (default: whole table)",
    )
    parser.add_argument(
        "--dedup-key",
        action="append",
        default=None,
        metavar="SYMBOL:TRADE_ID",
        help="repair one duplicate key (repeatable); rewrites only matching files",
    )
    parser.add_argument(
        "--integrity-only",
        action="store_true",
        help="run the whole-table bronze duplicate check and exit",
    )
    parser.add_argument(
        "--health-only",
        action="store_true",
        help="collect per-layer row counts and per-symbol freshness, then exit",
    )
    return parser.parse_args(argv)


def run_maintenance_only(settings: Settings, tables: Sequence[str]) -> int:
    """Compact/clean the given tables without the quality gate. 0 on all-ok, 1 otherwise."""
    outcomes = run_maintenance(settings, tables=tables)
    return 0 if all(outcome.ok for outcome in outcomes) else 1


def run_once(
    settings: Settings, *, quality_only: bool = False, with_maintenance: bool = False
) -> int:
    """One cycle. Returns 0 on full success, 1 on GX/integrity failure, dbt's
    code otherwise. The whole-table integrity check runs on maintenance cycles,
    before dbt, so a duplicate blocks the build (Brief §6). Health runs before
    the gate on maintenance cycles so ops metrics advance even when a quality
    check fails."""
    if with_maintenance:
        run_pipeline_health(settings)
    quality = run_quality(settings)
    if not quality.success:
        logger.error(
            "quality_failed_dbts_skipped",
            failed_expectations=list(quality.failed_expectations),
            rows_scanned=quality.rows_scanned,
        )
        return 1
    if with_maintenance:
        integrity = run_integrity(settings)
        if not integrity.ok:
            logger.error(
                "integrity_failed_dbts_skipped",
                duplicates=integrity.duplicates,
                total_rows=integrity.total_rows,
            )
            return 1
    if not quality_only:
        dbt_returncode = run_dbt_build()
        if dbt_returncode != 0:
            logger.error("dbt_failed", returncode=dbt_returncode)
            return dbt_returncode
    if with_maintenance:
        run_maintenance(settings)
    return 0


def _sleep_interruptible(total_s: float, alive: Callable[[], bool]) -> None:
    """Sleep in 1 s slices so SIGTERM stops the loop promptly."""
    deadline = time.monotonic() + total_s
    while alive() and time.monotonic() < deadline:
        time.sleep(min(1.0, deadline - time.monotonic()))


def _next_sleep_s(interval_s: float, elapsed_s: float) -> float:
    """Fixed-rate pacing: wait the rest of the interval, never a negative time.

    Sleeping the full interval after a 10-minute quality + dbt cycle wasted ten
    minutes per cycle and silently lowered freshness. The interval now measures
    start-to-start.
    """
    return max(0.0, interval_s - elapsed_s)


def main(argv: Sequence[str] | None = None) -> int:
    """Loop every quality_interval_s; maintenance every Nth cycle. `--once` runs one cycle."""
    args = parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level)
    if args.dedup_bronze:
        if args.dedup_key:
            ok = all(run_dedup_key(settings, key).ok for key in args.dedup_key)
            return 0 if ok else 1
        return 0 if run_dedup(settings, days=args.dedup_days).ok else 1
    if args.integrity_only:
        return 0 if run_integrity(settings).ok else 1
    if args.health_only:
        run_pipeline_health(settings)
        return 0
    if args.maintenance_only:
        tables = tuple(t.strip() for t in args.tables.split(",") if t.strip())
        return run_maintenance_only(settings, tables)
    if args.once:
        return run_once(
            settings,
            quality_only=args.quality_only,
            with_maintenance=args.maintenance,
        )

    running = True

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    cycle = 0
    logger.info("scheduler_started", interval_s=settings.quality_interval_s)
    while running:
        cycle += 1
        started = time.monotonic()
        returncode = run_once(
            settings,
            with_maintenance=(cycle % settings.maintenance_every_n_runs == 0),
        )
        elapsed_s = time.monotonic() - started
        logger.info(
            "scheduler_cycle_done",
            cycle=cycle,
            returncode=returncode,
            elapsed_s=round(elapsed_s, 1),
        )
        _sleep_interruptible(
            _next_sleep_s(float(settings.quality_interval_s), elapsed_s), lambda: running
        )
    logger.info("scheduler_stopped", cycles_completed=cycle)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
