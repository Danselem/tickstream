"""Consumer observability: lag, per-batch summaries, and the metrics aggregator."""

import time
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

from pipeline.common.logging import get_logger
from pipeline.common.models import BatchReport

logger = get_logger("consumer.metrics")


def consumer_lag(consumer: Consumer) -> int:
    """Total unconsumed messages across assigned partitions. 0 when unassigned."""
    total = 0
    try:
        assignment: list[TopicPartition] = consumer.assignment()
    except Exception as exc:  # noqa: BLE001 — metrics must never crash the loop
        logger.warning("lag_check_failed", error=str(exc))
        return 0
    for tp in assignment:
        try:
            _, high = consumer.get_watermark_offsets(tp, timeout=5)
            position = consumer.position([tp])
            fetched = position[0].offset
            if fetched < 0 or high < 0:
                # OFFSET_INVALID/BEGINNING/END/STORED: partition assigned but
                # position unknown (e.g. empty partitions) — contributes no lag.
                continue
            total += max(0, high - fetched)
        except Exception as exc:  # noqa: BLE001 — see above
            logger.warning("lag_partition_failed", partition=tp.partition, error=str(exc))
    return total


class MetricsAccumulator:
    """Roll per-flush BatchReports into one `pipeline_metrics` row per interval.

    The ops table is an unpartitioned append table read by Superset, so a row per
    flush (one every few minutes per writer) is mostly commit and small-file
    overhead. Aggregation keeps the signal — rows are summed, ``max_event_time``
    is the latest seen, lag is the most recent sample, and ``commit_ms`` is the
    mean flush time — while writing ~20x fewer objects (ADR-032).
    """

    def __init__(self, interval_s: float, now: float | None = None) -> None:
        if interval_s <= 0:
            raise ValueError("interval_s must be > 0")
        self._interval_s = interval_s
        self._window_start = time.monotonic() if now is None else now
        self._rows = 0
        self._max_event_time: datetime | None = None
        self._lag_messages = 0
        self._commit_ms_total = 0.0
        self._batches = 0

    def add(self, report: BatchReport) -> None:
        """Fold one flushed batch into the pending aggregate."""
        self._rows += report.rows
        if report.max_event_time is not None and (
            self._max_event_time is None or report.max_event_time > self._max_event_time
        ):
            self._max_event_time = report.max_event_time
        self._lag_messages = report.lag_messages
        self._commit_ms_total += report.commit_ms
        self._batches += 1

    def should_flush(self, now: float) -> bool:
        """True once the interval has elapsed and at least one batch is pending."""
        return self._batches > 0 and now - self._window_start >= self._interval_s

    def drain(self, now: float | None = None) -> BatchReport | None:
        """Return the aggregate and reset it. None when nothing is pending.

        Resetting the timer here (rather than on the next ``add``) means a long
        idle stretch cannot make the following window look already expired.
        """
        if self._batches == 0:
            return None
        report = BatchReport(
            rows=self._rows,
            max_event_time=self._max_event_time,
            lag_messages=self._lag_messages,
            commit_ms=self._commit_ms_total / self._batches,
        )
        self._rows = 0
        self._max_event_time = None
        self._lag_messages = 0
        self._commit_ms_total = 0.0
        self._batches = 0
        self._window_start = time.monotonic() if now is None else now
        return report

    @property
    def pending(self) -> bool:
        """True when at least one batch has been folded in and not yet drained."""
        return self._batches > 0
