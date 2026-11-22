"""Unit tests for lag and the metrics aggregator (mocked consumer — no broker)."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from confluent_kafka import TopicPartition

from pipeline.common.models import BatchReport
from pipeline.consumer.metrics import MetricsAccumulator, consumer_lag


def _consumer() -> MagicMock:
    return MagicMock()


def test_lag_sums_positioned_partitions_only() -> None:
    consumer = _consumer()
    consumer.assignment.return_value = [TopicPartition("t", 0), TopicPartition("t", 1)]
    consumer.get_watermark_offsets.side_effect = [(0, 0), (0, 100)]
    consumer.position.side_effect = [
        [TopicPartition("t", 0, -1001)],  # OFFSET_INVALID: empty partition
        [TopicPartition("t", 1, 90)],
    ]
    assert consumer_lag(consumer) == 10


def test_lag_is_zero_when_unassigned() -> None:
    consumer = _consumer()
    consumer.assignment.return_value = []
    assert consumer_lag(consumer) == 0


def _report(rows: int, lag: int, commit_ms: float, minute: int = 0) -> BatchReport:
    return BatchReport(
        rows=rows,
        max_event_time=datetime(2026, 1, 1, 12, minute, tzinfo=UTC),
        lag_messages=lag,
        commit_ms=commit_ms,
    )


def test_accumulator_sums_rows_and_means_commit_time() -> None:
    acc = MetricsAccumulator(900)
    acc.add(_report(rows=100, lag=5, commit_ms=100.0, minute=0))
    acc.add(_report(rows=250, lag=2, commit_ms=300.0, minute=3))
    report = acc.drain()
    assert report is not None
    assert report.rows == 350
    assert report.lag_messages == 2  # latest sample, not a sum
    assert report.commit_ms == pytest.approx(200.0)  # mean flush time
    assert report.max_event_time == datetime(2026, 1, 1, 12, 3, tzinfo=UTC)


def test_accumulator_ignores_missing_max_event_time() -> None:
    acc = MetricsAccumulator(900)
    acc.add(BatchReport(rows=1, max_event_time=None, lag_messages=0, commit_ms=1.0))
    report = acc.drain()
    assert report is not None
    assert report.max_event_time is None


def test_accumulator_flushes_only_after_interval() -> None:
    acc = MetricsAccumulator(900, now=0.0)
    assert not acc.should_flush(1_000.0)  # nothing pending
    acc.add(_report(rows=1, lag=0, commit_ms=1.0))
    assert not acc.should_flush(899.0)
    assert acc.should_flush(900.0)
    assert acc.pending


def test_accumulator_drain_resets_window_and_returns_none_when_empty() -> None:
    acc = MetricsAccumulator(900, now=0.0)
    acc.add(_report(rows=10, lag=0, commit_ms=5.0))
    assert acc.drain(now=5_000.0) is not None
    assert not acc.pending
    assert acc.drain() is None
    # Timer restarted at the drain point, not left at the old window start.
    acc.add(_report(rows=1, lag=0, commit_ms=1.0))
    assert not acc.should_flush(5_899.0)
    assert acc.should_flush(5_900.0)


def test_accumulator_rejects_non_positive_interval() -> None:
    with pytest.raises(ValueError, match="interval_s"):
        MetricsAccumulator(0)


def test_accumulator_accepts_timedelta_scale_interval() -> None:
    acc = MetricsAccumulator(timedelta(minutes=15).total_seconds(), now=0.0)
    acc.add(_report(rows=1, lag=0, commit_ms=1.0))
    assert acc.should_flush(901.0)
