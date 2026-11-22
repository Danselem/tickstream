"""Unit tests for the micro-batch accumulator (no I/O, explicit clock)."""

from datetime import UTC, datetime
from decimal import Decimal
from time import monotonic
from typing import Any

import pytest

from pipeline.common.config import Settings
from pipeline.common.models import TickerEvent, TradeEvent
from pipeline.consumer.batcher import Batcher, TradeBatcher
from pipeline.consumer.run import build_batcher


def _event(trade_id: int) -> TradeEvent:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return TradeEvent(
        symbol="XRPUSDT",
        trade_id=trade_id,
        price=Decimal("0.5"),
        quantity=Decimal("1"),
        event_time=now,
        ingest_time=now,
        is_buyer_maker=False,
    )


def _ticker_event() -> TickerEvent:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return TickerEvent(
        symbol="XRPUSDT",
        event_time=now,
        ingest_time=now,
        last_price=Decimal("0.5"),
        last_quantity=Decimal("1"),
        bid_price=Decimal("0.49"),
        bid_quantity=Decimal("10"),
        ask_price=Decimal("0.51"),
        ask_quantity=Decimal("10"),
        open_24h=Decimal("0.5"),
        high_24h=Decimal("0.6"),
        low_24h=Decimal("0.4"),
        volume_24h=Decimal("1000"),
        quote_volume_24h=Decimal("500"),
        trade_count_24h=42,
    )


def test_flushes_on_size() -> None:
    batcher = TradeBatcher(max_rows=2, interval_s=999)
    batcher.add(_event(1))
    assert not batcher.should_flush(0.0)
    batcher.add(_event(2))
    assert batcher.should_flush(0.0)
    assert [e.trade_id for e in batcher.drain()] == [1, 2]
    assert len(batcher) == 0


def test_flushes_on_interval_only_when_non_empty() -> None:
    batcher = TradeBatcher(max_rows=1000, interval_s=60)
    born = monotonic()
    assert not batcher.should_flush(born + 59.0)  # empty window never flushes
    batcher.add(_event(1))
    assert not batcher.should_flush(born + 59.0)
    assert batcher.should_flush(born + 61.0)


def test_drain_of_empty_window_returns_empty() -> None:
    assert TradeBatcher(max_rows=10, interval_s=60).drain() == []


def test_window_starts_after_flush_not_drain() -> None:
    """Regression (Oct 2026): a flush slower than the interval must not leave the
    next window already expired, which flushed every following batch at 1 row."""
    batcher = TradeBatcher(max_rows=10_000, interval_s=45)
    batcher.start_window(0.0)
    batcher.add(_event(1))
    assert batcher.should_flush(45.0)  # first window elapsed
    batcher.drain()  # simulate a slow write; window must NOT reset here

    # The caller restarts the window only after the flush completes (at t=85).
    batcher.start_window(85.0)
    batcher.add(_event(2))
    assert not batcher.should_flush(86.0)  # fresh window: 1 s is not enough
    assert batcher.should_flush(130.0)  # a full interval later


def test_rejects_invalid_config() -> None:
    with pytest.raises(ValueError, match="max_rows"):
        TradeBatcher(max_rows=0, interval_s=60)
    with pytest.raises(ValueError, match="interval_s"):
        TradeBatcher(max_rows=10, interval_s=0)


def test_build_batcher_uses_per_stream_row_caps() -> None:
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        batch_max_rows=3,
        batch_interval_s=100,
        ticker_batch_max_rows=2,
        ticker_batch_interval_s=200,
    )
    trades: Batcher[Any] = build_batcher(settings, "trades")
    trades.add(_event(1))
    trades.add(_event(2))
    assert not trades.should_flush(0.0)
    trades.add(_event(3))
    assert trades.should_flush(0.0)

    tickers: Batcher[Any] = build_batcher(settings, "ticker")
    tickers.add(_ticker_event())
    assert not tickers.should_flush(0.0)
    tickers.add(_ticker_event())
    assert tickers.should_flush(0.0)


def test_build_batcher_uses_per_stream_intervals() -> None:
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        batch_max_rows=10_000,
        batch_interval_s=100,
        ticker_batch_max_rows=10_000,
        ticker_batch_interval_s=200,
    )
    trades: Batcher[Any] = build_batcher(settings, "trades")
    trades.start_window(0.0)
    trades.add(_event(1))
    assert trades.should_flush(150.0)

    tickers: Batcher[Any] = build_batcher(settings, "ticker")
    tickers.start_window(0.0)
    tickers.add(_ticker_event())
    assert not tickers.should_flush(150.0)
    assert tickers.should_flush(200.0)
