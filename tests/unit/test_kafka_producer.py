"""Producer config and full-buffer handling (no broker)."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from pipeline.common.config import Settings
from pipeline.common.models import TradeEvent
from pipeline.producer import kafka_producer as module
from pipeline.producer.kafka_producer import (
    BATCH_SIZE_BYTES,
    BUFFER_FLUSH_TIMEOUT_S,
    LINGER_MS,
    TOPIC_RETENTION_BYTES,
    EventProducer,
)


def _event() -> TradeEvent:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return TradeEvent(
        symbol="XRPUSDT",
        trade_id=1,
        price=Decimal("0.5"),
        quantity=Decimal("1"),
        event_time=now,
        ingest_time=now,
        is_buyer_maker=False,
    )


class _FakeProducer:
    """Fails the first `failures` produce calls with BufferError."""

    def __init__(self, config: dict[str, object], failures: int = 0) -> None:
        self.config = config
        self.failures = failures
        self.calls = 0
        self.flushes: list[float] = []

    def produce(self, *args: object, **kwargs: object) -> None:
        self.calls += 1
        if self.calls <= self.failures:
            raise BufferError("queue full")

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float = 30.0) -> int:
        self.flushes.append(timeout)
        return 0

    def __len__(self) -> int:
        return 1


@pytest.fixture
def fake_producer(monkeypatch: pytest.MonkeyPatch) -> _FakeProducer:
    fake = _FakeProducer({})

    def _factory(config: dict[str, object]) -> _FakeProducer:
        fake.config = config
        return fake

    monkeypatch.setattr(module, "Producer", _factory)
    return fake


def test_producer_config_batches_requests(fake_producer: _FakeProducer) -> None:
    EventProducer(Settings(), topic="trades.raw")
    assert fake_producer.config["linger.ms"] == LINGER_MS
    assert fake_producer.config["batch.size"] == BATCH_SIZE_BYTES
    assert fake_producer.config["enable.idempotence"] is True


def test_full_buffer_flushes_and_retries(fake_producer: _FakeProducer) -> None:
    fake_producer.failures = 1
    producer = EventProducer(Settings(), topic="trades.raw")
    producer.produce(_event())
    assert fake_producer.calls == 2
    assert fake_producer.flushes == [BUFFER_FLUSH_TIMEOUT_S]


def test_persistent_full_buffer_drops_without_raising(fake_producer: _FakeProducer) -> None:
    fake_producer.failures = 99
    producer = EventProducer(Settings(), topic="trades.raw")
    producer.produce(_event())  # must not tear down the caller
    assert fake_producer.calls == 2


def test_ensure_topic_caps_retention_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    created: dict[str, object] = {}

    class _Topic:
        def __init__(self, name: str, **kwargs: object) -> None:
            created["name"] = name
            created.update(kwargs)

    class _Admin:
        def __init__(self, config: dict[str, object]) -> None:
            pass

        def create_topics(self, topics: list[object]) -> dict[str, object]:
            return {}

    monkeypatch.setattr(module, "Producer", lambda config: _FakeProducer(config))
    monkeypatch.setattr(module, "NewTopic", _Topic)
    monkeypatch.setattr(module, "AdminClient", _Admin)

    EventProducer(Settings(), topic="trades.raw").ensure_topic()

    config = created["config"]
    assert isinstance(config, dict)
    assert config["retention.bytes"] == str(TOPIC_RETENTION_BYTES)
    assert "retention.ms" in config
