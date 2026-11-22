"""Bronze writer tests against an offline SQL catalog (no AWS, no Kafka).

The replay test is the guardrail for the known PyIceberg partitioned-upsert
regression (issue #3758): writing the same batch twice must not duplicate rows.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
from pyiceberg.expressions import GreaterThanOrEqual, LessThanOrEqual

from pipeline.common.config import Settings
from pipeline.common.iceberg import (
    BRONZE_ARROW_SCHEMA,
    BRONZE_KEYS,
    BRONZE_TABLE,
    TICKER_ARROW_SCHEMA,
    TICKER_TABLE,
    _upsert_rows,
    ensure_bronze_table,
    events_to_arrow,
    load_lake_catalog,
    tickers_to_arrow,
)
from pipeline.common.models import TickerEvent, TradeEvent
from pipeline.consumer.bronze_writer import BronzeWriter, TickerWriter

NAMESPACE = "testdb"


def _settings() -> Settings:
    return Settings(catalog_type="sql", glue_database=NAMESPACE)


def _event(trade_id: int, at: datetime | None = None) -> TradeEvent:
    event_time = at or datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    return TradeEvent(
        symbol="XRPUSDT",
        trade_id=trade_id,
        price=Decimal("0.52130"),
        quantity=Decimal("150.5"),
        event_time=event_time,
        ingest_time=event_time,
        is_buyer_maker=False,
    )


def _catalog(tmp_path: Path) -> tuple[Catalog, Settings]:
    settings = _settings()
    catalog = load_lake_catalog(settings, tmp_path)
    try:
        catalog.create_namespace(NAMESPACE)
    except NamespaceAlreadyExistsError:
        pass
    return catalog, settings


def test_ensure_bronze_table_is_idempotent(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    first = ensure_bronze_table(catalog, settings.glue_database)
    second = ensure_bronze_table(catalog, settings.glue_database)
    assert first.metadata.location == second.metadata.location


def test_arrow_conversion_matches_bronze_schema() -> None:
    arrow = events_to_arrow([_event(1), _event(2)])
    assert arrow.num_rows == 2
    assert arrow.schema == BRONZE_ARROW_SCHEMA


def test_replay_does_not_duplicate_rows(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    events = [_event(trade_id) for trade_id in range(5)]
    assert writer.write(events) == 5
    assert writer.write(events) == 0  # replay appends nothing (no empty commit)
    table = catalog.load_table(f"{NAMESPACE}.{BRONZE_TABLE}")
    rows = table.scan().to_arrow()
    assert rows.num_rows == 5
    assert sorted(r["trade_id"] for r in rows.to_pylist()) == [0, 1, 2, 3, 4]


def test_partial_overlap_appends_only_new_rows(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    assert writer.write([_event(trade_id) for trade_id in range(5)]) == 5
    assert writer.write([_event(trade_id) for trade_id in range(3, 8)]) == 3
    table = catalog.load_table(f"{NAMESPACE}.{BRONZE_TABLE}")
    assert table.scan().to_arrow().num_rows == 8


def test_within_batch_duplicates_written_once(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    events = [_event(1), _event(2), _event(1)]  # same key twice in one batch
    assert writer.write(events) == 2
    table = catalog.load_table(f"{NAMESPACE}.{BRONZE_TABLE}")
    assert table.scan().to_arrow().num_rows == 2


def test_writer_rejects_empty_batch(tmp_path: Path) -> None:
    _, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    with pytest.raises(ValueError, match="empty batch"):
        writer.write([])


def test_cross_replica_replay_does_not_duplicate_rows(tmp_path: Path) -> None:
    """A second replica's cached handle must see the first replica's commits.

    Reproduces the Oct 2026 duplication bug: with 3 consumer replicas, a batch
    replayed after a rebalance was re-appended because the replaying replica's
    cached Table metadata predated the original write (ADR-015)."""
    catalog, settings = _catalog(tmp_path)
    replica_a = BronzeWriter(settings, tmp_path)
    replica_b = BronzeWriter(settings, tmp_path)  # handle loaded before A writes
    events = [_event(trade_id) for trade_id in range(5)]
    assert replica_a.write(events) == 5
    assert replica_b.write(events) == 0  # replay appends nothing
    table = catalog.load_table(f"{NAMESPACE}.{BRONZE_TABLE}")
    assert table.scan().to_arrow().num_rows == 5


def test_out_of_order_window_replay_appends_nothing(tmp_path: Path) -> None:
    """An older window replayed after a newer one must still dedupe on itself."""
    _, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    early = [_event(trade_id, at=base) for trade_id in range(3)]
    late = [_event(trade_id, at=base + timedelta(minutes=10)) for trade_id in range(3, 6)]
    assert writer.write(late) == 3
    assert writer.write(early) == 3
    assert writer.write(early) == 0


def test_batch_spanning_midnight_replays_without_duplicates(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    writer = BronzeWriter(settings, tmp_path)
    events = [
        _event(1, at=datetime(2026, 1, 1, 23, 59, 59, tzinfo=UTC)),
        _event(2, at=datetime(2026, 1, 2, 0, 0, 1, tzinfo=UTC)),
    ]
    assert writer.write(events) == 2
    assert writer.write(events) == 0
    assert catalog.load_table(f"{NAMESPACE}.{BRONZE_TABLE}").scan().to_arrow().num_rows == 2


def test_upsert_scan_is_bounded_to_batch_event_time() -> None:
    """Dedup reads the batch's range + margin, not the whole event day (ADR-031)."""
    batch = events_to_arrow([_event(1)])
    table = MagicMock()
    refreshed = MagicMock()
    table.refresh.return_value = refreshed
    refreshed.scan.return_value.to_arrow.return_value = BRONZE_ARROW_SCHEMA.empty_table().select(
        BRONZE_KEYS
    )
    margin = timedelta(seconds=60)

    assert _upsert_rows(table, batch, BRONZE_KEYS, margin) == 1

    time_window = refreshed.scan.call_args.kwargs["row_filter"].left
    assert isinstance(time_window.left, GreaterThanOrEqual)
    assert isinstance(time_window.right, LessThanOrEqual)
    lower = datetime.fromtimestamp(time_window.left.value.value / 1_000_000, tz=UTC).replace(
        tzinfo=None
    )
    upper = datetime.fromtimestamp(time_window.right.value.value / 1_000_000, tz=UTC).replace(
        tzinfo=None
    )
    event_time = datetime(2026, 1, 1, 12, 0, 0)
    assert lower == event_time - margin
    assert upper == event_time + margin
    assert upper - lower < timedelta(minutes=5)  # far less than a day


def _ticker(event_time: datetime) -> TickerEvent:
    return TickerEvent(
        symbol="XRPUSDT",
        event_time=event_time,
        ingest_time=event_time,
        last_price=Decimal("0.5230"),
        last_quantity=Decimal("10.5"),
        bid_price=Decimal("0.5229"),
        bid_quantity=Decimal("1200"),
        ask_price=Decimal("0.5231"),
        ask_quantity=Decimal("900"),
        open_24h=Decimal("0.5218"),
        high_24h=Decimal("0.5300"),
        low_24h=Decimal("0.5150"),
        volume_24h=Decimal("125000.5"),
        quote_volume_24h=Decimal("65123.4"),
        trade_count_24h=4321,
    )


def test_ticker_replay_does_not_duplicate_snapshots(tmp_path: Path) -> None:
    catalog, settings = _catalog(tmp_path)
    writer = TickerWriter(settings, tmp_path)
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    events = [_ticker(base.replace(second=second)) for second in range(3)]
    assert writer.write(events) == 3
    assert writer.write(events) == 0
    rows = catalog.load_table(f"{NAMESPACE}.{TICKER_TABLE}").scan().to_arrow()
    assert rows.num_rows == 3
    assert tickers_to_arrow(events).schema == TICKER_ARROW_SCHEMA
