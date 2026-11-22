"""Ops metrics writer: appends consumer observability rows to the ops tables.

`pipeline_metrics` is append-only by design. The consumer calls it *after* the
offset commit, so a crash in that window loses one metrics row (a gap, never a
duplicate). Metrics are informational — bronze correctness is unaffected.

`malformed_events` records payloads that failed validation (ADR-035). The
consumer commits past them, so without this row the data would be unrecoverable.
"""

from datetime import UTC, datetime
from pathlib import Path

from pyiceberg.table import Table

from pipeline.common.config import Settings
from pipeline.common.iceberg import (
    append_arrow,
    ensure_ops_tables,
    load_lake_catalog,
    malformed_event_to_arrow,
    metrics_to_arrow,
)
from pipeline.common.logging import get_logger
from pipeline.common.models import BatchReport, MalformedEvent

logger = get_logger("consumer.ops")


class OpsWriter:
    """Owns the consumer ops table handles; appends metrics and dropped payloads."""

    def __init__(self, settings: Settings, warehouse_dir: Path | None = None) -> None:
        catalog = load_lake_catalog(settings, warehouse_dir)
        tables = ensure_ops_tables(catalog, settings.glue_database)
        self._table: Table = tables.metrics
        self._malformed: Table = tables.malformed
        logger.info(
            "ops_metrics_ready",
            table=f"{settings.glue_database}.pipeline_metrics",
        )

    def append_metrics(self, report: BatchReport) -> None:
        """Append one aggregated BatchReport row. Failures are logged by the caller."""
        append_arrow(self._table, metrics_to_arrow(report, datetime.now(UTC)))

    def append_malformed(self, event: MalformedEvent) -> None:
        """Append one dropped payload. Failures are logged by the caller."""
        append_arrow(self._malformed, malformed_event_to_arrow(event))
