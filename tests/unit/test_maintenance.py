"""Maintenance: statement order/content, retention and failure isolation."""

from pipeline.common.config import Settings
from pipeline.scheduler.maintenance import (
    MAINTENANCE_TABLES,
    RETENTION_TABLES,
    build_statements,
    run_maintenance,
)


def _settings(**overrides: object) -> Settings:
    return Settings(catalog_type="sql", glue_database="testdb", **overrides)  # type: ignore[arg-type]


def test_build_statements_optimize_then_vacuum_per_table() -> None:
    statements = build_statements("tickstream")
    assert len(statements) == len(MAINTENANCE_TABLES) * 2
    for index, table in enumerate(MAINTENANCE_TABLES):
        assert statements[index * 2] == (
            table,
            f"OPTIMIZE tickstream.{table} REWRITE DATA USING BIN_PACK",
        )
        assert statements[index * 2 + 1] == (table, f"VACUUM tickstream.{table}")


def test_ops_tables_are_compacted() -> None:
    tables = {table for table, _ in build_statements("tickstream")}
    assert {
        "pipeline_metrics",
        "quality_results",
        "integrity_results",
        "layer_counts",
        "symbol_freshness",
        "malformed_events",
    } <= tables


def test_retention_is_off_by_default() -> None:
    assert not any(sql.startswith("DELETE") for _, sql in build_statements("tickstream"))


def test_retention_deletes_only_bronze_before_compaction() -> None:
    statements = build_statements("tickstream", retention_days=90)
    deletes = [(table, sql) for table, sql in statements if sql.startswith("DELETE")]
    assert [table for table, _ in deletes] == list(RETENTION_TABLES)
    assert deletes[0][1] == (
        "DELETE FROM tickstream.bronze_trades WHERE event_time < current_date - interval '90' day"
    )
    # DELETE must directly precede that table's OPTIMIZE/VACUUM.
    for index, (table, sql) in enumerate(statements):
        if sql.startswith("DELETE"):
            next_table, next_sql = statements[index + 1]
            assert next_table == table
            assert next_sql.startswith("OPTIMIZE")


def test_run_maintenance_all_ok() -> None:
    executed: list[str] = []
    outcomes = run_maintenance(_settings(), executor=executed.append)
    assert len(outcomes) == len(MAINTENANCE_TABLES) * 2
    assert all(outcome.ok and outcome.error is None for outcome in outcomes)
    assert executed == [sql for _, sql in build_statements("testdb")]


def test_run_maintenance_applies_configured_retention() -> None:
    executed: list[str] = []
    run_maintenance(_settings(bronze_retention_days=30), executor=executed.append)
    assert any("interval '30' day" in sql for sql in executed)


def test_run_maintenance_isolates_failures() -> None:
    def flaky(sql: str) -> None:
        if sql.startswith("VACUUM"):
            raise RuntimeError("boom")

    outcomes = run_maintenance(_settings(), executor=flaky)
    assert [outcome.ok for outcome in outcomes] == [True, False] * len(MAINTENANCE_TABLES)
    assert all("boom" in (outcome.error or "") for outcome in outcomes if not outcome.ok)
