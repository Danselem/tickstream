"""Structured (JSON) logging. No `print` anywhere in the pipeline."""

import logging
import sys
from typing import TextIO

import structlog


def configure_logging(level: str = "INFO", stream: TextIO | None = None) -> None:
    """Configure stdlib + structlog for JSON output. Idempotent.

    Docker captures stdout and stderr, so the default stays stdout. CLIs that emit
    machine-readable output on stdout pass ``sys.stderr`` to keep the two apart.
    """
    output = stream or sys.stdout
    logging.basicConfig(stream=output, level=level.upper(), force=True)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(output),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a bound structlog logger for the given component name."""
    logger: structlog.stdlib.BoundLogger = structlog.get_logger(name)
    return logger
