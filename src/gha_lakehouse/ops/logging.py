"""Structured JSON logging (structlog) shared by the CLI and job entrypoints."""

from __future__ import annotations

import logging
import sys
import uuid

import structlog


def configure_logging(level: str = "INFO", *, json: bool = True) -> None:
    """Configure structlog once per process. JSON by default so job output is greppable."""
    renderer: structlog.typing.Processor = (
        structlog.processors.JSONRenderer() if json else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.getLevelName(level.upper())),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=True,
    )


def new_run_id() -> str:
    """Short unique id bound to every log line of one run."""
    return uuid.uuid4().hex[:12]


def bind_run(run_id: str | None = None, **fields: object) -> str:
    """Bind run_id (and extra fields) to the logging context; returns the run_id."""
    rid = run_id or new_run_id()
    structlog.contextvars.bind_contextvars(run_id=rid, **fields)
    return rid
