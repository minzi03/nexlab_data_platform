"""
Structured logging module using structlog.

Provides consistent, JSON-formatted logging across all ETL jobs.
Logs include timestamp, level, job name, and structured context.
"""

import sys

import structlog


def get_logger(job_name: str) -> structlog.BoundLogger:
    """
    Create a structured logger bound to a specific job name.

    Output format: JSON with timestamp, level, event, and job context.
    This makes logs machine-parseable and suitable for observability.
    """
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.StackInfoRenderer(),
            structlog.dev.set_exc_info,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            structlog.get_config()["wrapper_class"].level
            if hasattr(structlog.get_config().get("wrapper_class", None), "level")
            else 0
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )

    return structlog.get_logger(job_name=job_name)
