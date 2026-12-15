"""Shared wrapper for CronJob entrypoints.

``run_job`` sets up tracing and trace-aware logging, times the handler and writes one
``execution_log`` row for the outcome (``src/execution_log.py``), so every entrypoint
reports the same way: ``sys.exit(run_job("vorp-matrix", main))``.
"""
import logging
import time
from typing import Callable, Optional

from opentelemetry import trace

from src.execution_log import record_execution
from src.telemetry import configure_trace_logging, configure_tracing

logger = logging.getLogger("Job")

TRANSACTION_TYPE = "cron_job"


def run_job(service_name: str, handler: Callable[[], Optional[int]]) -> int:
    """Run ``handler`` and record its outcome; returns the process exit code.

    A handler returns ``None``/``0`` for success or a non-zero exit code. An exception is
    recorded as a failure and then re-raised, so the caller keeps the traceback and any
    enclosing run scope still sees the failure.
    """
    configure_tracing(service_name)
    configure_trace_logging()
    started = time.monotonic()
    try:
        code = _exit_code(handler())
    except Exception as error:
        logger.exception("%s failed", service_name)
        _record(service_name, "failure", started, str(error))
        raise
    if code:
        _record(service_name, "failure", started, f"exit code {code}")
    else:
        _record(service_name, "success", started)
    return code


def _exit_code(result: Optional[int]) -> int:
    return result or 0


def _record(service_name: str, status: str, started: float, error_message: str = None) -> None:
    record_execution(
        TRANSACTION_TYPE,
        service_name,
        status,
        duration_ms=int((time.monotonic() - started) * 1000),
        error_message=error_message,
        trace_id=_current_trace_id(),
    )


def _current_trace_id() -> Optional[str]:
    context = trace.get_current_span().get_span_context()
    return format(context.trace_id, "032x") if context.is_valid else None
