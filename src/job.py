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
    """Run ``handler`` in a ``service_name`` span and record its outcome; returns the
    process exit code.

    A handler returns ``None``/``0`` for success or a non-zero exit code, or calls
    ``sys.exit``, which is recorded the same way and then re-raised. An exception is recorded
    as a failure and then re-raised, so the caller keeps the traceback and any enclosing run
    scope still sees the failure. The row is written inside the span, so its ``trace_id``
    links to the run's trace.
    """
    tracer = configure_tracing(service_name)
    configure_trace_logging()
    started = time.monotonic()
    with tracer.start_as_current_span(service_name):
        try:
            code = _exit_code(handler())
        except SystemExit as exit_:
            code = _system_exit_code(exit_)
            _record_code(service_name, started, code)
            raise
        except Exception as error:
            logger.exception("%s failed", service_name)
            _record(service_name, "failure", started, str(error))
            raise
        _record_code(service_name, started, code)
    return code


def _record_code(service_name: str, started: float, code: int) -> None:
    if code:
        _record(service_name, "failure", started, f"exit code {code}")
    else:
        _record(service_name, "success", started)


def _system_exit_code(exit_: SystemExit) -> int:
    # sys.exit("message") exits with status 1, like an uncaught error.
    if exit_.code is None:
        return 0
    return exit_.code if isinstance(exit_.code, int) else 1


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
