from unittest.mock import MagicMock, patch

import pytest

from src import job


@pytest.fixture
def mocks():
    manager = MagicMock()
    with patch("src.job.configure_tracing", manager.configure_tracing), \
         patch("src.job.configure_trace_logging", manager.configure_trace_logging), \
         patch("src.job.record_execution", manager.record_execution):
        yield manager


def _recorded(mocks):
    mocks.record_execution.assert_called_once()
    return mocks.record_execution.call_args


def test_success_records_and_returns_zero(mocks):
    assert job.run_job("svc", lambda: None) == 0
    call = _recorded(mocks)
    assert call.args == (job.TRANSACTION_TYPE, "svc", "success")
    assert isinstance(call.kwargs["duration_ms"], int)
    assert call.kwargs["error_message"] is None


def test_zero_return_is_success(mocks):
    assert job.run_job("svc", lambda: 0) == 0
    assert _recorded(mocks).args[2] == "success"


def test_nonzero_return_is_failure_and_passed_through(mocks):
    assert job.run_job("svc", lambda: 3) == 3
    call = _recorded(mocks)
    assert call.args[2] == "failure"
    assert call.kwargs["error_message"] == "exit code 3"


def test_exception_is_recorded_then_reraised(mocks):
    def boom():
        raise ValueError("kaput")

    with pytest.raises(ValueError, match="kaput"):
        job.run_job("svc", boom)
    call = _recorded(mocks)
    assert call.args[2] == "failure"
    assert call.kwargs["error_message"] == "kaput"


def test_tracing_is_configured_before_the_handler_runs(mocks):
    job.run_job("svc", lambda: mocks.handler())
    names = [c[0] for c in mocks.mock_calls]
    assert names.index("configure_tracing") < names.index("handler")
    assert names.index("configure_trace_logging") < names.index("handler")
    mocks.configure_tracing.assert_called_once_with("svc")


def test_trace_id_is_recorded_inside_an_active_span(mocks):
    from opentelemetry.sdk.trace import TracerProvider

    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("run"):
        job.run_job("svc", lambda: None)
    trace_id = _recorded(mocks).kwargs["trace_id"]
    assert len(trace_id) == 32


def test_no_trace_id_without_an_active_span(mocks):
    job.run_job("svc", lambda: None)
    assert _recorded(mocks).kwargs["trace_id"] is None


def test_sys_exit_is_recorded_then_reraised(mocks):
    def exits():
        raise SystemExit(2)

    with pytest.raises(SystemExit):
        job.run_job("svc", exits)
    call = _recorded(mocks)
    assert call.args[2] == "failure"
    assert call.kwargs["error_message"] == "exit code 2"


def test_sys_exit_zero_is_success(mocks):
    with pytest.raises(SystemExit):
        job.run_job("svc", lambda: (_ for _ in ()).throw(SystemExit(0)))
    assert _recorded(mocks).args[2] == "success"


def test_run_job_opens_its_own_span_so_the_row_has_a_trace_id(mocks):
    from opentelemetry.sdk.trace import TracerProvider

    mocks.configure_tracing.return_value = TracerProvider().get_tracer("test")
    job.run_job("svc", lambda: None)
    assert len(_recorded(mocks).kwargs["trace_id"]) == 32
