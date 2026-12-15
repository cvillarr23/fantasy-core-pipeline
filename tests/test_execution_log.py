import logging
from unittest.mock import MagicMock, patch

from psycopg2.extras import Json

from src import execution_log


def _conn_with_cursor():
    cursor = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    ctx = MagicMock()
    ctx.__enter__.return_value = conn
    return ctx, cursor


def _rendered(statement) -> str:
    # as_string needs a real connection; the composed parts are enough to inspect.
    return repr(statement)


def test_writes_required_columns_only():
    ctx, cursor = _conn_with_cursor()
    with patch("src.execution_log.get_db_connection", return_value=ctx):
        execution_log.record_execution("t", "bot", "success")
    statement, params = cursor.execute.call_args.args
    assert params == ["t", "bot", "success"]
    text = _rendered(statement)
    assert "execution_log" in text
    for column in ("transaction_type", "bot_name", "status"):
        assert column in text


def test_extra_columns_become_identifiers_and_params_in_order():
    ctx, cursor = _conn_with_cursor()
    with patch("src.execution_log.get_db_connection", return_value=ctx):
        execution_log.record_execution(
            "t", "bot", "failure", error_message="boom", league_id="L1", season=2026
        )
    statement, params = cursor.execute.call_args.args
    assert params == ["t", "bot", "failure", "boom", "L1", 2026]
    assert "league_id" in _rendered(statement)


def test_dict_values_are_stored_as_json():
    ctx, cursor = _conn_with_cursor()
    with patch("src.execution_log.get_db_connection", return_value=ctx):
        execution_log.record_execution("t", "bot", "success", outcome_details={"a": 1})
    params = cursor.execute.call_args.args[1]
    assert isinstance(params[-1], Json)
    assert params[-1].adapted == {"a": 1}


def test_jsonb_columns_store_lists_as_json_and_other_columns_pass_through():
    ctx, cursor = _conn_with_cursor()
    with patch("src.execution_log.get_db_connection", return_value=ctx):
        execution_log.record_execution(
            "t", "bot", "success", counter_offer=[{"id": 1}], error_message="x", outcome_details=None
        )
    params = cursor.execute.call_args.args[1]
    assert isinstance(params[3], Json) and params[3].adapted == [{"id": 1}]
    assert params[4] == "x"
    assert params[5] is None


def test_unknown_column_is_rejected_without_touching_the_database(caplog):
    with patch("src.execution_log.get_db_connection") as get_conn, caplog.at_level(logging.ERROR):
        execution_log.record_execution("t", "bot", "success", evil="x; DROP TABLE execution_log")
    get_conn.assert_not_called()
    assert "unknown execution_log columns" in caplog.text


def test_database_failure_is_logged_not_raised(caplog):
    with patch(
        "src.execution_log.get_db_connection", side_effect=RuntimeError("db down")
    ), caplog.at_level(logging.ERROR):
        execution_log.record_execution("t", "bot", "failure", error_message="x")
    assert "Failed to record" in caplog.text
