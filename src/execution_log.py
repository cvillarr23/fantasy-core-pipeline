"""One best-effort writer for the ``execution_log`` table.

Mirrors fantasy-browser-worker's ``src/db/execution_log.js`` ``recordExecution``: a logging
hiccup must never fail the job whose outcome is being recorded, so every error is logged and
swallowed.
"""
import logging
from typing import Any

from psycopg2 import sql
from psycopg2.extras import Json

from src.database import get_db_connection

logger = logging.getLogger("ExecutionLog")

# Columns a caller may pass besides the three required ones (see the DDL in src/models.py).
# Column names become SQL identifiers, so only these are accepted.
EXECUTION_LOG_COLUMNS = frozenset({
    "duration_ms",
    "error_message",
    "trace_id",
    "league_id",
    "season",
    "player_id",
    "player_name",
    "round_number",
    "offering_team_id",
    "counter_offer",
    "dry_run",
    "outcome_details",
})
# Wrapped in Json so a list or scalar is stored as JSON, not adapted to a Postgres ARRAY.
JSONB_COLUMNS = frozenset({"counter_offer", "outcome_details"})


def record_execution(transaction_type: str, bot_name: str, status: str, **extra_columns: Any) -> None:
    """Insert one ``execution_log`` row; never raises.

    ``extra_columns`` must be names in ``EXECUTION_LOG_COLUMNS``. Values for the JSONB columns
    are stored as JSON, whatever their type. An unknown column drops the row (logged) rather
    than raising.
    """
    try:
        unknown = sorted(set(extra_columns) - EXECUTION_LOG_COLUMNS)
        if unknown:
            logger.error(
                "Not recording %s execution for %s: unknown execution_log columns %s",
                transaction_type, bot_name, unknown,
            )
            return
        columns = {
            "transaction_type": transaction_type,
            "bot_name": bot_name,
            "status": status,
            **extra_columns,
        }
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(_insert_statement(columns), [_adapt(name, value) for name, value in columns.items()])
    except Exception as error:
        logger.error("Failed to record %s execution for %s: %s", transaction_type, bot_name, error)


def _insert_statement(columns: dict) -> sql.Composed:
    return sql.SQL("INSERT INTO execution_log ({}) VALUES ({})").format(
        sql.SQL(", ").join(sql.Identifier(name) for name in columns),
        sql.SQL(", ").join(sql.Placeholder() for _ in columns),
    )


def _adapt(name: str, value: Any) -> Any:
    return Json(value) if name in JSONB_COLUMNS and value is not None else value
