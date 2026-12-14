"""Writes bot_decisions rows: why an automated or approved action was taken.

Shared by the /v1/trigger/* gateway (trigger_service) and the trade offer and inbox
approvals, which pass their own cursor so the audit row commits with their claim.
"""
import json
import logging
from contextlib import nullcontext
from typing import Optional

from opentelemetry import trace

from src.database import get_db_cursor

logger = logging.getLogger("BotDecisionService")


def record_bot_decision(
    *,
    tracking_id: str,
    bot_name: str,
    action: str,
    team_id: str,
    league_id: Optional[str] = None,
    target_player_id: Optional[str] = None,
    drop_player_id: Optional[str] = None,
    decision_inputs: Optional[dict] = None,
    cursor=None,
) -> None:
    """Records *why* an already-decided action happened (CORE-17/#35), separate from
    execution_log's whether-it-succeeded record. season/week are pulled out of
    decision_inputs into their own typed columns purely for cheap Grafana filtering.

    Fails OPEN, same philosophy as trigger_service.reject_internal_player_id: a DB hiccup logging
    the reasoning must never block the live action it describes. But fail-open is not
    fail-silent (#159): a dropped row logs at ERROR with the traceback and records the
    exception on the request span (plus a `bot_decision.write_failed` attribute), so a
    gap in the audit trail is visible in logs and Tempo. With an explicit cursor,
    participates in the caller's transaction and propagates failures instead.
    """
    # Approval callers supply their transaction: audit failure must roll back the claim.
    transaction_cursor = cursor
    inputs = decision_inputs or {}
    try:
        with (
            nullcontext(transaction_cursor)
            if transaction_cursor is not None
            else get_db_cursor()
        ) as cursor:
            cursor.execute(
                """
                INSERT INTO bot_decisions
                    (tracking_id, bot_name, action, team_id, league_id, season, week,
                     target_player_id, drop_player_id, inputs)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    tracking_id,
                    bot_name,
                    action,
                    team_id,
                    league_id,
                    inputs.get("season"),
                    inputs.get("week"),
                    target_player_id,
                    drop_player_id,
                    json.dumps(inputs),
                ),
            )
    except Exception as e:
        if transaction_cursor is not None:
            raise
        logger.error(
            f"Could not record bot_decisions row for tracking_id={tracking_id} ({bot_name}/{action}): {e}",
            exc_info=True,
        )
        # Span status stays OK on purpose - the live action itself succeeded (202). Guarded
        # because this runs after the AMQP publish committed: a telemetry error escaping
        # here would 500 the request and a retry would publish the action twice.
        try:
            span = trace.get_current_span()
            span.set_attribute("bot_decision.write_failed", True)
            span.record_exception(
                e,
                attributes={
                    "tracking_id": tracking_id,
                    "bot_name": bot_name,
                    "action": action,
                },
            )
        except Exception:
            logger.debug(
                "Could not mark bot_decisions write failure on the span", exc_info=True
            )
