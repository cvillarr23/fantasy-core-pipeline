"""Accepts /v1/trigger/* actions: validates them, persists them, then delivers them.

`src/api/routes.py` parses the payload and maps the exceptions below to status codes. Every
accepted action goes through `accept_durable`, in this order: persist to the activity outbox
(which owns idempotency), link the calling run, record bot_decisions, then try one delivery.
A delivery failure leaves the action queued for the activity runner, except for a draft
target, which reports 503 so the caller retries while the pick clock runs.
"""
import logging
import os
import time
import uuid
from typing import Optional

from opentelemetry import propagate

from src.database import get_db_cursor, get_redis_client
from src.queue_contracts import DRAFT_TARGETS, LINEUP_UPDATES, WAIVER_ACTIONS
from src.schemas.triggers import (
    DraftPickTriggerPayload,
    IrMoveInstruction,
    LineupTriggerPayload,
    SlotMoveInstruction,
    WaiverTriggerPayload,
)
from src.services.bot_decision_service import record_bot_decision

logger = logging.getLogger("TriggerService")

# bot_decisions.action per IR entry kind. An IR move promotes nobody, so its row has no drop.
IR_MOVE_ACTIONS = {"ir": "lineup_ir_move", "activate_ir": "lineup_ir_activate"}


class InternalPlayerIdError(ValueError):
    """A player id is an internal Sleeper players.player_id, not the ESPN id the worker needs."""


class PlayerRosteredElsewhereError(Exception):
    """The waiver target is on another manager's roster."""


class ChainedClaimNotAddOnlyError(ValueError):
    """A claim held behind an IR move also names a drop."""


class DependencyUnavailableError(Exception):
    """The IR move a claim waits on couldn't be read."""


class PickSlotFilledError(Exception):
    """The draft slot a target was for has already been picked."""


class PickDeadlinePassedError(Exception):
    """The draft target's expires_at passed before it could be queued."""


class TrackingUnavailableError(Exception):
    """The action couldn't be persisted, so nothing was queued."""


class DraftTargetUndeliveredError(Exception):
    """The draft target was persisted but its first delivery failed."""


def submit_lineup(payload: LineupTriggerPayload, run_id: Optional[str] = None) -> dict:
    for swap in payload.optimized_swaps:
        if isinstance(swap, (IrMoveInstruction, SlotMoveInstruction)):
            reject_internal_player_id(swap.player_id, swap.player_name)
            continue
        reject_internal_player_id(swap.drop_player_id, swap.drop_player_name)
        reject_internal_player_id(swap.add_player_id, swap.add_player_name)
    return accept_durable(LINEUP_UPDATES, payload, run_id=run_id)


def submit_waiver_claim(payload: WaiverTriggerPayload, run_id: Optional[str] = None) -> dict:
    """A claim with after_tracking_id is held behind that IR move instead of delivered.
    Raises DependencyNotFoundError / DependencyRejectedError (activity_service) for a
    chained claim whose IR move can't make room."""
    depends_on = ir_move_to_wait_for(payload) if payload.after_tracking_id else None
    reject_internal_player_id(payload.player_id, payload.name)
    if payload.drop_player_id:
        reject_internal_player_id(payload.drop_player_id)
    reject_player_rostered_elsewhere(payload)
    return accept_durable(WAIVER_ACTIONS, payload, depends_on=depends_on, run_id=run_id)


def submit_draft_pick(payload: DraftPickTriggerPayload, run_id: Optional[str] = None) -> dict:
    reject_internal_player_id(payload.player_id, payload.name)
    if pick_slot_already_filled(payload.league_id, payload.pick_number):
        raise PickSlotFilledError("The targeted pick slot has already been filled.")
    if payload.expires_at is not None and time.time() >= payload.expires_at:
        raise PickDeadlinePassedError("Pick deadline passed before the target could be queued.")
    return accept_durable(DRAFT_TARGETS, payload, run_id=run_id)


def ir_move_to_wait_for(payload) -> str:
    """Checks the IR move an add-only claim is chained to, and returns its id. Unlike the
    other guards this fails CLOSED: a claim whose IR move can't be confirmed would land
    on a full roster, so it is refused rather than queued unheld."""
    from src.services.activity_service import (
        DependencyNotFoundError, DependencyRejectedError, require_ir_move,
    )

    if payload.drop_player_id:
        raise ChainedClaimNotAddOnlyError(
            "A claim chained to an IR move is add-only; omit drop_player_id."
        )
    try:
        return require_ir_move(payload.after_tracking_id, payload.team_id)
    except (DependencyNotFoundError, DependencyRejectedError):
        raise
    except Exception as exc:
        logger.exception("Could not load IR move %s", payload.after_tracking_id)
        raise DependencyUnavailableError(
            "Could not check the IR move this claim depends on."
        ) from exc


def reject_player_rostered_elsewhere(payload):
    """A player on another manager's roster can't be claimed; ESPN would only reject it
    later in the click bot. Our own team holding them is allowed through so a retried
    submission of an already-completed claim still dedupes to its original tracking id.
    Lookup failures fail open - the claim proceeds and the worker reports the outcome."""
    from datetime import datetime

    from src.ingestion.sync_league import refresh_rosters_if_stale
    from src.services.waiver_service import rostered_team_for_espn_id

    try:
        refresh_rosters_if_stale(int(os.getenv("CURRENT_YEAR", datetime.now().year)))
        owner = rostered_team_for_espn_id(payload.player_id)
    except Exception as exc:
        logger.warning(f"Could not verify waiver target ownership: {exc}")
        return
    if owner and owner != str(payload.team_id):
        raise PlayerRosteredElsewhereError(
            f"{payload.name} is on another team's roster. Propose a trade instead."
        )


NAME_SUFFIXES = {"jr", "sr", "ii", "iii", "iv", "v"}


def _normalized_name(value: str) -> str:
    """Collapse to comparable form: ESPN, Sleeper and DynastyProcess disagree on punctuation
    and generational suffixes ("A.J. Brown" / "AJ Brown", "Kenneth Walker III" / "Kenneth
    Walker"). Trailing suffix tokens are dropped, but never the only token left - "V" alone
    is somebody's whole name somewhere, and an empty string would match everything."""
    tokens = [
        "".join(ch for ch in token.casefold() if ch.isalnum())
        for token in value.split()
    ]
    tokens = [t for t in tokens if t]
    while len(tokens) > 1 and tokens[-1] in NAME_SUFFIXES:
        tokens.pop()
    return "".join(tokens)


def reject_internal_player_id(player_id: str, name: Optional[str] = None) -> None:
    """Guard against the id-namespace inversion that made auto-pick silently draft the wrong
    player. ESPN ids and Sleeper players.player_id values overlap numerically, so a mistake here
    is undetectable downstream - ESPN 12483 is Matthew Stafford, internal 12483 is Jack Bech.

    Existing in players.espn_id is NOT on its own sufficient to accept an id, which is the whole
    danger of the collision: 12483 is a real espn_id, so a caller meaning Jack Bech would sail
    through an existence check and draft Stafford. The payload's own name is the tiebreaker -
    the caller states who it believes it is acting on, so the two can be cross-checked.

    `name` is optional because not every id this guards has one available - a waiver claim's
    drop_player_id carries no name field in the wire contract. Without a name, the disambiguation
    step below is skipped entirely (there's nothing to cross-check), but the definite-wrong-
    namespace case - an id absent from players.espn_id but present as a players.player_id - is
    still decidable and still rejected regardless.

    Rejected: an id that is not an espn_id at all but is a known internal player_id - decidably
    the wrong namespace whatever the payload calls it - and (when a name is given) an id that is
    both, where the payload names the internal owner rather than the ESPN one.

    Allowed: an identity match; an id in neither column (players.espn_id is not resolved for every
    player, so a legitimate ESPN id for an uncovered player must stay draftable); and the
    genuinely ambiguous case, which is logged instead.
    """
    submitted = _normalized_name(name) if name is not None else None
    try:
        with get_db_cursor() as cursor:
            cursor.execute(
                "SELECT name FROM players WHERE espn_id = %s LIMIT 1;",
                (str(player_id),),
            )
            espn_match = cursor.fetchone()
            cursor.execute(
                "SELECT name FROM players WHERE player_id = %s LIMIT 1;",
                (str(player_id),),
            )
            internal_match = cursor.fetchone()
    except Exception as e:
        # Fail open: the click bot is the draft-day safety valve and a database blip must not
        # block a manual pick. The check is a guard against a caller bug, not an authz gate.
        logger.warning(
            f"Could not validate player id namespace for '{name}' ({player_id}): {e}"
        )
        return

    if espn_match and (
        submitted is None or _normalized_name(espn_match[0]) == submitted
    ):
        return

    # An id absent from players.espn_id but present as a players.player_id is the wrong namespace
    # regardless of the name attached to it: a typo in the payload does not make a Sleeper id an
    # ESPN one. Only when the id lives in BOTH namespaces (and a name was actually given) does the
    # name decide which was meant.
    if internal_match and (
        not espn_match
        or (submitted is not None and _normalized_name(internal_match[0]) == submitted)
    ):
        owner = internal_match[0]
        detail = (
            f"player_id '{player_id}' is {owner}'s internal Sleeper id, not an ESPN id. "
            f"The browser worker needs players.espn_id here, not players.player_id."
        )
        if espn_match:
            detail += (
                f" In ESPN's namespace that id is {espn_match[0]}, so this would have acted on "
                f"the wrong player rather than failing."
            )
        raise InternalPlayerIdError(detail)

    if espn_match:
        # The id is a real espn_id, the names disagree (or no name was given), and no internal
        # row claims the id at all. Most likely crosswalk or name-format drift rather than a
        # namespace error, and blocking a live action on a name mismatch is worse than allowing it.
        logger.warning(
            f"Payload names '{name}' but espn_id {player_id} maps to '{espn_match[0]}'. "
            f"Allowing - verify this acted on the intended player."
        )

    return


def pick_slot_already_filled(
    league_id: Optional[str], pick_number: Optional[int]
) -> bool:
    """Last-moment supersession check. hold_and_publish's cancel_event cannot interrupt an
    attempt already blocked inside requests.post, so the slot can be taken while the request
    is in flight; enqueueing then puts the click on a later team's pick. The listener writes
    last_processed_pick_number as it persists each pick, so the board answers this directly.

    Fails OPEN, like the idempotency claim: an unreachable Redis cannot prove the slot is
    gone, and a missed pick is the worse outcome.
    """
    if not league_id or pick_number is None:
        return False
    try:
        last_processed = get_redis_client().hget(
            f"draft:{league_id}:board", "last_processed_pick_number"
        )
        return last_processed is not None and int(last_processed) >= int(pick_number)
    except Exception as e:
        logger.warning(f"Could not check pick supersession for league {league_id}: {e}")
        return False


def accept_durable(queue, payload, depends_on=None, run_id=None):
    """Persists the action, then delivers it. With depends_on it is only persisted: the
    activity runner delivers it once that action is verified_complete, or cancels it."""
    from src.services.activity_service import create_action
    from src.services.activity_runner import publish_one

    body = payload.model_dump()
    carrier = {}
    propagate.inject(carrier)
    body["traceparent"] = carrier.get("traceparent")
    try:
        proposed_id = str(uuid.uuid4())
        identity = create_action(queue, body, proposed_id, depends_on=depends_on)
    except Exception as exc:
        logger.exception("Could not persist submission")
        raise TrackingUnavailableError(
            "Submission was not accepted. Durable tracking is unavailable."
        ) from exc
    if identity == proposed_id:
        if run_id:
            from src.services import run_log_service

            run_log_service.link("activity_action", [identity], "output", run_id=run_id)
        if queue == LINEUP_UPDATES:
            for swap in payload.optimized_swaps:
                if isinstance(swap, IrMoveInstruction):
                    action, target, drop = IR_MOVE_ACTIONS[swap.kind], swap.player_id, None
                elif isinstance(swap, SlotMoveInstruction):
                    action, target, drop = "lineup_slot_move", swap.player_id, None
                else:
                    action, target, drop = "lineup_swap", swap.add_player_id, swap.drop_player_id
                record_bot_decision(
                    tracking_id=identity,
                    bot_name="lineup_bot",
                    action=action,
                    team_id=payload.team_id,
                    target_player_id=target,
                    drop_player_id=drop,
                    decision_inputs=swap.decision_inputs,
                )
        else:
            record_bot_decision(
                tracking_id=identity,
                bot_name="waiver_sniper"
                if queue == WAIVER_ACTIONS
                else "draft_clicker",
                action="waiver_claim" if queue == WAIVER_ACTIONS else "draft_pick",
                team_id=payload.team_id,
                target_player_id=payload.player_id,
                drop_player_id=getattr(payload, "drop_player_id", None),
                decision_inputs=payload.decision_inputs,
            )
    result = {
        "status": "accepted" if identity == proposed_id else "duplicate",
        "queue": queue,
        "team_id": payload.team_id,
        "tracking_id": identity,
    }
    if depends_on:
        # A duplicate may be held on an earlier IR move, so only a new claim names its parent.
        if identity == proposed_id:
            result["after_tracking_id"] = depends_on
        return result
    try:
        publish_one(identity)
    except Exception as exc:
        logger.exception("Submission persisted; background outbox will retry delivery")
        if queue == DRAFT_TARGETS:
            raise DraftTargetUndeliveredError(
                "Draft target saved but not delivered. Retry immediately with the same idempotency key."
            ) from exc
    return result
