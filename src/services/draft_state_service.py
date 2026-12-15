"""Redis draft state: the recommendation board, the worker's live room snapshots and pause flags.

draft_matrix.py's listener writes `draft:{league_id}:board`, fantasy-browser-worker's room
connector writes the rest. The draft services read and clear them only through this module, and
always call `_redis_client()` through the module so tests can patch it in one place.
"""
import json
import logging
import re
from typing import Optional

import redis

from src.database import get_redis_client

logger = logging.getLogger("DraftControlPlane")


def _redis_client() -> redis.Redis:
    return get_redis_client()


def _redis_glob_escape(value: str) -> str:
    """Escapes Redis glob metacharacters so a league id can be interpolated into a `scan_iter`
    match pattern literally.

    league_id reaches us from DraftConfigPayload as an arbitrary string. Unescaped, a value of
    `*` turns `draft:{id}:pause:*` into `draft:*:pause:*` and wipes every league's pause flags -
    including a live draft's - before Kubernetes ever gets a chance to reject it as a label."""
    return re.sub(r"([\\*?\[\]^-])", r"\\\1", value)


def clear_league_draft_state(league_id: str, include_pick_stream: bool = False, raise_on_error: bool = False) -> int:
    """Deletes a league's recommendation board and pause flags - the same Redis state /stop
    clears, minus /stop's insistence that failure is fatal.

    The board holds listener_state, listener_error and the last recommendation, with no TTL.
    Nothing expires it, so once a run ends its final state sits there indefinitely and the UI
    reports a finished run's fatal error, and its stale top-picks, as though they were current.
    draft:{league_id}:suggested (fantasy-browser-worker's scraped ESPN-suggested-pick status
    key, issue #80) has the exact same no-TTL, single-overwrite shape and the same staleness
    risk, so it's cleared alongside the board rather than left to leak the previous run's
    suggestion into a new one. draft:{league_id}:selecting/:autodraft (ESPN's live on-the-clock
    and autodraft-toggle signals) are the same shape again - cleared here for the same reason,
    otherwise a new run could open showing a team as on the clock or autodrafting from a draft
    that already ended. Callers here are cleanup and startup paths, where a Redis
    hiccup must not abort the operation itself - refusing to start a draft because leftover
    state could not be cleared would be worse than starting with it. Logged loudly and
    reported instead.

    include_pick_stream additionally drops the connector's pick ledger, its health key and the
    pick Stream itself. Those are only safe to remove once the run is definitively over: the
    room connector starts BEFORE the listener does, so a pick published in that window would be
    lost if startup cleared the Stream. Teardown has no such race, and clearing there matters -
    the connector seeds its ledger from draft:{league}:{season}:picks and the listener replays
    the Stream backlog from id 0, so re-using a league id would otherwise resurrect the old
    run's picks and suppress the new ones as duplicates. Both keys are season-scoped
    (draft:{league}:{season}:picks, draft_picks:{league}:{season}), matching the worker, and are
    found by SCAN across every season of the league, since no draft_config row need exist
    (practice rooms) and a previous season's ledger is exactly what must not be seeded from.
    draft:{league}:health stays unscoped. Postgres draft_picks keeps the durable history.

    raise_on_error flips that tolerance for the one caller that cannot afford it: ?force=true
    goes on to start a NEW connector, which seeds its ledger from draft:{league}:{season}:picks. Swallowing
    a failed delete there means the replacement silently inherits the previous run's picks and
    drops the real ones as duplicates - the precise failure this cleanup exists to prevent, so
    force fails closed where the cleanup paths fail open.
    """
    try:
        r_client = _redis_client()
        keys = [
            f"draft:{league_id}:board",
            f"draft:{league_id}:suggested",
            f"draft:{league_id}:selecting",
            f"draft:{league_id}:autodraft",
        ]
        keys.extend(r_client.scan_iter(match=f"draft:{_redis_glob_escape(league_id)}:pause:*"))
        if include_pick_stream:
            keys.append(f"draft:{league_id}:health")
            # Every season's ledger and Stream, not just the current one: ESPN reuses a league id
            # each year and a practice room has no draft_config row (the connector takes its
            # season from the room), so the season isn't known here. The glob can't reach
            # :pause: or :health keys, which don't end in :picks.
            esc = _redis_glob_escape(league_id)
            keys.extend(r_client.scan_iter(match=f"draft:{esc}:*:picks"))
            keys.extend(r_client.scan_iter(match=f"draft_picks:{esc}:*"))
        cleared = r_client.delete(*keys) if keys else 0
        if cleared:
            logger.info(f"Cleared {cleared} stale Redis draft key(s) for league {league_id}.")
        return cleared
    except Exception as e:
        if raise_on_error:
            raise
        logger.warning(
            f"Could not clear stale Redis draft state for league {league_id}: {e}. A previous "
            "run's listener error or recommendation may briefly show until the new listener "
            "overwrites it."
        )
        return 0


def room_connected(league_id: Optional[str]) -> bool:
    if league_id is None:
        return False
    try:
        return bool(_redis_client().exists(f"draft:{league_id}:connected"))
    except Exception as e:
        logger.error(f"Failed to check draft room heartbeat for league {league_id}: {e}")
        return False


def read_recommendation(league_id: str) -> dict:
    """top_candidates rides the board hash as a JSON string (redis hashes are flat
    string->string) - decode it back into a real list here so API consumers get actual
    JSON, not a JSON-encoded string inside JSON.

    Also picks up two more pieces for CORE-19's ESPN-suggested-pick column: the board's own
    `vorp_by_espn_id` lookup (also JSON-encoded, written by draft_matrix.py's
    handle_pick_event alongside top_candidates) and fantasy-browser-worker's separately-keyed
    `draft:{league_id}:suggested` status snapshot. Resolving the suggestion into a real
    espn_suggestion object needs a `players` join this function has no DB cursor for, so it's
    only staged here (under a private key popped before the response is built) and finished
    by draft_status_service._resolve_espn_suggestion in build_status, which does have one."""
    r_client = _redis_client()
    board = r_client.hgetall(f"draft:{league_id}:board") or {}
    if "top_candidates" in board:
        try:
            board["top_candidates"] = json.loads(board["top_candidates"])
        except (TypeError, ValueError):
            logger.error(f"Malformed top_candidates JSON on draft:{league_id}:board; dropping it.")
            board["top_candidates"] = []
    for key in ("auto_publish_at", "pick_clock_expires_at"):
        if key not in board:
            continue
        try:
            board[key] = int(float(board[key]))
        except (TypeError, ValueError):
            logger.error(f"Malformed {key} value on draft:{league_id}:board; dropping it.")
            board.pop(key, None)

    vorp_by_espn_id = {}
    if "vorp_by_espn_id" in board:
        raw_vorp = board.pop("vorp_by_espn_id")
        try:
            vorp_by_espn_id = json.loads(raw_vorp)
            if not isinstance(vorp_by_espn_id, dict):
                raise TypeError(f"expected an object, got {type(vorp_by_espn_id).__name__}")
        except (TypeError, ValueError):
            logger.error(f"Malformed vorp_by_espn_id JSON on draft:{league_id}:board; dropping it.")
            vorp_by_espn_id = {}

    # json.loads happily accepts a bare list/string/number as valid JSON - not just a
    # malformed string - so a decode success alone doesn't guarantee _resolve_espn_suggestion
    # can safely call .get()/["player_id"] on the result. Reviewer-caught (PR #97): without
    # this isinstance check, a non-object payload staged here would raise AttributeError
    # inside build_status's Postgres try block, which misreports pipeline_health="degraded"
    # as though the database had failed rather than dropping the one malformed field.
    try:
        raw_suggested = r_client.get(f"draft:{league_id}:suggested")
        suggested = json.loads(raw_suggested) if raw_suggested else None
        if suggested is not None and not isinstance(suggested, dict):
            raise TypeError(f"expected an object, got {type(suggested).__name__}")
    except (TypeError, ValueError):
        logger.error(f"Malformed ESPN-suggested-pick JSON on draft:{league_id}:suggested; dropping it.")
        suggested = None

    if suggested is not None:
        board["_espn_suggestion_staging"] = {"raw": suggested, "vorp_by_espn_id": vorp_by_espn_id}
    return board


def connector_health(league_id: str) -> Optional[dict]:
    """Reads fantasy-browser-worker's `draft:{league_id}:health` heartbeat (its issue #52,
    this repo's #81) - a JSON string the room connector SETs on a fixed cadence with a 1h
    TTL, describing WS/DOM/REST ingest-tier health (ws_connected, dom_observer, picks_known,
    pick_silence_ms, last_pick_seen_at, ledger_stats, per-tier counters). Opaque pass-through:
    nothing in this repo parses or depends on its internal shape, so a field the connector
    adds shows up here with no schema change, the same way `recommendation` passes CORE-08's
    board straight through. None is a normal state - never written yet, expired, or the
    connector hasn't started - not an error; callers must not treat it as a Redis failure."""
    raw = _redis_client().get(f"draft:{league_id}:health")
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        logger.error(f"Malformed connector health JSON on draft:{league_id}:health; dropping it.")
        return None


def espn_selecting_team_id(league_id: str) -> Optional[str]:
    """Reads fantasy-browser-worker's `draft:{league_id}:selecting` status snapshot - ESPN's own
    live SELECTING <teamId> <clockMs> WS turn-notification, forwarded verbatim as JSON. This is
    the authoritative on-the-clock signal where available: unlike our own snake-draft derivation
    (draft_status_service._on_the_clock_team_id, which needs every earlier team's round-1 slot already recorded),
    ESPN tells us directly and in real time, so there is no chicken-and-egg gap for a team's own
    first pick. None is a normal state (older worker version, key not written yet), not an error."""
    raw = _redis_client().get(f"draft:{league_id}:selecting")
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
        return str(parsed["team_id"])
    except (TypeError, ValueError, KeyError):
        logger.error(f"Malformed on-the-clock JSON on draft:{league_id}:selecting; dropping it.")
        return None


def espn_autodraft_active_team_id(league_id: str) -> Optional[str]:
    """Reads fantasy-browser-worker's `draft:{league_id}:autodraft` status snapshot - ESPN's own
    live AUTODRAFT <teamId> <bool> WS toggle broadcast. There was previously no live signal for
    this at all: the only existing autodraft detection (draft_pick_ledger's classifyPickOrigin)
    only tells you a pick already happened via autodraft, after the fact - too late for a UI
    warning meant to fire before a team's own clock runs out. `active: false` (a team's autodraft
    being explicitly turned back off) reports as None here, same as never having seen the frame -
    both mean "no team's autodraft is on right now," which is the only state this field means to
    capture."""
    raw = _redis_client().get(f"draft:{league_id}:autodraft")
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
        return str(parsed["team_id"]) if parsed.get("active") else None
    except (TypeError, ValueError, KeyError):
        logger.error(f"Malformed autodraft JSON on draft:{league_id}:autodraft; dropping it.")
        return None


def board_pick_number(league_id: str) -> Optional[int]:
    """The pick the recommendation board is waiting on, or None when it names none."""
    board = _redis_client().hgetall(f"draft:{league_id}:board")
    if not board or "pick_number" not in board:
        return None
    return int(board["pick_number"])


def set_pause(league_id: str, pick_number: int) -> None:
    _redis_client().set(f"draft:{league_id}:pause:{pick_number}", "1")


def clear_pause(league_id: str, pick_number: int) -> None:
    _redis_client().delete(f"draft:{league_id}:pause:{pick_number}")
