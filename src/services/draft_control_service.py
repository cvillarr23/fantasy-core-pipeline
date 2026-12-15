"""Draft config and the live draft run's lifecycle, behind the /v1/draft routes.

The listener and the draft-room connector run through the job launcher: /start and /stop request
and cancel catalog runs via `draft_run_service`, and the launcher creates and stops their pods.
This module decides which runs to start or cancel, and when the league's Redis state
(`draft_state_service`) is safe to clear. It raises the exceptions below, which
`src/api/draft.py` maps to status codes; each message is the response's `detail`.
The practice room's own start and teardown live in `draft_practice_service`.
"""
import logging
import os
import re
from typing import Optional

from src.database import get_db_cursor
from src.optimization.draft_matrix import (
    _set_auto_publish_enabled,
    compute_draft_recommendation,
    publish_draft_target,
)
from src.schemas.draft import DraftAutoPublishRequest, DraftConfigPayload, DraftPauseRequest
from src.services import draft_run_service, draft_state_service, draft_status_service
from src.services.draft_run_service import DraftLauncherUnavailableError
from src.services.draft_status_service import DRAFT_SYNC_WEEK

logger = logging.getLogger("DraftControlPlane")

# The real ESPN league (sync_league.py's ESPN_LEAGUE_ID) that practice/mock-draft-room
# configs must never collide with. Optional: if unset, practice-mode validation is skipped
# with a logged warning rather than guessed at.
ESPN_LEAGUE_ID = os.getenv("ESPN_LEAGUE_ID")
# The publish-retry deadline in draft_matrix.hold_and_publish is bounded by the pick clock,
# and the two modes do not share one: ESPN practice rooms run 30s while real drafts are 90s+.
# Passed explicitly per run rather than left to the module default, because the failure is
# silent in the dangerous direction - a practice listener inheriting the 90s live default
# keeps retrying for a full minute after the clock it was protecting expired and autodrafted.
DRAFT_PICK_CLOCK_SECONDS_BY_MODE = {
    "live": int(os.getenv("DRAFT_PICK_CLOCK_SECONDS_LIVE", "90")),
    "practice": int(os.getenv("DRAFT_PICK_CLOCK_SECONDS_PRACTICE", "30")),
}
AUTO_DRAFT_DELAY_SECONDS_BY_MODE = {
    "live": int(os.getenv("AUTO_DRAFT_DELAY_SECONDS_LIVE", "45")),
    # Confirmed live 2026-08-27: 20s (66% of the 30s practice clock) left only 10s for the
    # actual publish - draft_matrix.py's own clamp now enforces a floor via
    # MIN_AUTO_PUBLISH_WINDOW_SECONDS regardless of this value, but this default is fixed to
    # match live's ~50% hold ratio too, so a practice room isn't *relying* on that clamp
    # (and the clamp's own warning log) just to get a sane starting point.
    "practice": int(os.getenv("AUTO_DRAFT_DELAY_SECONDS_PRACTICE", "15")),
}

# GET /logs (#68) caps how much pod log a client can pull in one request - a crash traceback
# is a handful of lines, not a reason to let a browser tab request an unbounded log dump.
DRAFT_LOGS_DEFAULT_TAIL_LINES = 200
DRAFT_LOGS_MAX_TAIL_LINES = 1000

STOP_TIMEOUT_SECONDS = (
    draft_run_service.TERMINATION_MAX_POLLS * draft_run_service.TERMINATION_POLL_INTERVAL_SECONDS
)


class DraftError(Exception):
    """Base of the errors below, so a step can re-raise them past its own catch-all."""


class InvalidDraftRequestError(DraftError):
    """The request can't be served as asked: no stored config, a bad mode/league pairing, or no
    pending pick to pause."""


class NoLiveDraftConfigError(DraftError):
    """No live draft config has been stored yet."""


class DraftRunNotFoundError(DraftError):
    """The run (or its pod) the request is about doesn't exist."""


class DraftConflictError(DraftError):
    """Another run or start is in the way."""


class DraftOperationError(DraftError):
    """A datastore, launcher or Redis step failed."""


class DraftStopTimeoutError(DraftError):
    """A cancelled run's pod outlived the wait, so its Redis state was left alone."""


def _listeners_on_other_leagues(target_league_id: str) -> list:
    """The active listener runs (either mode) watching some *other* league.

    Never fails open. An unreadable run_log is not "no conflicts" - treating it as such lets a
    transient blip slip a second listener past the duplicate guard, and two consumers on one
    Redis group split the pick stream between them."""
    return [
        run
        for run in draft_run_service.active_listeners()
        if run.params.get("league_id") != target_league_id
    ]


def _run_ids(runs) -> list:
    return [run.run_id for run in runs]


def retire_practice_listeners(except_league_id: Optional[str] = None, clear_pick_stream: bool = False) -> list:
    """Cancels practice listener runs, optionally sparing one league's, and waits for their pods.

    Listeners are Redis Stream consumers that block until the draft completes, so a practice
    room nobody finished keeps its listener. Left running, a stale listener both consumes a
    league nobody is drafting and blocks the next practice run (start_draft_sync refuses to run
    two listeners at once). Only practice listeners are ever touched here - a live draft's
    listener must never be collected as a side effect of practice cleanup.

    clear_pick_stream additionally drops each retired league's pick ledger and Stream. It is
    off by default because it is only safe once the league's *publisher* is also gone: the
    room connector writes to those keys, and deleting them underneath a running connector
    either loses picks or lets it immediately recreate them. Only
    draft_practice_service._teardown_practice_run, which waits for the connector to stop first,
    may pass True.

    Returns the cancelled run ids. Raises when a run can't be cancelled or outlives the wait:
    a caller that treats failed cleanup as success either starts a second listener alongside
    the one it failed to reclaim, or reports a 200 teardown while the listener still consumes."""
    runs = [
        run
        for run in draft_run_service.active_practice_listeners()
        if except_league_id is None or run.params.get("league_id") != except_league_id
    ]
    if runs and not draft_run_service.cancel_and_wait(_run_ids(runs)):
        raise RuntimeError(
            f"Practice draft-sync listener run(s) {', '.join(_run_ids(runs))} did not stop "
            f"within {STOP_TIMEOUT_SECONDS}s."
        )
    if runs:
        logger.info(f"Cancelled stale practice draft-sync listener runs: {', '.join(_run_ids(runs))}")
    # The run is only half the footprint. Its board outlives it with no TTL, so leaving it
    # behind is what makes a dead run's error and recommendation keep surfacing as current.
    for league_id in {run.params.get("league_id") for run in runs} - {None}:
        draft_state_service.clear_league_draft_state(league_id, include_pick_stream=clear_pick_stream)
    return _run_ids(runs)


def store_config(payload: DraftConfigPayload) -> dict:
    """Upserts the league's draft_config row; see POST /v1/draft/config."""
    if payload.mode == "practice":
        if ESPN_LEAGUE_ID is None:
            logger.warning(f"ESPN_LEAGUE_ID is not configured - skipping the real-league collision check for practice config league_id={payload.league_id}.")
        elif payload.league_id == ESPN_LEAGUE_ID:
            raise InvalidDraftRequestError(f"league_id {payload.league_id} matches the real ESPN_LEAGUE_ID - a practice/mock-draft-room config must use the mock room's own league_id.")

    try:
        with get_db_cursor() as cursor:
            cursor.execute("""
                INSERT INTO draft_config (league_id, team_id, season, mode, auto_publish_enabled)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (league_id) DO UPDATE
                SET team_id = EXCLUDED.team_id, season = EXCLUDED.season, mode = EXCLUDED.mode,
                    auto_publish_enabled = EXCLUDED.auto_publish_enabled,
                    -- A derived team count belongs to the season it was derived from. Reusing
                    -- a room for a new season must start over rather than inherit it.
                    team_count = CASE WHEN draft_config.season IS DISTINCT FROM EXCLUDED.season
                                      THEN NULL ELSE draft_config.team_count END,
                    updated_at = CURRENT_TIMESTAMP;
            """, (payload.league_id, payload.team_id, payload.season, payload.mode, payload.auto_publish_enabled))
    except Exception as e:
        logger.error(f"Failed to persist draft config for league {payload.league_id}: {e}")
        raise DraftOperationError(f"Failed to store draft config: {str(e)}")

    return {"status": "stored", "league_id": payload.league_id, "team_id": payload.team_id, "season": payload.season, "mode": payload.mode, "auto_publish_enabled": payload.auto_publish_enabled}


def latest_live_config() -> dict:
    """The most recently stored live config; practice rows are mock-room configs, never the
    real league."""
    try:
        with get_db_cursor() as cursor:
            cursor.execute("SELECT league_id, team_id, season, mode FROM draft_config WHERE mode = 'live' ORDER BY updated_at DESC LIMIT 1;")
            row = cursor.fetchone()
    except Exception as e:
        logger.error(f"Failed to read draft config: {e}")
        raise DraftOperationError(f"Failed to read draft config: {str(e)}")

    if row is None:
        raise NoLiveDraftConfigError("No live draft config stored yet.")
    league_id, team_id, season, mode = row
    return {"league_id": league_id, "team_id": team_id, "season": season, "mode": mode}


def _stored_draft_config(league_id: Optional[str]) -> tuple:
    """(league_id, team_id, season, mode) of that league's config, or the newest one."""
    try:
        with get_db_cursor() as cursor:
            if league_id is not None:
                cursor.execute("SELECT league_id, team_id, season, mode FROM draft_config WHERE league_id = %s;", (league_id,))
            else:
                cursor.execute("SELECT league_id, team_id, season, mode FROM draft_config ORDER BY updated_at DESC LIMIT 1;")
            row = cursor.fetchone()
    except Exception as e:
        logger.error(f"Failed to read draft config before starting the draft listener: {e}")
        raise DraftOperationError(f"Failed to read draft config: {str(e)}")
    if row is None:
        raise InvalidDraftRequestError("No draft config stored yet - POST /v1/draft/config first.")
    return row


def _check_publisher_request(with_publisher: bool, league_id: str, mode: str) -> None:
    """with_publisher is live-only, and the live connector reads its league from ESPN_LEAGUE_ID
    (the worker's espn env bundle), so it can only serve that league."""
    if not with_publisher:
        return
    if mode == "practice":
        raise InvalidDraftRequestError(
            "with_publisher is only valid for a live config - a practice connector needs a "
            "manually-joined room URL, so use POST /v1/draft/practice/sync-job instead."
        )
    if ESPN_LEAGUE_ID and str(league_id) != ESPN_LEAGUE_ID:
        raise InvalidDraftRequestError(
            f"with_publisher starts the connector for ESPN_LEAGUE_ID ({ESPN_LEAGUE_ID}), "
            f"not league {league_id}."
        )


def _reclaim_or_refuse_other_listeners(league_id: str, mode: str) -> None:
    """Refuses (409) while a listener runs on another league, except that a practice start
    retires stale *practice* listeners: practice is a singleton by design (one room
    connector, one config row), so a new practice room simply replaces the old one. A live
    listener is never collected this way - drafting for real is never something to interrupt
    on an implicit signal."""
    try:
        conflicting = _listeners_on_other_leagues(league_id)
    except Exception as e:
        raise DraftOperationError(
            f"Could not determine whether another draft-sync listener is active: {e}. Refusing to start "
            f"league {league_id} rather than risk a second listener splitting the pick stream."
        )
    if not conflicting:
        return
    live_conflicts = [run for run in conflicting if run.job_name != draft_run_service.LISTENER_JOBS["practice"]]
    if mode == "practice" and not live_conflicts:
        try:
            retire_practice_listeners(except_league_id=league_id)
        except Exception as e:
            raise DraftOperationError(
                f"Could not reclaim the stale practice draft-sync listener: {e}. Starting league "
                f"{league_id} anyway would leave two listeners running."
            )
        return
    conflicting_league_id = (live_conflicts or conflicting)[0].params.get("league_id")
    raise DraftConflictError(
        f"A draft-sync listener is already Active for league {conflicting_league_id}; "
        f"stop it before starting league {league_id}."
    )


def _start_listener_run(league_id: str, team_id: str, season: int, mode: str) -> dict:
    try:
        return draft_run_service.start_listener(
            mode,
            league_id=league_id,
            team_id=team_id,
            season=season,
            week=DRAFT_SYNC_WEEK,
            pick_clock_seconds=DRAFT_PICK_CLOCK_SECONDS_BY_MODE[mode],
            auto_draft_delay_seconds=AUTO_DRAFT_DELAY_SECONDS_BY_MODE[mode],
        )
    except DraftLauncherUnavailableError as e:
        logger.error(f"Job launcher cannot start the draft listener for league {league_id}: {e}")
        raise DraftLauncherUnavailableError(f"Job launcher cannot start the draft listener: {e}")
    except Exception as e:
        logger.error(f"Failed to request the draft listener run for league {league_id}: {e}")
        raise DraftOperationError(f"Failed to request the draft listener run: {str(e)}")


def _start_live_connector_run(league_id: str, listener: dict) -> Optional[dict]:
    """The live connector run, or None when one is already active for the league.

    The listener and connector aren't a single unit - a listener that already exited (or was
    never started) doesn't prove the connector is gone too, so check rather than
    double-publish into the same league's pick Stream. A failure is not rolled back: the
    listener is already queued for a Stream that has a connector on the way one way or
    another, and surfacing it loudly lets the caller retry just the connector."""
    try:
        if draft_run_service.active_live_connectors(league_id):
            logger.info(f"Live connector already active for league {league_id}; not starting a second one.")
            return None
        return draft_run_service.start_live_connector(league_id)
    except Exception as e:
        logger.error(f"Listener requested but the live connector run failed for league {league_id}: {e}")
        raise DraftOperationError(
            f"draft-sync listener run {listener['run_id']} was requested, but the live connector run could "
            f"not be: {e}. Retry with with_publisher=true."
        )


def start_draft_sync(league_id: Optional[str], with_publisher: bool) -> dict:
    """Requests the listener run (and with_publisher's live connector) for a stored config, or
    reports the league's active listener as already_running; see POST /v1/draft/start."""
    league_id, team_id, season, mode = _stored_draft_config(league_id)
    _check_publisher_request(with_publisher, league_id, mode)

    listener_run, listener_query_ok = draft_status_service.listener_run(league_id)
    if not listener_query_ok:
        raise DraftOperationError(f"Could not look up the draft listener run for league {league_id}.")
    if draft_run_service.is_active(listener_run):
        return {
            "status": "accepted",
            "already_running": True,
            "run_id": listener_run.run_id,
            "league_id": league_id,
            "team_id": team_id,
            "season": season,
            "mode": mode,
        }

    _reclaim_or_refuse_other_listeners(league_id, mode)
    # A previous run for this league leaves its board behind with no TTL, so without this the
    # new run opens showing the old one's recommendation, its last-processed pick number and,
    # if it died, its error. Clearing before the run is requested means the listener's own
    # "Starting" write is the first thing on a fresh board.
    draft_state_service.clear_league_draft_state(league_id)
    listener = _start_listener_run(league_id, team_id, season, mode)
    publisher = _start_live_connector_run(league_id, listener) if with_publisher else None

    return {
        "status": "accepted",
        "already_running": False,
        "run_id": listener["run_id"],
        "job_name": listener["job_name"],
        "publisher_run_id": publisher["run_id"] if publisher else None,
        "publisher_job_name": publisher["job_name"] if publisher else None,
        "league_id": league_id,
        "team_id": team_id,
        "season": season,
        "mode": mode,
    }


def _stop_timed_out(what: str, league_id: str) -> DraftStopTimeoutError:
    return DraftStopTimeoutError(
        f"{what} for league {league_id} did not stop within {STOP_TIMEOUT_SECONDS}s - "
        "Redis state was NOT cleared; retry /stop or check the run manually."
    )


def stop_draft(league_id: str, confirm_publisher_stopped: bool) -> dict:
    """Cancels the league's listener, then its connector, waits for both pods, then clears
    its Redis state; see POST /v1/draft/stop for when the pick stream is cleared too."""
    try:
        listeners, connectors = draft_run_service.active_league_runs(league_id)
        if listeners and not draft_run_service.cancel_and_wait(_run_ids(listeners)):
            raise _stop_timed_out("The draft-sync listener", league_id)
        # Unlike a pick-stream clear gated on confirm_publisher_stopped, a connector this call
        # just failed to stop must not fall through: the caller who set that flag can't have
        # verified a state this call just disproved.
        if connectors and not draft_run_service.cancel_and_wait(_run_ids(connectors)):
            raise _stop_timed_out("The draft room connector", league_id)
    except DraftStopTimeoutError:
        raise
    except Exception as e:
        logger.error(f"Failed to stop draft runs for league {league_id}: {e}")
        raise DraftOperationError(f"Failed to stop draft runs: {str(e)}")

    pick_stream_cleared = confirm_publisher_stopped or bool(connectors)
    try:
        cleared_keys = draft_state_service.clear_league_draft_state(
            league_id, include_pick_stream=pick_stream_cleared, raise_on_error=True
        )
    except Exception as e:
        logger.error(f"Failed to clear Redis draft state for league {league_id}: {e}")
        raise DraftOperationError(f"Failed to clear Redis draft state: {str(e)}")

    return {
        "status": "stopped",
        "league_id": league_id,
        "job_deleted": bool(listeners),
        "publisher_job_deleted": bool(connectors),
        "cancelled_run_ids": _run_ids(listeners) + _run_ids(connectors),
        "redis_keys_cleared": cleared_keys,
        "pick_stream_cleared": pick_stream_cleared,
    }


def _pick_to_hold(league_id: str, pick_number: Optional[int]) -> int:
    """The explicit pick_number, else the one the recommendation board is waiting on."""
    if pick_number is not None:
        return pick_number
    pending = draft_state_service.board_pick_number(league_id)
    if pending is None:
        raise InvalidDraftRequestError("No pending pick_number on the recommendation board and none was provided explicitly.")
    return pending


def pause_draft(payload: DraftPauseRequest) -> dict:
    """Sets the pause flag draft_matrix.py's wait_for_pause_or_timeout polls for that pick."""
    pick_number = _pick_to_hold(payload.league_id, payload.pick_number)
    draft_state_service.set_pause(payload.league_id, pick_number)
    return {"status": "paused", "league_id": payload.league_id, "pick_number": pick_number}


def resume_draft(payload: DraftPauseRequest) -> dict:
    """Clears the pick's pause flag, then recomputes and publishes a fresh target at once
    under the league's stored mode; see POST /v1/draft/resume for why."""
    pick_number = _pick_to_hold(payload.league_id, payload.pick_number)
    draft_state_service.clear_pause(payload.league_id, pick_number)

    try:
        with get_db_cursor() as cursor:
            cursor.execute("SELECT team_id, season, mode FROM draft_config WHERE league_id = %s;", (payload.league_id,))
            row = cursor.fetchone()
            if row is None:
                raise InvalidDraftRequestError("No draft config stored for this league - POST /v1/draft/config first.")
            team_id, season, mode = row
            target = compute_draft_recommendation(cursor, payload.league_id, season, DRAFT_SYNC_WEEK, team_id)
    except InvalidDraftRequestError:
        raise
    except Exception as e:
        logger.error(f"Failed to recompute draft recommendation on resume for league {payload.league_id}: {e}")
        raise DraftOperationError(f"Failed to recompute draft recommendation: {str(e)}")

    if target is None:
        return {"status": "resumed", "league_id": payload.league_id, "pick_number": pick_number, "published": False, "detail": "No feasible recommendation for the current undrafted pool."}

    try:
        publish_draft_target(team_id, target, mode=mode)
    except Exception as e:
        logger.error(f"Failed to publish resumed draft target for league {payload.league_id}: {e}")
        raise DraftOperationError(f"Failed to publish resumed draft target: {str(e)}")

    return {"status": "resumed", "league_id": payload.league_id, "pick_number": pick_number, "published": True, "player_id": target["player_id"], "name": target["name"]}


def set_auto_publish(payload: DraftAutoPublishRequest) -> dict:
    """Flips the league's auto-publish kill switch through draft_matrix's shared writer. Only
    this human-driven path records disabled_by='manual'."""
    try:
        _set_auto_publish_enabled(payload.league_id, payload.enabled, disabled_by="manual" if not payload.enabled else None)
    except Exception as e:
        logger.error(f"Failed to update auto_publish_enabled for league {payload.league_id}: {e}")
        raise DraftOperationError(f"Failed to update auto-publish setting: {str(e)}")

    return {
        "status": "updated",
        "league_id": payload.league_id,
        "auto_publish_enabled": payload.enabled,
        "auto_publish_disabled_by": "manual" if not payload.enabled else None,
    }


# ------------------------------------------------------------------------------
# GET /v1/draft/logs (cvillarr23/fantasy-core-pipeline#68)
# ------------------------------------------------------------------------------
_LOG_REDACTION_PATTERNS = [
    re.compile(r"(?i)(espn_s2\s*[:=]\s*)['\"]?[^'\"\s,}]+"),
    re.compile(r"(?i)(swid\s*[:=]\s*)['\"]?[^'\"\s,}]+"),
    re.compile(r"(?i)(db_password\s*[:=]\s*)['\"]?[^'\"\s,}]+"),
    re.compile(r"(?i)(authorization\s*[:=]\s*)['\"]?[^'\"\s,}]+"),
]


def _redact_log_line(line: str) -> str:
    for pattern in _LOG_REDACTION_PATTERNS:
        line = pattern.sub(r"\1[REDACTED]", line)
    return line


def _log_run(league_id: str, job: str):
    """The run whose pod log /logs reads: the league's newest listener, or the newest practice
    room connector (a global singleton, so league_id is ignored for it)."""
    try:
        if job == "listener":
            return draft_run_service.latest_listener(league_id)
        return draft_run_service.latest_practice_connector()
    except Exception as e:
        logger.error(f"Failed to look up the {job} run for logs (league {league_id}): {e}")
        raise DraftOperationError(f"Failed to look up the {job} run: {str(e)}")


def draft_logs(league_id: str, job: str, tail: int) -> dict:
    """The redacted tail of the run's newest pod log; see GET /v1/draft/logs."""
    tail = max(1, min(tail, DRAFT_LOGS_MAX_TAIL_LINES))
    run = _log_run(league_id, job)
    if run is None:
        raise DraftRunNotFoundError(f"No {job} run found for league {league_id}")

    try:
        pods = draft_run_service.run_pods(run.run_id)
    except Exception as e:
        logger.error(f"Failed to list pods for {job} logs (league {league_id}): {e}")
        raise DraftOperationError(f"Failed to list pods for {job}: {str(e)}")
    if not pods:
        raise DraftRunNotFoundError(f"No {job} pod found for league {league_id}")
    pod = max(pods, key=lambda p: p.metadata.creation_timestamp)

    try:
        raw_log = draft_run_service.read_pod_log(pod.metadata.name, tail)
    except Exception as e:
        logger.error(f"Failed to read log for pod {pod.metadata.name} ({job}, league {league_id}): {e}")
        raise DraftOperationError(f"Failed to read pod log: {str(e)}")

    terminated = _terminated_state(pod)
    return {
        "league_id": league_id,
        "job": job,
        "pod_name": pod.metadata.name,
        "pod_phase": pod.status.phase,
        "container_exit_code": terminated.exit_code if terminated else None,
        "container_reason": terminated.reason if terminated else None,
        "lines": [_redact_log_line(line) for line in raw_log.splitlines()],
    }


def _terminated_state(pod):
    """The first container's terminated state, or None while it runs or has no status yet."""
    container_statuses = pod.status.container_statuses or []
    if not container_statuses:
        return None
    return getattr(container_statuses[0].state, "terminated", None)
