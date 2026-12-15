"""
Draft-day browser control plane (CORE-10).

Lets the draft-day pipeline (CORE-08's draft_matrix.py listener) be configured, launched,
paused, and monitored from a browser instead of `kubectl` - the user will be traveling
internationally on the actual draft day. Sits alongside the hot path (browser-worker ->
draft_matrix -> /trigger/draft-pick -> RabbitMQ -> click bot) as an out-of-band control/
observability layer, not part of it.

These routes only parse requests and map errors to status codes. The work lives in
`src/services/`: `draft_control_service` (config and the live run lifecycle),
`draft_practice_service` (the practice room connector), `draft_status_service` (/status and
/stream) and `draft_state_service` (Redis draft state), on top of `draft_run_service` (launcher
runs and k8s reads).
"""
import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Literal, Optional

from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import StreamingResponse

from src.schemas.draft import (
    DraftAutoPublishRequest,
    DraftConfigPayload,
    DraftPauseRequest,
    DraftStatusResponse,
    PracticeSyncJobRequest,
)
from src.services import draft_control_service, draft_practice_service, draft_status_service
from src.services.draft_control_service import DRAFT_LOGS_DEFAULT_TAIL_LINES
from src.services.draft_run_service import DraftLauncherUnavailableError

logger = logging.getLogger("DraftControlPlane")
draft_router = APIRouter()

SSE_POLL_INTERVAL_SECONDS = 2

# Status code per draft service exception; the detail is the message.
DRAFT_ERROR_STATUS = {
    draft_control_service.InvalidDraftRequestError: 400,
    draft_control_service.NoLiveDraftConfigError: 404,
    draft_control_service.DraftRunNotFoundError: 404,
    draft_control_service.DraftConflictError: 409,
    draft_control_service.DraftOperationError: 500,
    DraftLauncherUnavailableError: 503,
    draft_control_service.DraftStopTimeoutError: 504,
}


def _call(service_fn, *args):
    try:
        return service_fn(*args)
    except tuple(DRAFT_ERROR_STATUS) as exc:
        raise HTTPException(status_code=DRAFT_ERROR_STATUS[type(exc)], detail=str(exc)) from exc


@draft_router.post("/config", status_code=status.HTTP_200_OK)
def set_draft_config(payload: DraftConfigPayload):
    """Stores league_id/team_id/season/mode so /start can launch the listener run from it."""
    return _call(draft_control_service.store_config, payload)


@draft_router.get("/config", status_code=status.HTTP_200_OK)
def get_draft_config():
    """Returns the most recently stored live config, so the web UI's league/team settings
    follow the operator across browsers/devices instead of living only in localStorage.
    Practice rows are excluded - they're mock-room configs, never the real league."""
    return _call(draft_control_service.latest_live_config)


@draft_router.post("/start", status_code=status.HTTP_202_ACCEPTED)
def start_draft_sync(league_id: Optional[str] = None, with_publisher: bool = False):
    """Requests the draft listener run (draft_matrix.py's listener, a `class: service` job in
    the launcher's catalog) from a stored /config. If `league_id` is omitted, falls back to the
    most recently stored config - pass it explicitly to pick a specific stored config, e.g. to
    launch a practice room without disturbing whichever config was updated last.

    with_publisher=True additionally requests fantasy-browser-worker's draft_sync.js as the
    live connector run - only valid for a live config, since practice has its own
    launch path (/practice/sync-job) for the room URL a human has to join by hand first.

    A second listener for the same league would share the browser-worker's Redis Stream
    consumer name (draft-matrix-{team_id}) but keep an entirely separate in-process
    pending_state - a newer pick handled by one process can't cancel the other's pending
    delayed publish, so two listeners for one league can race and double-publish a stale draft
    target. An active one is reported as already_running instead of duplicated."""
    return _call(draft_control_service.start_draft_sync, league_id, with_publisher)


@draft_router.post("/stop", status_code=status.HTTP_200_OK)
def stop_draft(league_id: str, confirm_publisher_stopped: bool = False):
    """Cancels a league's listener and connector runs and clears its Redis state -
    mode-agnostic (works for both live and practice). Does NOT delete the draft_config row:
    /status and a later /start re-launch both still need it, and there is no other stored copy
    of team_id/season/mode for that league once it's gone.

    Waits for each cancelled run's pod to be gone before clearing Redis - a still-running
    listener could otherwise recreate the recommendation board or publish a target after this
    endpoint has already reported "stopped". The listener goes first, then the connector.

    draft:{league}:{season}:picks/health and draft_picks:{league}:{season} are only cleared automatically when this
    call itself found the connector run and confirmed its pod is gone. A connector started
    out-of-band (a manual `kubectl apply`) is invisible here, and clearing those keys while it
    might still run risks losing a live pick or letting it recreate them right after.
    confirm_publisher_stopped=True remains the fallback for that case: the caller asserting the
    publisher is truly stopped. Without one or the other, restarting a listener against a
    reused live league id replays the previous draft's picks and silently drops the new ones
    as duplicates."""
    return _call(draft_control_service.stop_draft, league_id, confirm_publisher_stopped)


@draft_router.get("/status", response_model=DraftStatusResponse)
def get_draft_status(league_id: str, season: int, limit: int = 10):
    try:
        return draft_status_service.build_status(league_id, season, limit)
    except Exception as e:
        logger.error(f"Failed to aggregate draft status for league {league_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to aggregate draft status: {str(e)}")


@draft_router.get("/stream")
async def stream_draft_status(request: Request, league_id: str, season: int, limit: int = 10):
    """SSE polling loop: no pub/sub exists for this data today, so this just re-runs the
    same aggregation GET /status uses on an interval and only emits when it actually
    changes, rather than spamming a client with identical events every 2 seconds."""
    return StreamingResponse(_draft_status_event_generator(request, league_id, season, limit), media_type="text/event-stream")


async def _draft_status_event_generator(request: Request, league_id: str, season: int, limit: int):
    """Split out from stream_draft_status so it can be driven directly in tests without
    relying on a real ASGI transport's disconnect detection.

    build_status does blocking k8s/Postgres/Redis I/O - calling it inline here would stall
    the event loop thread for every connected SSE client every poll interval. Offloaded via
    asyncio.to_thread so slow infra doesn't stall unrelated requests or other streams."""
    last_payload = None
    while True:
        if await request.is_disconnected():
            break
        try:
            payload = await asyncio.to_thread(draft_status_service.build_status, league_id, season, limit)
        except Exception as e:
            logger.error(f"Draft status stream aggregation failed for league {league_id}: {e}")
            payload = {"error": str(e)}
        if payload != last_payload:
            yield f"data: {json.dumps(payload, default=str)}\n\n"
            last_payload = payload
        heartbeat = {
            "league_id": league_id,
            "emitted_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        yield f"event: heartbeat\ndata: {json.dumps(heartbeat)}\n\n"
        await asyncio.sleep(SSE_POLL_INTERVAL_SECONDS)


@draft_router.post("/pause", status_code=status.HTTP_200_OK)
def pause_draft(payload: DraftPauseRequest):
    """SETs draft:{league_id}:pause:{pick_number} - draft_matrix.py's wait_for_pause_or_timeout
    polls this exact key to hold off an auto-publish for that pick."""
    return _call(draft_control_service.pause_draft, payload)


@draft_router.post("/resume", status_code=status.HTTP_200_OK)
def resume_draft(payload: DraftPauseRequest):
    """Clearing the pause key alone does not resume anything: draft_matrix.py's
    wait_for_pause_or_timeout returns False as soon as it observes the key set, at which
    point hold_and_publish has already exited with nothing left to notice a later deletion
    - draft_matrix.py runs in a separate Job Pod this API process has no other channel into.
    So /resume recomputes a fresh recommendation and republishes it immediately - the human
    already decided to proceed, so there's no cancellable delay window to wait through this
    time, unlike the normal auto-draft path.

    Passes the league's stored draft_config.mode explicitly to publish_draft_target: this
    handler runs in the FastAPI gateway process, which (unlike the per-league draft-sync
    Job) never has DRAFT_MODE set in its own env, so publish_draft_target's env-var default
    would otherwise always resolve to "live" here - silently defaulting a practice-league
    resume to DRY_RUN in draft_clicker.js with no error surfaced anywhere."""
    return _call(draft_control_service.resume_draft, payload)


@draft_router.post("/auto-publish", status_code=status.HTTP_200_OK)
def set_auto_publish(payload: DraftAutoPublishRequest):
    """Manual kill switch: flips draft_config.auto_publish_enabled so
    hold_and_publish abandons a scheduled auto-publish instead of sending it, without
    touching the pause/resume mechanism above (a paused pick can still be resumed manually
    even while auto-publish is globally off for the league).

    Delegates the actual write to _set_auto_publish_enabled in draft_matrix.py rather than
    running its own SQL - the same shared helper (in a later task) a circuit breaker will
    call with disabled_by='circuit_breaker'. This endpoint is the only caller allowed to
    pass disabled_by='manual', since it is the one path an actual human clicked."""
    return _call(draft_control_service.set_auto_publish, payload)


@draft_router.get("/logs")
def get_draft_logs(league_id: str, job: Literal["listener", "room-sync"], tail: int = DRAFT_LOGS_DEFAULT_TAIL_LINES):
    """Tail of the run's pod log, for diagnosing a crash without cluster access.

    Finds the run (the league's newest listener, or the newest practice room connector), then
    its pod by the launcher's `fantasy.run-id` label, and reads the log directly - this works
    even after the pod has terminated (service runs have one attempt and restart_policy=Never,
    so there is no live-vs-previous-container ambiguity), as long as the pod hasn't been
    garbage-collected: the launcher's Jobs carry ttl_seconds_after_finished of a day.

    job="room-sync" intentionally ignores league_id: the connector run only carries a
    league_id when the practice room URL included a leagueId query param, and practice is a
    singleton (/practice/sync-job refuses a second active connector). league_id stays a
    required query param for consistency with job="listener", where it is the only way to find
    the right run.
    """
    return _call(draft_control_service.draft_logs, league_id, job, tail)


@draft_router.post("/practice/sync-job", status_code=status.HTTP_202_ACCEPTED)
def start_practice_sync_job(payload: PracticeSyncJobRequest, force: bool = False):
    """Requests fantasy-browser-worker's draft_sync.js as the practice room connector run,
    pointed at a manually-joined ESPN mock/practice draft room. Distinct from /start's
    listener run; see module docstring.

    force=true retires whatever practice run is already there instead of refusing. Without it
    a wedged run is a dead end: the 409 tells the user to end the run first, and ending it is
    exactly what is failing. This is the escape hatch."""
    return _call(draft_practice_service.start_practice_sync_job, payload, force)


@draft_router.get("/practice/sync-job/status")
def get_practice_sync_job_status():
    return draft_status_service.practice_sync_job_status()


@draft_router.delete("/practice/sync-job", status_code=status.HTTP_200_OK)
def end_practice_sync_job():
    """Ends the practice run so leftover runs/Redis state can't interfere with a later run -
    the cleanup concern the issue explicitly calls out."""
    return _call(draft_practice_service.end_practice_sync_job)
