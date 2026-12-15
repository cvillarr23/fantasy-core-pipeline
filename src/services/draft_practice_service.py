"""The practice draft room: starting, inspecting and ending its connector run.

POST /v1/draft/practice/sync-job (cvillarr23/fantasy-web-ui#9) starts fantasy-browser-worker's
draft_sync.js against a practice/mock room URL a human joined by hand. This is a *different* run
than /start's draft_matrix.py listener. Practice is a singleton: one room connector, one config
row, so a new room replaces the old one. Errors are `draft_control_service`'s, mapped to status
codes by `src/api/draft.py`.
"""
import logging
import threading
import uuid
from contextlib import contextmanager
from typing import Optional
from urllib.parse import parse_qs, urlparse

from src.k8s_client import K8S_REQUEST_TIMEOUT_SECONDS
from src.schemas.draft import PracticeSyncJobRequest
from src.services import draft_control_service, draft_run_service, draft_state_service
from src.services.draft_control_service import (
    DraftConflictError,
    DraftError,
    DraftOperationError,
    DraftRunNotFoundError,
    _run_ids,
)
from src.services.draft_run_service import DraftLauncherUnavailableError

logger = logging.getLogger("DraftControlPlane")


PRACTICE_START_LOCK_KEY = "draft:practice:start-lock"
# Derived from the real worst case, not guessed. A start can run two full termination waits (the
# connector's and the listener's), each TERMINATION_MAX_POLLS iterations of a bounded apiserver
# call plus a sleep, then the run requests. A lease shorter than that expires mid-start, which
# lets a second request acquire the lock and start a connector alongside the first - the overlap
# the lock exists to prevent, reintroduced by the timeout.
PRACTICE_START_LOCK_TTL_SECONDS = int(
    2 * draft_run_service.TERMINATION_MAX_POLLS
    * (K8S_REQUEST_TIMEOUT_SECONDS + draft_run_service.TERMINATION_POLL_INTERVAL_SECONDS)
    + 4 * K8S_REQUEST_TIMEOUT_SECONDS
)
PRACTICE_START_LOCK_RENEW_INTERVAL_SECONDS = max(1, PRACTICE_START_LOCK_TTL_SECONDS // 4)

# Compare-and-delete: release only if we still hold the lease. A plain DELETE would drop whoever
# owns it now, which after an expiry is a DIFFERENT request - so the naive version actively
# creates the double-start it is meant to prevent.
_RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""

_RENEW_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('expire', KEYS[1], ARGV[2])
end
return 0
"""


@contextmanager
def _practice_start_lock():
    """Serialises teardown-then-create so two concurrent starts cannot both find the room empty
    and then both start a connector.

    The check and the run request are separated by up to a minute of termination polling, so
    the window is wide, and two connectors publishing into the same Stream is exactly what every
    other guard here exists to prevent.

    Best-effort by design: if Redis is unreachable we proceed unlocked rather than refusing to
    start a draft, since the active-run check still catches the common case and an
    unavailable lock service must not be a hard dependency of starting a run. That fail-open only
    holds because _redis_client() now has finite socket timeouts - without them an unresponsive
    Redis would hang here forever instead of raising."""
    token = str(uuid.uuid4())
    r_client = None
    try:
        r_client = draft_state_service._redis_client()
        acquired = bool(r_client.set(PRACTICE_START_LOCK_KEY, token, nx=True, ex=PRACTICE_START_LOCK_TTL_SECONDS))
    except Exception as e:
        logger.warning(f"Could not acquire the practice start lock ({e}); proceeding without it.")
        yield
        return

    if not acquired:
        raise DraftConflictError(
            "Another practice draft start is already in progress. Retry in a few seconds.",
        )
    stop_renewal = threading.Event()

    def _renew_lock_lease():
        while not stop_renewal.wait(PRACTICE_START_LOCK_RENEW_INTERVAL_SECONDS):
            try:
                renewed = r_client.eval(
                    _RENEW_LOCK_LUA,
                    1,
                    PRACTICE_START_LOCK_KEY,
                    token,
                    PRACTICE_START_LOCK_TTL_SECONDS,
                )
                if not renewed:
                    logger.warning("Practice start lock lease is no longer owned; stopping lease renewal.")
                    return
            except Exception as e:
                logger.warning(f"Could not renew the practice start lock lease ({e}); will retry.")

    renewal_thread = threading.Thread(target=_renew_lock_lease, daemon=True)
    renewal_thread.start()
    try:
        yield
    finally:
        stop_renewal.set()
        renewal_thread.join(timeout=1)
        try:
            r_client.eval(_RELEASE_LOCK_LUA, 1, PRACTICE_START_LOCK_KEY, token)
        except Exception as e:
            logger.warning(f"Could not release the practice start lock ({e}); it expires in {PRACTICE_START_LOCK_TTL_SECONDS}s.")


def _force_teardown_for_start() -> None:
    """Retires the existing practice run for ?force=true, insisting the connector is gone.

    Teardown reports success as long as the listener was retired, even when the connector
    outlived its wait. Starting a replacement then would leave two connectors publishing into
    draft_picks:{league}:{season} at once - precisely the overlap this guard exists to prevent."""
    try:
        teardown = _teardown_practice_run(strict_cleanup=True)
    except DraftError:
        raise
    except Exception as e:
        raise DraftOperationError(f"Could not tear down the existing practice run: {e}")
    if not teardown["connector_gone"]:
        raise DraftConflictError(
            f"The existing practice room connector ({teardown['job_name']}) was cancelled but has not "
            "stopped yet. Starting another now would let two connectors publish into the same "
            "draft Stream. Retry in a few seconds."
        )


def _refuse_while_practice_active() -> None:
    try:
        active = draft_run_service.active_practice_connectors()
    except Exception as e:
        raise DraftOperationError(f"Could not check for an active practice run: {e}")
    if active:
        raise DraftConflictError("A practice draft-sync run is already active - end it before starting another, or retry with force=true.")


def _clear_room_league_for_new_connector(room_league_id: Optional[str]) -> None:
    """Clears the room league's pick ledger and Stream before a new connector seeds from them.

    No connector is running at this point, so this is the one safe moment, and it covers a run
    the watcher retired (lapsed heartbeat) without anyone calling DELETE. It's skipped while a
    practice listener still consumes that league - a connector restarted mid-draft should pick
    up where the old one left off - and fails closed, since a new connector seeding from the
    previous run's ledger drops the real picks as duplicates."""
    if room_league_id is None:
        return
    try:
        listening = any(
            run.params.get("league_id") == room_league_id
            for run in draft_run_service.active_practice_listeners()
        )
        if not listening:
            draft_state_service.clear_league_draft_state(room_league_id, include_pick_stream=True, raise_on_error=True)
    except Exception as e:
        raise DraftOperationError(
            f"Could not clear the previous practice run's Redis state for league {room_league_id} "
            f"({e}). Starting a connector now would let it seed from that run's pick ledger."
        )


def _start_practice_sync_job_locked(payload: PracticeSyncJobRequest, force: bool):
    """The body of the endpoint, held under the start lock so the active check / teardown and
    the run request cannot be interleaved by a concurrent request."""
    if force:
        _force_teardown_for_start()
    else:
        _refuse_while_practice_active()

    room_league_id = parse_qs(urlparse(payload.room_url).query).get("leagueId", [None])[0]
    _clear_room_league_for_new_connector(room_league_id)
    try:
        started = draft_run_service.start_practice_connector(payload.room_url, room_league_id)
    except DraftLauncherUnavailableError as e:
        logger.error(f"Job launcher cannot start the practice room connector: {e}")
        raise DraftLauncherUnavailableError(f"Job launcher cannot start the practice room connector: {e}")
    except Exception as e:
        logger.error(f"Failed to request the practice room connector run: {e}")
        raise DraftOperationError(f"Failed to request the practice room connector run: {str(e)}")

    return {"status": "accepted", **started}


def _clear_connector_leagues(league_ids: list, strict_cleanup: bool) -> None:
    """Clears each retired connector's league. draft_control_service.retire_practice_listeners only clears leagues
    it found a *listener* for, and the listener may have finished already while the connector
    was still up. Idempotent, so re-clearing a league costs a no-op DELETE."""
    for league_id in league_ids:
        try:
            draft_state_service.clear_league_draft_state(league_id, include_pick_stream=True, raise_on_error=strict_cleanup)
        except Exception as e:
            raise DraftOperationError(
                f"The practice run was retired but its Redis state for league {league_id} could not be "
                f"cleared ({e}). Starting a replacement now would let it seed from the previous run's "
                "pick ledger, so it has been stopped instead. Retry once Redis is reachable."
            )


def _teardown_practice_run(strict_cleanup: bool = False) -> dict:
    """Retires the practice room connector and its listener, and clears their Redis state.

    Split out of the DELETE endpoint so POST ?force=true can reuse it. Returns the connector's
    k8s Job name (None if there was none), the listener runs cancelled, and whether the
    connector actually stopped. Deliberately does NOT treat "nothing was running" as an error -
    only the endpoint decides whether that deserves a 404.

    Every active connector run, not just the newest: there is normally one, but concurrent
    starts can leave more, and retiring only the newest would report connector_gone=True while
    an older publisher was still writing to the same Stream - exactly the guarantee
    ?force=true relies on before starting a replacement.

    connector_gone=False means a connector outlived the wait and may still be publishing. That
    is tolerable for DELETE, whose job is to retire the listener too, but NOT for ?force=true.
    The listener is retired either way (the connector is only half the run, and nothing else
    stops a listener mid-draft); only the pick-stream cleanup, the part the connector can race,
    is skipped.

    strict_cleanup makes a failed Redis delete fatal rather than logged. Redis cleanup is
    best-effort everywhere else on purpose, but a force start that proceeds after it failed
    hands the new connector the old run's ledger to seed from."""
    try:
        connectors = draft_run_service.active_practice_connectors()
    except Exception as e:
        logger.error(f"Failed to list practice room connector runs for teardown: {e}")
        raise DraftOperationError(f"Failed to list practice room connector runs: {str(e)}")

    connector_name = None
    connector_gone = True
    if connectors:
        connector_name = draft_run_service.k8s_job_name(connectors[0].job_name, connectors[0].run_id)
        try:
            connector_gone = draft_run_service.cancel_and_wait(_run_ids(connectors))
        except Exception as e:
            logger.error(f"Failed to cancel practice room connector runs: {e}")
            raise DraftOperationError(f"Failed to cancel the practice room connector: {str(e)}")
        if not connector_gone:
            logger.warning(
                f"Practice room connector run(s) {', '.join(_run_ids(connectors))} did not stop in time; "
                "retiring the listener anyway but leaving the pick ledger and Stream in place, since the "
                "connector may still be publishing to them."
            )

    try:
        cancelled_listeners = draft_control_service.retire_practice_listeners(clear_pick_stream=connector_gone)
    except Exception as e:
        detail = (
            f"Room connector {connector_name} was cancelled, but the draft-sync listener could not be: {e}"
            if connector_name
            else f"Failed to cancel the practice draft-sync listener: {e}"
        )
        raise DraftOperationError(detail)

    if connector_gone:
        league_ids = list(dict.fromkeys(run.params["league_id"] for run in connectors if run.params.get("league_id")))
        _clear_connector_leagues(league_ids, strict_cleanup)

    return {
        "job_name": connector_name,
        "connector_run_ids": _run_ids(connectors),
        "listener_runs_cancelled": cancelled_listeners,
        "connector_gone": connector_gone,
    }


def start_practice_sync_job(payload: PracticeSyncJobRequest, force: bool) -> dict:
    """Starts the practice room connector under the start lock; see the route's docstring."""
    with _practice_start_lock():
        return _start_practice_sync_job_locked(payload, force)


def end_practice_sync_job() -> dict:
    """Retires the practice run, or raises DraftRunNotFoundError when nothing was running."""
    result = _teardown_practice_run()
    if result["job_name"] is None and not result["listener_runs_cancelled"]:
        raise DraftRunNotFoundError("No practice draft-sync run exists.")
    return {"status": "deleted", **result}
