import os
import secrets
from typing import Annotated, Optional
from fastapi import APIRouter, Depends, Header, HTTPException, status
from src.schemas.triggers import (
    DraftPickTriggerPayload,
    LineupTriggerPayload,
    WaiverTriggerPayload,
)
from src.services import health_service, trigger_service
from src.services.activity_service import DependencyNotFoundError, DependencyRejectedError

router = APIRouter()

# Guards /v1/trigger/*, which bypass oauth2-proxy when called in-cluster. No default -
# OpenBao-injected in deployed environments, same convention as DB_PASSWORD.
TRIGGER_API_KEY = os.getenv("TRIGGER_API_KEY")


# Set by trigger_client from the calling job's run_log entry; the queued action is linked
# to that run as an output, which is how the audit log knows which run caused which move.
RunIdHeader = Annotated[
    Optional[str], Header(description="Run audit log id of the calling job, if any.")
]


def require_trigger_api_key(x_api_key: str = Header(...)) -> None:
    if not TRIGGER_API_KEY:
        raise HTTPException(
            status_code=500, detail="TRIGGER_API_KEY is not configured on this service."
        )
    if not secrets.compare_digest(x_api_key, TRIGGER_API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key.")


# ------------------------------------------------------------------------------
# ROUTE ENDPOINTS
# ------------------------------------------------------------------------------
@router.get("/livez", status_code=status.HTTP_200_OK)
async def liveness_check():
    """
    Kubernetes liveness probe: answers as long as the event loop is serving requests.
    It never checks Postgres or RabbitMQ, so a dependency outage takes the pod out of
    rotation through /v1/health (readiness) instead of restarting it.
    """
    return {"status": "alive"}


@router.get("/health", status_code=status.HTTP_200_OK)
def health_check():
    """
    Lightweight health probe verifying cluster connection liveness to internal datastores.
    Used natively by Kubernetes liveness and readiness tracking monitors.
    """
    try:
        health_service.check_dependencies()
    except health_service.DatabaseUnavailableError:
        raise HTTPException(
            status_code=503, detail="Stateful database tier connection unreachable."
        )
    except health_service.BrokerUnavailableError:
        raise HTTPException(
            status_code=503, detail="Event message bus broker unreachable."
        )

    return {"status": "healthy", "database": "connected", "broker": "connected"}


# Status code per trigger_service (and activity_service) exception; the detail is the message.
TRIGGER_ERROR_STATUS = {
    trigger_service.InternalPlayerIdError: 422,
    trigger_service.ChainedClaimNotAddOnlyError: 422,
    DependencyNotFoundError: 404,
    DependencyRejectedError: 409,
    trigger_service.DependencyUnavailableError: 503,
    trigger_service.PlayerRosteredElsewhereError: 409,
    trigger_service.PickSlotFilledError: 409,
    trigger_service.PickDeadlinePassedError: 409,
    trigger_service.TrackingUnavailableError: 503,
    trigger_service.DraftTargetUndeliveredError: 503,
}


def _submit(submit, payload, run_id):
    try:
        return submit(payload, run_id=run_id)
    except tuple(TRIGGER_ERROR_STATUS) as exc:
        raise HTTPException(TRIGGER_ERROR_STATUS[type(exc)], str(exc)) from exc


@router.post(
    "/trigger/lineup",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_trigger_api_key)],
)
def trigger_lineup_swap(payload: LineupTriggerPayload, x_run_id: RunIdHeader = None):
    """
    Asymmetric API gateway: Translates incoming high-level HTTP payloads into structured
    persistent queue messages inside RabbitMQ to activate automated browser worker scripts.
    """
    return _submit(trigger_service.submit_lineup, payload, x_run_id)


@router.post(
    "/trigger/waiver",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_trigger_api_key)],
)
def trigger_waiver_claim(payload: WaiverTriggerPayload, x_run_id: RunIdHeader = None):
    """
    Waiver-claim counterpart to /trigger/lineup: publishes a live waiver
    evaluation's recommended add/drop to the click-bot queue. Same asymmetric gateway shape
    as /trigger/lineup - HTTP in, durable AMQP message out. No deadline handling (no pick
    clock); the activity outbox dedupes a repeated idempotency_key for the waiver week.
    """
    return _submit(trigger_service.submit_waiver_claim, payload, x_run_id)


@router.post(
    "/trigger/draft-pick",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_trigger_api_key)],
)
def trigger_draft_pick(payload: DraftPickTriggerPayload, x_run_id: RunIdHeader = None):
    """
    Draft-day counterpart to /trigger/lineup: publishes the live optimizer's
    recommended draft target to the click-bot queue. Same asymmetric gateway shape -
    HTTP in, durable AMQP message out - the optimizer module never touches pika directly.
    """
    return _submit(trigger_service.submit_draft_pick, payload, x_run_id)
