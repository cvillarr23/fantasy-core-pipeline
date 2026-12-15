"""
Waiver recommendation REST endpoint (fantasy-web-ui's waiver recommendation panel).

Thin controller over src.services.waiver_service, mirroring src/api/roster.py's pattern
of splitting a REST surface out of the MCP-only layer.
"""
import logging
from typing import Literal, Optional

from fastapi import APIRouter, HTTPException, Query

from src.schemas.waiver import FreeAgentsResponse, WaiverRecommendationsResponse
from src.services.waiver_service import WaiverInputsUnavailableError, compute_waiver_recommendations
from src.services.free_agent_service import browse_free_agents

logger = logging.getLogger("WaiverRoutes")
waiver_router = APIRouter()


@waiver_router.get("/free-agents", response_model=FreeAgentsResponse)
def get_free_agents(
    season: int = Query(..., ge=1),
    week: int = Query(..., ge=1, le=18),
    position: Optional[str] = Query(None, min_length=1),
    q: Optional[str] = None,
    sort: Literal["vorp", "projected"] = "vorp",
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    try:
        return browse_free_agents(season, week, position, q, sort, limit, offset)
    except WaiverInputsUnavailableError as exc:
        raise HTTPException(status_code=503, detail=f"Free agents unavailable: {exc}")
    except Exception as exc:
        logger.exception("Failed to browse free agents for season=%s week=%s", season, week)
        raise HTTPException(status_code=500, detail=f"Failed to browse free agents: {exc}")


@waiver_router.get("/recommendations", response_model=WaiverRecommendationsResponse)
def get_waiver_recommendations(season: int, week: int, horizon: int = Query(4, ge=1, le=18)):
    try:
        return compute_waiver_recommendations(season, week, horizon)
    except WaiverInputsUnavailableError as e:
        raise HTTPException(status_code=503, detail=f"Waiver recommendations unavailable: {e}")
    except Exception as e:
        logger.error(f"Failed to compute waiver recommendations for season={season} week={week}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to compute waiver recommendations: {str(e)}")
