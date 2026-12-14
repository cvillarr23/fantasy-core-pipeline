"""
Weekly head-to-head matchup REST endpoint (fantasy-web-ui's Matchup page).

Thin controller over src.services.matchup_service, mirroring src/api/roster.py's
pattern of splitting a REST surface out of the MCP-only layer.
"""
import logging
from typing import Optional

from espn_api.requests.espn_requests import ESPNAccessDenied, ESPNInvalidLeague, ESPNUnknownError
from fastapi import APIRouter, HTTPException, Query

from src.nfl_schedule import RegularSeasonOverError, WeekResolutionError
from src.schemas.live import GameDetailResponse, MatchupFeedResponse
from src.schemas.matchup import MatchupResponse, RosterResponse, ScoreboardResponse
from src.services import live_service
from src.services.matchup_service import (
    ESPNTimeoutError,
    NoMatchupFoundError,
    get_current_team_matchup,
    get_current_team_roster,
    get_league_scoreboard,
)

logger = logging.getLogger("MatchupRoutes")
matchup_router = APIRouter()
scoreboard_router = APIRouter()


@matchup_router.get("", response_model=MatchupResponse)
def get_matchup(
    season: int,
    week: int,
    team_id: Optional[str] = Query(
        None, description="ESPN team id whose matchup to show as `our_team`. Defaults to our team."
    ),
):
    """The matchup of one team for a season and week: our team by default, or any league team
    via `team_id`, which then fills `our_team` with that team and `opponent` with its opponent.
    An unknown `team_id` is a 404."""
    try:
        return live_service.overlay_matchup(get_current_team_matchup(season, week, team_id))
    except NoMatchupFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ESPNTimeoutError as e:
        logger.error(f"ESPN timed out while building matchup for season={season} week={week}: {e}")
        raise HTTPException(status_code=504, detail="ESPN request timed out")
    except (ESPNAccessDenied, ESPNInvalidLeague, ESPNUnknownError) as e:
        logger.error(f"ESPN unreachable while building matchup for season={season} week={week}: {e}")
        raise HTTPException(status_code=502, detail="Could not reach ESPN")
    except Exception as e:
        logger.error(f"Failed to compute matchup for season={season} week={week}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to compute matchup: {str(e)}")


@matchup_router.get("/feed", response_model=MatchupFeedResponse)
def get_matchup_feed(
    season: int,
    week: int,
    limit: int = Query(50, ge=1, le=200),
    before: Optional[str] = None,
):
    """Plays and recent news for both sides' players, newest first. Empty unless the poller is
    running this season and week."""
    try:
        return live_service.load_feed(season, week, limit, before)
    except Exception as e:
        logger.error(f"Failed to build matchup feed for season={season} week={week}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to build matchup feed: {str(e)}")


@matchup_router.get("/games/{event_id}", response_model=GameDetailResponse)
def get_matchup_game(event_id: str, season: int, week: int):
    """One NFL game in this week's matchup: header, each side's starters' fantasy points from
    it, the matchup players in it with their scoring breakdown, and its plays."""
    try:
        return live_service.load_game_detail(event_id, season, week)
    except live_service.LiveGameNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except live_service.LiveSnapshotUnavailableError as e:
        logger.error(f"Live snapshot unavailable for game {event_id}: {e}")
        raise HTTPException(status_code=503, detail="The live snapshot is unavailable")


@matchup_router.get("/scoreboard", response_model=ScoreboardResponse)
@scoreboard_router.get("", response_model=ScoreboardResponse)
def get_scoreboard(season: int, week: int):
    try:
        return get_league_scoreboard(season, week)
    except ESPNTimeoutError as e:
        logger.error(f"ESPN timed out while building scoreboard for season={season} week={week}: {e}")
        raise HTTPException(status_code=504, detail="ESPN request timed out")
    except (ESPNAccessDenied, ESPNInvalidLeague, ESPNUnknownError) as e:
        logger.error(f"ESPN unreachable while building scoreboard for season={season} week={week}: {e}")
        raise HTTPException(status_code=502, detail="Could not reach ESPN")
    except Exception as e:
        logger.error(f"Failed to compute scoreboard for season={season} week={week}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to compute scoreboard: {str(e)}")


@matchup_router.get("/roster", response_model=RosterResponse)
def get_lineup_roster(season: int, week: int | None = None):
    try:
        return get_current_team_roster(season, week) if week is not None else get_current_team_roster(season)
    except (ESPNAccessDenied, ESPNInvalidLeague, ESPNUnknownError) as e:
        logger.error(f"ESPN unreachable while building roster for season={season}: {e}")
        raise HTTPException(status_code=502, detail="Could not reach ESPN")
    except WeekResolutionError as e:
        logger.warning(f"Upcoming week unavailable for roster season={season}: {e}")
        raise HTTPException(status_code=503, detail="Current week is unavailable. Retry or select a week manually.")
    except RegularSeasonOverError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        logger.error(f"Failed to compute roster for season={season}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to compute roster: {str(e)}")
