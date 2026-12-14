"""Pydantic response models for the roster deficit REST endpoint (src/api/roster.py)."""
from typing import Dict

from pydantic import BaseModel


class RosterPositionDeficit(BaseModel):
    rostered: int
    starters_required: int
    deficit: int
    net_vorp: float


class RosterDeficitsResponse(BaseModel):
    season: int
    week: int
    roster_snapshot: str
    teams: Dict[str, Dict[str, RosterPositionDeficit]]
