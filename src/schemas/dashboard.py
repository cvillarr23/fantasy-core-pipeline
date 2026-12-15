"""Pydantic request models for the league dashboard REST endpoints (src/api/dashboard.py)."""
from typing import Literal

from pydantic import BaseModel, Field


class MoveRequest(BaseModel):
    kind: Literal["waiver", "trade"]
    season: int = Field(ge=2000, le=2100)
    start_week: int = Field(ge=1, le=18)
    end_week: int = Field(ge=1, le=18)
    incoming_espn_ids: list[str] = Field(min_length=1, max_length=20)
    outgoing_espn_ids: list[str] = Field(default_factory=list, max_length=20)
