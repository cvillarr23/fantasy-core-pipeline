"""Pydantic models for the matchup, scoreboard and lineup roster endpoints (src/api/matchup.py)."""
from typing import List, Literal, Optional

from pydantic import BaseModel, Field

from src.schemas.espn_ownership import EspnOwnership
from src.schemas.live import LiveBlock, ScoreBreakdownLine
from src.schemas.projections import ProjectionSources


SLOT_NAMES = (
    "Trigger slot name (RB, WR, TE, FLEX, ... via lineup_solver.worker_slot), the names "
    "/v1/trigger/lineup takes. Not the roster line's slot name, where the flex slot is RB/WR/TE."
)


class SuggestedSwapMove(BaseModel):
    """A starter who must change slots so the swap's add fits. `player_id` is ESPN's id."""
    player_id: str
    name: str
    from_slot: str = Field(description=SLOT_NAMES)
    to_slot: str = Field(description=SLOT_NAMES)


class SuggestedSwap(BaseModel):
    """The solver's lineup hint on the line of the starter it would bench.

    `bench_for` is the added player's name, `add_player_id` his ESPN id, `slot` the trigger slot
    he ends in, and `moves` the displaced starters (empty for a plain swap). A chain swap is
    applied by benching this line's player, starting the add in `slot`, and re-slotting each
    move. `slot`, `from_slot` and `to_slot` are trigger slot names (RB, WR, TE, FLEX via
    `worker_slot`), not the roster line's names (the flex slot is `RB/WR/TE` there). `slot` is
    null only for a hint built before the field existed."""
    bench_for: str
    add_player_id: Optional[str] = None
    slot: Optional[str] = Field(default=None, description=SLOT_NAMES)
    moves: List[SuggestedSwapMove] = []


class PlayerLine(BaseModel):
    # ESPN's player id, the same as espn_id.
    player_id: str
    espn_id: str
    # players.player_id, which /v1/players/{id}/summary, /v1/news/recent and /v1/live/players
    # take. None when no player row matches espn_id or the lookup fails.
    core_player_id: Optional[str] = None
    name: str
    position: str
    jersey: Optional[str] = None
    slot: str
    # The player's NFL team as an nflverse code (`WAS`, not ESPN's `WSH`), the codes the `live`
    # block's home/away use. None when ESPN gives no team.
    pro_team: Optional[str] = None
    points: Optional[float]
    # The ESPN+Sleeper consensus from weekly_stats, the number the lineup optimizer ranks by.
    # ESPN's own box-score projection when the week has no stored projection for the player.
    projected_points: Optional[float]
    # The stored per-source split behind projected_points; None when it's ESPN's box-score value.
    projection_sources: Optional[ProjectionSources] = None
    # The player's NFL bye week; None when the schedule couldn't be read.
    bye_week: Optional[int] = None
    # Where the player's NFL game stands. None when the scoreboard can't be read, the team has no
    # game this week (bye; see bye_week), or the week is already stored as completed history.
    game_status: Optional[Literal["not_started", "in_progress", "final"]] = None
    # The poller's live snapshot (score, clock, stat line, live points). None when there is none
    # for this player; when set, `live.status` and `game_status` agree.
    live: Optional[LiveBlock] = None
    # A stored completed week's scoring breakdown, from the ESPN stats `sync_actual_scores`
    # kept; the lines sum to `points` (within 0.05). None for a live or upcoming week (see
    # `live.breakdown`), a week stored before per-stat points were kept, or when the league's
    # rules can't be read.
    breakdown: Optional[List[ScoreBreakdownLine]] = None
    headshot_url: str
    deficit_flag: bool
    suggested_swap: Optional[SuggestedSwap] = None


class TeamInfo(BaseModel):
    name: str
    logo_url: str
    score: float
    # ESPN's live projected total (totalProjectedPointsLive); when ESPN sends none (no game under
    # way) espn_api falls back to the sum of the starters' static pregame projections.
    projected: Optional[float]
    # ESPN's chance (0-1, two decimals) this team wins the matchup. The two sides sum to 1. ESPN
    # only sends it for the matchup period in progress; None for a finished or future week, a
    # stored completed week, or when ESPN can't be read.
    win_probability: Optional[float] = None


class TeamSide(BaseModel):
    team: TeamInfo
    starters: list[PlayerLine]
    bench: list[PlayerLine]


class MatchupResponse(BaseModel):
    season: int
    week: int
    our_team: TeamSide
    opponent: TeamSide


class ScoreboardTeamInfo(BaseModel):
    team_id: str
    name: str
    logo_url: str
    score: float
    projected: Optional[float]
    # Same meaning as TeamInfo.win_probability.
    win_probability: Optional[float] = None
    # Counts over the starting slots (bench and IR excluded); each starter is in exactly one,
    # so they sum to the slot count. All four are null on a bye or when the data is unknown.
    starters_playing: Optional[int] = None
    starters_yet_to_play: Optional[int] = None
    starters_done: Optional[int] = None
    starters_out: Optional[int] = None


class ScoreboardMatchup(BaseModel):
    home: Optional[ScoreboardTeamInfo] = None
    away: Optional[ScoreboardTeamInfo] = None


class ScoreboardResponse(BaseModel):
    season: int
    week: int
    matchups: list[ScoreboardMatchup]


class LineupPlayerLine(BaseModel):
    # ESPN's player id, the same as espn_id.
    player_id: str
    espn_id: str
    # Same meaning as PlayerLine.core_player_id.
    core_player_id: Optional[str] = None
    name: str
    position: str
    jersey: Optional[str] = None
    slot: str
    pro_team: str
    injury_status: Optional[str] = None
    # The player's NFL bye week; None when the schedule couldn't be read.
    bye_week: Optional[int] = None
    headshot_url: str
    deficit_flag: bool
    suggested_swap: Optional[SuggestedSwap] = None
    net_vorp: Optional[float] = None
    # The ESPN+Sleeper consensus from weekly_stats (see PlayerLine.projected_points).
    projected_points: Optional[float] = None
    projection_sources: Optional[ProjectionSources] = None
    rumor_sentiment: Optional[str] = None
    rumor_confidence: Optional[float] = None
    rumor_suggested_action: Optional[str] = None
    # {"action": "move_to_ir" | "activate_from_ir", "reason": ...}; display-only.
    ir_suggestion: Optional[dict] = None
    espn: Optional[EspnOwnership] = None


class RosterResponse(BaseModel):
    starters: list[LineupPlayerLine]
    bench: list[LineupPlayerLine]
    # An active player sitting in IR; ESPN rejects new transactions until they leave it.
    ir_blocking_transactions: bool = False
    # The league's lineup shape keyed by slot label ("QB", "BE", "IR", ...), so the lineup
    # page can show bench and IR capacity. None when the league's settings aren't synced.
    lineup_slot_counts: Optional[dict[str, int]] = None
