"""Request and response models for the draft-day control plane (`src/api/draft.py`)."""
from typing import List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

from src.schemas.espn_ownership import EspnOwnership

# How many execution_log error rows GET /v1/draft/status returns.
RECENT_ERRORS_LIMIT = 5


class DraftConfigPayload(BaseModel):
    league_id: str = Field(..., description="ESPN league identifier the draft listener run should target")
    team_id: str = Field(..., description="Our own team_id within that league")
    season: int = Field(..., description="Season year, e.g. 2026")
    mode: Literal["live", "practice"] = Field("live", description="'practice' for ESPN mock draft rooms; tags the run/status so a practice run is never mistaken for the real Draft Day")
    auto_publish_enabled: bool = Field(True, description="Manual kill switch for hold_and_publish's auto-publish. Defaults True so existing callers that never send this field see no behavior change.")


class DraftAutoPublishRequest(BaseModel):
    league_id: str = Field(..., description="League whose auto-publish kill switch should be toggled")
    enabled: bool = Field(..., description="False disables auto-publish (recorded as disabled_by='manual'); true re-enables it (clears disabled_by)")


class DraftPickSummary(BaseModel):
    pick_number: int
    round: Optional[int]
    team_id: str
    player_id: Optional[str] = Field(
        None,
        description=(
            "Internal players.player_id (Sleeper-namespaced). Null when the ESPN->internal crosswalk "
            "has no entry for this player - always the case for K and D/ST, which players does not carry."
        ),
    )
    espn_player_id: Optional[str] = Field(
        None,
        description="ESPN's own player id, as it arrived on the draft stream. Null only on picks recorded before this column existed.",
    )
    was_autodrafted: Optional[bool] = Field(
        None,
        description="True if this pick landed on a different player than the last target we actually attempted to publish for its pick_number (or no attempt was ever recorded, e.g. auto-publish was off) - i.e. ESPN's clock ran out and the room picked on our behalf rather than our recommendation landing. Only ever meaningful for our own team's picks; always null for opponent picks, since the concept of 'a target we attempted' does not apply to them.",
    )
    name: Optional[str] = Field(None, description="Joined from players; null if the player row is missing")
    position: Optional[str] = Field(None, description="Joined from players; null if the player row is missing")
    vorp_score: Optional[float] = Field(None, description="Player's most recent weekly_stats.vorp_score - a CURRENT pipeline value, not a snapshot frozen at pick time. Null if the player has no weekly_stats row (e.g. no crosswalk entry) or has no VORP computed yet.")
    projected_points: Optional[float] = Field(None, description="Player's most recent weekly_stats.projected_points, same current-value caveat as vorp_score.")
    scarcity_multiplier: Optional[float] = Field(None, description="Player's most recent weekly_stats.scarcity_multiplier, same current-value caveat as vorp_score.")
    matchup_coefficient: Optional[float] = Field(None, description="Player's most recent weekly_stats.matchup_coefficient, same current-value caveat as vorp_score.")
    espn: Optional[EspnOwnership] = Field(None, description="ESPN's market signal for this player (latest week captured this season); null when ESPN has no row for them or player_id is null.")


class TeamAggregate(BaseModel):
    total_vorp: float = Field(..., description="Sum of vorp_score across this team's drafted players with a weekly_stats row, using each player's most recent row - a CURRENT snapshot recomputed on every /status call, not a running total frozen pick-by-pick.")
    total_projected_points: float = Field(..., description="Sum of projected_points across this team's drafted players, same current-snapshot caveat as total_vorp.")
    position_counts: dict[str, int] = Field(default_factory=dict, description="Drafted player count per position (e.g. {'RB': 3, 'WR': 4}). Players with no players-table match (K/D-ST with no crosswalk entry) are omitted, not bucketed under a synthetic key.")
    most_recent_pick_value_alert: bool = Field(False, description="True if this team's single most recent pick landed VALUE_ROUND_THRESHOLD or more rounds later than its overall-VORP-rank would predict (see most_recent_pick_expected_round) - a 'great value' signal, not a claim the pick was objectively good.")
    most_recent_pick_vorp_rank: Optional[int] = Field(None, description="Overall vorp_score rank (1 = highest) of this team's most recent pick, across every player with a weekly_stats row - drafted or not. Null if that player has no vorp_score.")
    most_recent_pick_expected_round: Optional[int] = Field(None, description="ceil(most_recent_pick_vorp_rank / team_count) - the round a player at this VORP rank would be expected to go in a straight VORP-order draft. Null if vorp_rank or team_count is unavailable.")


class DraftStatusResponse(BaseModel):
    league_id: str
    season: int
    mode: str = Field(..., description="'live' or 'practice', sourced from the draft_config row for this league")
    auto_publish_enabled: bool = Field(True, description="Manual kill switch for hold_and_publish's auto-publish; True (fail-open) when the draft_config row is unavailable")
    auto_publish_disabled_by: Optional[str] = Field(None, description="'manual' if an operator disabled auto-publish via POST /v1/draft/auto-publish, 'circuit_breaker' if a future automatic safety net tripped it, null if auto-publish has never been disabled for this league")
    job_state: str = Field(..., description="Active/Succeeded/Failed/Unknown, from the listener run's k8s Job, or its run_log row once the Job is gone")
    recommendation: dict = Field(..., description="Latest recommendation from the draft solver (draft:{league_id}:board), empty if none yet")
    last_clicker_action: Optional[str] = Field(None, description="Human-readable outcome of WORKER-06's most recent click for this league (e.g. 'Drafted Breece Hall at 14:32:05', or a failure message), sourced from execution_log; null until the click bot has confirmed a pick")
    recent_picks: List[DraftPickSummary]
    team_ids: List[str] = Field(
        default_factory=list,
        description="Every team_id in the league, from draft_slots, in slot order - independent of who has picked so far. Unlike team_rosters/team_aggregates (which only ever gain a key once a team's first pick lands), this is the source of truth for rendering one comparison column per team, including teams with zero picks. Empty if draft_slots hasn't been synced yet.",
    )
    team_rosters: dict[str, List[DraftPickSummary]] = Field(
        default_factory=dict,
        description="All draft picks grouped by team_id for full-roster rendering, ordered by pick_number ascending within each team",
    )
    team_aggregates: dict[str, TeamAggregate] = Field(
        default_factory=dict,
        description="Per-team VORP/projected-points totals, position breakdown, and a value-pick alert for that team's most recent pick - keyed by team_id, same keys as team_rosters.",
    )
    on_the_clock_team_id: Optional[str] = Field(None, description="fantasy-browser-worker's live SELECTING WS frame when available (real-time, no chicken-and-egg gap for a team's own round-1 pick); falls back to our own snake-draft derivation, which is null until every team's round-1 slot is known, and again once the draft is complete - there is no next pick to be on the clock for")
    autodraft_active_team_id: Optional[str] = Field(None, description="Team whose ESPN autodraft is currently toggled on, from fantasy-browser-worker's live AUTODRAFT WS frame. Null if no team currently has it active or the signal hasn't been seen yet - this is a live toggle state, not a history of past autodrafted picks")
    draft_state: Literal["waiting", "active", "complete"] = Field(..., description="'waiting' before the first pick, 'active' while picks remain, 'complete' once picks_seen reaches every team's full roster - independent of pipeline_health, so a finished draft is never rendered as a degraded connection")
    pipeline_health: str = Field(..., description="'healthy' iff Postgres/Redis both respond and, while the draft is still active, the listener run's Job is Active and the listener's last-processed timestamp is fresh; a 'complete' draft only requires Postgres/Redis, since its run is expected to have exited, else 'degraded'")
    connector_health: Optional[dict] = Field(
        None,
        description=(
            "fantasy-browser-worker's draft:{league_id}:health heartbeat, forwarded verbatim "
            "(ws_connected, dom_observer, pick_silence_ms, last_pick_seen_at, picks_known, "
            "ledger_stats, per-tier ingest counters). Deliberately independent of "
            "pipeline_health - an evicted/blind connector and an unhealthy listener are "
            "different failures that must stay separately visible. Null if the connector has "
            "never written a heartbeat, its 1h TTL expired, or the key was malformed."
        ),
    )
    recent_errors: List[dict] = Field(default_factory=list, description=f"Most recent draft-related error rows from execution_log (limit {RECENT_ERRORS_LIMIT})")
    listener_state: Literal["Active", "Starting", "Failed", "Unknown", "Complete"] = Field(
        ...,
        description="League-scoped listener lifecycle state derived from the draft board hash and Job status. 'Complete' is the one terminal value the board's own explicit state - not job_state - can win with even though the Job is no longer Active.",
    )
    listener_last_event_at: Optional[str] = Field(
        None,
        description="Most recent listener event timestamp as ISO-8601 UTC string.",
    )
    listener_error: Optional[str] = Field(
        None,
        description="Most recent listener error text, if one was reported by the draft listener runtime.",
    )


class DraftPauseRequest(BaseModel):
    league_id: str = Field(..., description="League whose auto-draft should be paused/resumed")
    pick_number: Optional[int] = Field(None, description="Pick to pause; defaults to the next pick currently on the recommendation board")


class PracticeSyncJobRequest(BaseModel):
    room_url: str = Field(..., description="ESPN mock/practice draft room URL, obtained by manually joining the room in a real browser first (auto-join is blocked by ESPN's reCAPTCHA)")

    @field_validator("room_url")
    @classmethod
    def _room_url_must_be_https(cls, v: str) -> str:
        if not v.startswith("https://"):
            raise ValueError("room_url must be an https:// URL")
        return v
