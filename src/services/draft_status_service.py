"""Read side of the draft-day control plane: GET /v1/draft/status (and /stream), and the practice
room connector's status.

`build_status` joins the listener run (`draft_run_service`), the Redis board and room snapshots
(`draft_state_service`) and the Postgres draft tables. Every datastore read degrades on its own,
so an outage shows up as `pipeline_health="degraded"` instead of an error.

execution_log has no `mode` column, but `_recent_execution_errors`/`_last_clicker_action` are
both scoped by `league_id` (and `_last_clicker_action` by `season` too) - since practice/live
configs always live under distinct league_ids (see CORE-18), a practice run's rows are naturally
excluded from a live league's /status the same way its runs and Redis keys already are, without
needing a dedicated column.
"""
import logging
import os
import time
from datetime import datetime, timezone
from math import ceil
from typing import Optional
from urllib.parse import parse_qs, urlparse

from espn_api.football.constant import POSITION_MAP, PRO_TEAM_MAP

from src.database import get_db_cursor
from src.ingestion.sync_kicker_dst import ESPN_TO_INTERNAL_TEAM
from src.optimization.draft_matrix import (
    compute_on_the_clock_team,
    compute_total_picks,
    load_league_config,
)
from src.schemas.draft import RECENT_ERRORS_LIMIT
from src.services import draft_run_service, draft_state_service
from src.services.espn_ownership import load_espn_ownership

logger = logging.getLogger("DraftControlPlane")

# Draft-sync listener defaults to week 1 preseason projections (matches draft_matrix.py's
# own --week CLI default) - draft config doesn't track a week, since a draft has none.
DRAFT_SYNC_WEEK = 1
DRAFT_STATUS_STALENESS_SECONDS = int(os.getenv("DRAFT_STATUS_STALENESS_SECONDS", "15"))


def listener_run(league_id: str):
    """(the league's newest listener run or None, whether the lookup actually succeeded).

    Absent and unreadable have to stay distinguishable. Callers use absence to decide that
    leftover Redis state describes a finished run; treating a database failure the same way
    would suppress a live run's error banner exactly when something is already wrong.
    """
    try:
        return draft_run_service.latest_listener(league_id), True
    except Exception as e:
        logger.error(f"Failed to look up the draft listener run for league {league_id}: {e}")
        return None, False


def _to_iso_timestamp(value) -> Optional[str]:
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(float(value), tz=timezone.utc).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError):
        return None


def _listener_status(job_state: str, recommendation: dict, listener_job_absent: bool = False) -> tuple:
    explicit_state = recommendation.get("listener_state")
    valid_states = {"Active", "Starting", "Failed", "Unknown", "Complete"}
    listener_state = explicit_state if explicit_state in valid_states else None

    listener_last_event_at = _to_iso_timestamp(
        recommendation.get("listener_last_event_at", recommendation.get("last_processed_pick_at"))
    )
    listener_error = recommendation.get("listener_error") or None

    if listener_job_absent:
        # No listener Job exists for this league, so whatever the board says describes a run
        # that has already ended. Reporting its final "Failed" and error text as the current
        # state is how a long-finished run keeps showing a fatal banner with nothing running -
        # there is no listener left to overwrite the board, and it has no TTL. The timestamp
        # is kept because "last seen at" is still true; the state and error are not.
        #
        # "Complete" (#82) is the one exception: unlike a stale "Active"/"Failed", it
        # describes a real, permanent fact about the run - the Job being gone (reaped/GC'd
        # after Succeeded) does not make a finished draft any less finished, so it must
        # survive here rather than fall back to "Unknown" the way every other explicit
        # state does.
        if listener_state == "Complete":
            return "Complete", listener_last_event_at, None
        return "Unknown", listener_last_event_at, None

    if job_state == "Failed":
        listener_state = "Failed"
    elif listener_state is None:
        if job_state == "Active":
            listener_state = "Active" if listener_last_event_at is not None else "Starting"
        else:
            listener_state = "Unknown"

    return listener_state, listener_last_event_at, listener_error


def _practice_room_identifier(run) -> Optional[str]:
    room_url = (run.params or {}).get("room_url") if run is not None else None
    if not room_url:
        return None
    parsed = urlparse(room_url)
    if parsed.fragment:
        return parsed.fragment
    return parse_qs(parsed.query).get("draftRoomId", [None])[0]


# Same "most recent weekly_stats row per player" LATERAL pattern as players.py's
# search_players - vorp_score/scarcity_multiplier/matchup_coefficient are only ever stored
# per (player, season, week), so "current value" means the latest row that exists, not a
# value scoped to the draft's own season/week (a draft happens before that week's stats do).
#
# vorp_score and projected_points both DEFAULT 0.0 in the schema, so a row the projection
# ingester created but the VORP pipeline hasn't reached yet reads as a real, if terrible,
# score rather than "not computed" - a materially different claim. scarcity_multiplier has
# no default and is written by that same VORP update, so it's null exactly until computation
# completes; gating on it (rather than trusting the raw score) turns "not computed yet" back
# into a genuine null instead of a misleading zero.
_WEEKLY_STATS_LATERAL_JOIN = """
    LEFT JOIN LATERAL (
        SELECT
            CASE WHEN scarcity_multiplier IS NOT NULL THEN vorp_score END AS vorp_score,
            CASE WHEN scarcity_multiplier IS NOT NULL THEN projected_points END AS projected_points,
            scarcity_multiplier, matchup_coefficient
        FROM weekly_stats
        WHERE player_id = p.player_id
        ORDER BY season DESC, week DESC
        LIMIT 1
    ) w ON true
"""


def _recent_picks(cursor, league_id: str, season: int, limit: int) -> list:
    """Left-joins players so the pick feed can render name/position without a separate
    per-pick lookup - LEFT JOIN (not INNER) so a pick still shows up even if its player
    row is somehow missing, just with name/position null rather than the whole pick
    vanishing from the feed. That is the normal case for K and D/ST, which the players
    table doesn't carry at all: espn_player_id is returned alongside so the feed can still
    identify the pick when the crosswalk has nothing to join to.

    Also LATERAL-joins weekly_stats for vorp_score/projected_points/scarcity_multiplier/
    matchup_coefficient - these are each player's most recent computed values (CURRENT
    pipeline state), not a snapshot frozen at the moment this pick happened. Null for any
    pick whose player has no weekly_stats row (same K/D-ST case as above, or a player with
    no VORP computed yet)."""
    cursor.execute(f"""
        SELECT d.pick_number, d.round, d.team_id, d.player_id, d.espn_player_id, p.name, p.position,
               w.vorp_score, w.projected_points, w.scarcity_multiplier, w.matchup_coefficient, d.was_autodrafted
        FROM draft_picks d
        LEFT JOIN players p ON d.player_id = p.player_id
        {_WEEKLY_STATS_LATERAL_JOIN}
        WHERE d.league_id = %s AND d.season = %s
        ORDER BY d.pick_number DESC
        LIMIT %s;
    """, (league_id, season, limit))
    return [
        {"pick_number": row[0], "round": row[1], "team_id": row[2], "player_id": row[3],
         "espn_player_id": row[4], "name": row[5], "position": row[6],
         "vorp_score": row[7], "projected_points": row[8],
         "scarcity_multiplier": row[9], "matchup_coefficient": row[10],
         "was_autodrafted": row[11]}
        for row in cursor.fetchall()
    ]


def _league_team_ids(cursor, league_id: str, season: int) -> list:
    """Every team_id in the league, in draft-slot order - the only source that knows about a
    team before its first pick lands. team_rosters/team_aggregates are built by grouping
    draft_picks rows, so a team with zero picks so far never gets a key in either dict; this
    is what lets the frontend still render a (empty) column for it."""
    cursor.execute("SELECT team_id FROM draft_slots WHERE league_id = %s AND season = %s ORDER BY slot_number ASC;", (league_id, season))
    return [row[0] for row in cursor.fetchall()]


def _team_rosters(cursor, league_id: str, season: int) -> dict:
    """Same query/columns as _recent_picks (including the weekly_stats LATERAL join), just
    unbounded and grouped by team_id instead of limited and DESC - see that function's
    docstring for the join rationale and the current-vs-historical-value caveat."""
    cursor.execute(f"""
        SELECT d.pick_number, d.round, d.team_id, d.player_id, d.espn_player_id, p.name, p.position,
               w.vorp_score, w.projected_points, w.scarcity_multiplier, w.matchup_coefficient, d.was_autodrafted
        FROM draft_picks d
        LEFT JOIN players p ON d.player_id = p.player_id
        {_WEEKLY_STATS_LATERAL_JOIN}
        WHERE d.league_id = %s AND d.season = %s
        ORDER BY d.team_id ASC, d.pick_number ASC;
    """, (league_id, season))

    rosters: dict[str, list] = {}
    for row in cursor.fetchall():
        team_id = row[2]
        if team_id not in rosters:
            rosters[team_id] = []
        rosters[team_id].append(
            {
                "pick_number": row[0],
                "round": row[1],
                "team_id": team_id,
                "player_id": row[3],
                "espn_player_id": row[4],
                "name": row[5],
                "position": row[6],
                "vorp_score": row[7],
                "projected_points": row[8],
                "scarcity_multiplier": row[9],
                "matchup_coefficient": row[10],
                "was_autodrafted": row[11],
            }
        )
    return rosters


# A pick landing this many rounds later than its overall-VORP-rank would predict counts as
# a "great value" alert. Module-level constant so it's one tunable spot, not a magic number
# buried in the query below.
VALUE_ROUND_THRESHOLD = 2


def _team_aggregates(cursor, league_id: str, season: int, team_count: Optional[int]) -> dict:
    """Per-team VORP/projected-points totals, position counts, and a value-pick alert for
    each team's single most recent pick.

    All three are read in one shot: a position-count/sum GROUP BY, a pool-wide VORP rank
    (drafted or not, so a pick can be ranked against the whole player pool without re-running
    the live scarcity/ILP recompute draft_matrix.py uses for recommendations - that pipeline
    answers "what should we draft next", not "how good, historically, was any given pick"),
    and each team's MAX(pick_number) to find "most recent". team_count is None whenever
    _resolve_draft_size couldn't determine it (see that function) - the value alert is
    skipped in that case (expected_round is undefined without it) rather than guessing.
    """
    cursor.execute(f"""
        SELECT d.team_id, p.position, COUNT(*) AS player_count,
               COALESCE(SUM(w.vorp_score), 0.0) AS position_vorp,
               COALESCE(SUM(w.projected_points), 0.0) AS position_projected_points
        FROM draft_picks d
        LEFT JOIN players p ON d.player_id = p.player_id
        {_WEEKLY_STATS_LATERAL_JOIN}
        WHERE d.league_id = %s AND d.season = %s
        GROUP BY d.team_id, p.position;
    """, (league_id, season))

    aggregates: dict[str, dict] = {}
    for team_id, position, player_count, position_vorp, position_projected_points in cursor.fetchall():
        team = aggregates.setdefault(team_id, {
            "total_vorp": 0.0,
            "total_projected_points": 0.0,
            "position_counts": {},
            "most_recent_pick_value_alert": False,
            "most_recent_pick_vorp_rank": None,
            "most_recent_pick_expected_round": None,
        })
        team["total_vorp"] += float(position_vorp)
        team["total_projected_points"] += float(position_projected_points)
        if position is not None:
            team["position_counts"][position] = player_count

    if team_count:
        # ranked_pool is scoped to this draft's own (season, DRAFT_SYNC_WEEK) row per player -
        # the same (season, week) load_undrafted_pool and compute_draft_recommendation use for
        # draft-time projections - rather than each player's all-time most recent weekly_stats
        # row. The shared _WEEKLY_STATS_LATERAL_JOIN deliberately ignores season for per-pick
        # display (showing a drafted player's current value), but reusing that here would pull
        # in a retired or otherwise-absent player's stale historical VORP as if it were live,
        # inflating the ranked pool and skewing every expected_round calculation that follows.
        # scarcity_multiplier IS NOT NULL excludes rows the VORP pipeline hasn't reached yet,
        # for the same reason _WEEKLY_STATS_LATERAL_JOIN gates on it above.
        cursor.execute(f"""
            WITH ranked_pool AS (
                SELECT player_id, RANK() OVER (ORDER BY vorp_score DESC) AS vorp_rank
                FROM weekly_stats
                WHERE season = %s AND week = %s AND scarcity_multiplier IS NOT NULL
            ),
            most_recent_picks AS (
                SELECT DISTINCT ON (d.team_id) d.team_id, d.round, d.player_id
                FROM draft_picks d
                WHERE d.league_id = %s AND d.season = %s
                ORDER BY d.team_id, d.pick_number DESC
            )
            SELECT mrp.team_id, mrp.round, r.vorp_rank
            FROM most_recent_picks mrp
            JOIN ranked_pool r ON r.player_id = mrp.player_id;
        """, (season, DRAFT_SYNC_WEEK, league_id, season))
        for team_id, pick_round, vorp_rank in cursor.fetchall():
            team = aggregates.setdefault(team_id, {
                "total_vorp": 0.0,
                "total_projected_points": 0.0,
                "position_counts": {},
                "most_recent_pick_value_alert": False,
                "most_recent_pick_vorp_rank": None,
                "most_recent_pick_expected_round": None,
            })
            expected_round = ceil(vorp_rank / team_count)
            team["most_recent_pick_vorp_rank"] = vorp_rank
            team["most_recent_pick_expected_round"] = expected_round
            if pick_round is not None:
                team["most_recent_pick_value_alert"] = (pick_round - expected_round) >= VALUE_ROUND_THRESHOLD

    return aggregates


def _resolve_draft_size(cursor, league_id: str, season: int) -> tuple:
    """(team_count, total_picks, picks_seen) for this league/season - resolved once here
    instead of separately in _on_the_clock_team_id and build_status's draft_state (#82).

    team_count resolution mirrors draft_matrix.league_team_count's own order (the synced
    ESPN value in league_settings, falling back to the season-scoped draft_config value a
    practice/mock room derives from pick arrivals) rather than calling that function
    directly - it takes a psycopg2 connection, not a cursor, and every caller here only
    ever holds a cursor (see get_db_cursor). Not vorp_matrix.load_league_config's own
    team_count field either, which is a hardcoded LIMIT-1 fallback (default 10) meant for
    CORE-05's generic pre-draft VORP math, not per-league accuracy - using it here would
    silently compute the wrong total_picks for any mock room that isn't exactly 10 teams.
    total_picks is None whenever team_count is unknown - "unknown", not "zero", since a
    None here must never be read as "already at zero picks needed"."""
    cursor.execute("SELECT team_count FROM league_settings WHERE league_id = %s;", (league_id,))
    row = cursor.fetchone()
    if row is None or not row[0]:
        cursor.execute("SELECT team_count FROM draft_config WHERE league_id = %s AND season = %s;", (league_id, season))
        row = cursor.fetchone()
    team_count = row[0] if row and row[0] else None

    total_picks = None
    if team_count:
        league_config = load_league_config(cursor)
        total_picks = compute_total_picks(team_count, league_config)

    cursor.execute("SELECT COALESCE(MAX(pick_number), 0) FROM draft_picks WHERE league_id = %s AND season = %s;", (league_id, season))
    picks_seen_row = cursor.fetchone()
    picks_seen = picks_seen_row[0] if picks_seen_row else 0

    return team_count, total_picks, picks_seen


def _on_the_clock_team_id(cursor, league_id: str, season: int, team_count: Optional[int], total_picks: Optional[int], picks_seen: int) -> Optional[str]:
    if team_count is None:
        return None
    if total_picks is not None and picks_seen >= total_picks:
        # #82: the draft is over - there is no next pick to be "on the clock" for, and
        # computing one anyway (the old behavior) is exactly what let a finished draft
        # keep reporting a team id for a pick number that will never happen.
        return None

    cursor.execute("SELECT team_id, slot_number FROM draft_slots WHERE league_id = %s AND season = %s;", (league_id, season))
    slot_map = {team_id: slot_number for team_id, slot_number in cursor.fetchall()}
    if not slot_map:
        return None

    return compute_on_the_clock_team(picks_seen + 1, team_count, slot_map)


def _recent_execution_errors(cursor, league_id: str, season: int, limit: int) -> list:
    """Scoped by league_id so a practice room's failures never surface in a live league's
    /status - execution_log has no dedicated mode column (see the module docstring), but
    practice/live configs always use distinct league_ids, so this filter alone keeps the
    two from ever mixing here.

    Also scoped by season, for the same reason _last_clicker_action is: a reactivated league
    keeps its league_id year over year, so without this next year's draft would open showing
    last year's failures as current. Rows with a null season are still included - producers
    other than the draft path do not set it, and dropping them would silently narrow what
    /status has always reported."""
    cursor.execute("""
        SELECT transaction_type, bot_name, error_message, executed_at
        FROM execution_log
        WHERE status <> 'success'
          AND error_message IS NOT NULL
          AND league_id = %s
          AND (season = %s OR season IS NULL)
          AND (transaction_type ILIKE 'draft%%' OR COALESCE(bot_name, '') ILIKE 'draft%%')
        ORDER BY executed_at DESC
        LIMIT %s;
    """, (league_id, season, limit))
    return [
        {
            "transaction_type": row[0],
            "bot_name": row[1],
            "error_message": row[2],
            "executed_at": row[3],
        }
        for row in cursor.fetchall()
    ]


def _last_clicker_action(cursor, league_id: str, season: int) -> Optional[str]:
    """Most recent draft_pick_click confirmation from fantasy-browser-worker's click bot
    (WORKER-06) for this league/season, formatted for direct display - not the raw row,
    since the dashboard has no other use for execution_log's internal shape here.

    Scoped by season, not just league_id: draft_picks/draft_slots are both keyed by
    (league_id, season) because a reactivated league keeps the same league_id year over
    year - without this, a new season's /status would show last season's final click
    until the first confirmation of the new draft comes in."""
    cursor.execute("""
        SELECT player_name, status, error_message, executed_at
        FROM execution_log
        WHERE transaction_type = 'draft_pick_click' AND league_id = %s AND season = %s
        ORDER BY executed_at DESC
        LIMIT 1;
    """, (league_id, season))
    row = cursor.fetchone()
    if row is None:
        return None
    player_name, row_status, error_message, executed_at = row
    if row_status == "success":
        return f"Drafted {player_name} at {executed_at:%H:%M:%S}"
    if row_status == "skipped_dry_run":
        # Was previously indistinguishable from silence: DRY_RUN wrote no row at all, so a
        # skipped pick looked exactly like nothing had happened yet. Surfacing it here is the
        # whole point - this status exists so a DRY_RUN skip is never mistaken for a timeout.
        return f"Skipped {player_name} at {executed_at:%H:%M:%S} - DRY_RUN was on, no submission was attempted"
    return f"Failed to draft {player_name}: {error_message}"


def _is_stale(job_state: str, recommendation: dict) -> bool:
    if job_state != "Active":
        return False
    last_processed_pick_at = recommendation.get("last_processed_pick_at")
    if last_processed_pick_at is None:
        return True
    try:
        return (time.time() - float(last_processed_pick_at)) > DRAFT_STATUS_STALENESS_SECONDS
    except (TypeError, ValueError):
        return True


# A draft happens before any week is played; week 18 makes the loader take the newest row of the season.
DRAFT_OWNERSHIP_WEEK = 18


def _attach_espn_ownership(cursor, season: int, recent_picks: list, team_rosters: dict, recommendation: dict) -> None:
    """Sets `espn` on every pick, ranked candidate and the ESPN suggestion, from one batched
    query. Applied on read because the market signal moves during a draft."""
    candidates = recommendation.get("top_candidates") or []
    suggestion = recommendation.get("espn_suggestion")
    targets = (
        recent_picks
        + [pick for picks in team_rosters.values() for pick in picks]
        + [c for c in candidates if isinstance(c, dict)]
        + ([suggestion] if suggestion else [])
    )
    ownership = load_espn_ownership(cursor, [t.get("player_id") for t in targets], season, DRAFT_OWNERSHIP_WEEK)
    for target in targets:
        espn = ownership.get(target.get("player_id"))
        target["espn"] = espn.model_dump() if espn is not None else None


def _resolve_espn_suggestion(cursor, staging: dict) -> Optional[dict]:
    """Joins fantasy-browser-worker's scraped ESPN suggested-pick (issue #80) against our own
    players/VORP data - the "API half" of CORE-19. staging is
    {"raw": <worker's draft:{league_id}:suggested payload>, "vorp_by_espn_id": {...}}; raw
    always carries at least an ESPN player_id, but its name/position_id/pro_team_id degrade
    to null if the worker's own player-pool lookup failed (see that repo's
    handleAutosuggestFrame) - handled the same way here, by falling through to the
    espn_id-less branch below.

    A `players` match (the common case - the worker's catalog uses ESPN's own ids, the same
    ones players.espn_id already carries) wins over the worker's own fields, since our row is
    authoritative. No match (K/D-ST, or any player the crosswalk hasn't caught up to) falls
    back to translating ESPN's numeric position_id/pro_team_id ourselves - reusing
    espn_api's own POSITION_MAP/PRO_TEAM_MAP and sync_kicker_dst's WSH->WAS normalization,
    the same way sync_league.py/sync_kicker_dst.py already do - rather than dropping the
    suggestion the issue asks to keep (null score, not a missing row).
    """
    raw = staging["raw"]
    espn_player_id = raw.get("player_id")
    if espn_player_id is None:
        return None
    espn_player_id = str(espn_player_id)

    cursor.execute("SELECT player_id, name, position, team FROM players WHERE espn_id = %s;", (espn_player_id,))
    row = cursor.fetchone()
    if row:
        player_id, name, position, team = row
    else:
        player_id = None
        name = raw.get("name")
        position = POSITION_MAP.get(raw.get("position_id"))
        pro_team = PRO_TEAM_MAP.get(raw.get("pro_team_id"))
        team = ESPN_TO_INTERNAL_TEAM.get(pro_team, pro_team)

    return {
        "espn_player_id": espn_player_id,
        "player_id": player_id,
        "name": name,
        "position": position,
        "team": team,
        "vorp_score": staging["vorp_by_espn_id"].get(espn_player_id),
        "suggested_at": raw.get("timestamp"),
    }


def build_status(league_id: str, season: int, limit: int) -> dict:
    """Every datastore read is isolated in its own try/except: a Postgres or Redis outage
    must surface as pipeline_health="degraded" in a normal 200 response (so the browser can
    make the documented auto-picker fallback decision), not escape as an unhandled
    exception that turns the whole endpoint into a 500."""
    # One lookup serves both: the run's Job phase, and whether a listener describes the board.
    run, listener_query_ok = listener_run(league_id)
    job_state = draft_run_service.run_job_state(run)

    redis_ok = True
    recommendation: dict = {}
    try:
        recommendation = draft_state_service.read_recommendation(league_id)
    except Exception as e:
        logger.error(f"Failed to read Redis recommendation board for league {league_id}: {e}")
        redis_ok = False

    # Deliberately its own try/except, isolated from redis_ok/pipeline_health above: the
    # connector and the listener fail independently, and conflating them is exactly what let
    # #81 hide an evicted, blind connector behind an otherwise-healthy listener.
    connector_health: Optional[dict] = None
    try:
        connector_health = draft_state_service.connector_health(league_id)
    except Exception as e:
        logger.error(f"Failed to read Redis connector health for league {league_id}: {e}")

    # Isolated from redis_ok/pipeline_health for the same reason connector_health is: a read
    # failure here must not misreport the whole pipeline as degraded over a signal that's
    # allowed to simply be absent (older worker version, or the frame hasn't arrived yet).
    espn_selecting_team_id: Optional[str] = None
    autodraft_active_team_id: Optional[str] = None
    try:
        espn_selecting_team_id = draft_state_service.espn_selecting_team_id(league_id)
        autodraft_active_team_id = draft_state_service.espn_autodraft_active_team_id(league_id)
    except Exception as e:
        logger.error(f"Failed to read Redis on-the-clock/autodraft state for league {league_id}: {e}")

    db_ok = True
    recent_picks: list = []
    team_ids: list = []
    team_rosters: dict = {}
    team_aggregates: dict = {}
    on_the_clock_team_id = None
    recent_errors: list = []
    last_clicker_action = None
    # Neither "picks have started" nor "the total is known" until proven otherwise - a
    # failed read below must default draft_state to "waiting", not accidentally "complete".
    total_picks = None
    picks_seen = 0
    # Popped here (unconditionally, before the DB block below can fail) rather than inside
    # the try, so this internal staging key can never leak into the response regardless of
    # whether the players join that resolves it succeeds.
    espn_suggestion_staging = recommendation.pop("_espn_suggestion_staging", None)
    # "unknown" (not "live") is the pre-query default: a Postgres outage must not let a
    # practice run get silently reported as mode="live" just because the mode SELECT never
    # ran - that would route a practice run into live monitoring precisely when db_ok is
    # already about to go false. Only a successful query that finds no draft_config row
    # falls back to "live" (today's pre-CORE-18 default for an unconfigured league).
    mode = "unknown"
    auto_publish_enabled = True
    auto_publish_disabled_by = None
    try:
        with get_db_cursor() as cursor:
            cursor.execute(
                "SELECT mode, auto_publish_enabled, auto_publish_disabled_by FROM draft_config WHERE league_id = %s;",
                (league_id,),
            )
            mode_row = cursor.fetchone()
            if mode_row is not None:
                mode, auto_publish_enabled, auto_publish_disabled_by = mode_row
            else:
                mode = "live"
            recent_picks = _recent_picks(cursor, league_id, season, limit)
            team_ids = _league_team_ids(cursor, league_id, season)
            team_rosters = _team_rosters(cursor, league_id, season)
            team_count, total_picks, picks_seen = _resolve_draft_size(cursor, league_id, season)
            team_aggregates = _team_aggregates(cursor, league_id, season, team_count)
            # ESPN's own live signal wins when present - see _espn_selecting_team_id's header
            # for why it's authoritative where our own derivation has a structural gap. Only
            # falls back to the derived value when the draft is still active (not "complete"):
            # ESPN's key has no TTL and nothing clears it once a draft ends the same way
            # draft:{league_id}:suggested didn't before PR #97, so trusting it unconditionally
            # here would resurrect a finished draft's last-known "on the clock" team forever.
            on_the_clock_team_id = espn_selecting_team_id if picks_seen < (total_picks or float("inf")) else None
            if on_the_clock_team_id is None:
                on_the_clock_team_id = _on_the_clock_team_id(cursor, league_id, season, team_count, total_picks, picks_seen)
            recent_errors = _recent_execution_errors(cursor, league_id, season, RECENT_ERRORS_LIMIT)
            last_clicker_action = _last_clicker_action(cursor, league_id, season)
            if espn_suggestion_staging is not None:
                espn_suggestion = _resolve_espn_suggestion(cursor, espn_suggestion_staging)
                if espn_suggestion is not None:
                    recommendation["espn_suggestion"] = espn_suggestion
            _attach_espn_ownership(cursor, season, recent_picks, team_rosters, recommendation)
    except Exception as e:
        logger.error(f"Failed to read draft picks/slots/mode for league {league_id}: {e}")
        db_ok = False

    # #82: "complete" is a first-class terminal state, not "degraded" - a finished draft's
    # k8s Job is expected to no longer be Active (draft_matrix.run_draft_listener exits
    # cleanly once it observes the same total_picks threshold), so requiring job_state ==
    # "Active" here is exactly what used to make a normal finished run report "degraded".
    if total_picks is not None and picks_seen >= total_picks:
        draft_state = "complete"
    elif picks_seen == 0:
        draft_state = "waiting"
    else:
        draft_state = "active"

    if draft_state == "complete":
        pipeline_health = "healthy" if db_ok and redis_ok else "degraded"
        # Unlike top_candidates/recommended_player_id (a real record of the last thing this
        # pipeline recommended, harmless to keep showing after the draft ends), ESPN's
        # suggested pick is an artifact of its live draft-room UI specifically saying "here's
        # who's up next" - and nothing ever clears draft:{league_id}:suggested once the draft
        # is over (it has no TTL and isn't touched by draft completion, only by /start or
        # /stop - reviewer-caught, PR #97). Once complete, there is no "next" anymore, so
        # showing the last-seen suggestion (and its VORP) as though still current is actively
        # misleading rather than merely stale.
        recommendation.pop("espn_suggestion", None)
    else:
        pipeline_health = "healthy" if job_state == "Active" and db_ok and redis_ok and not _is_stale(job_state, recommendation) else "degraded"
    listener_job_absent = listener_query_ok and draft_run_service.ended_without_outcome(run)
    listener_state, listener_last_event_at, listener_error = _listener_status(
        job_state,
        recommendation,
        # Only a successful query that found nothing counts as absent. A failed read leaves
        # this False so a genuine error stays visible.
        listener_job_absent=listener_job_absent,
    )
    if listener_job_absent:
        # The board's recommendation is as dead as its listener_state: recommended player,
        # pick number and top_candidates all describe a run that has already ended, and there
        # is nothing left to refresh them. Suppressing the error while still serving the stale
        # top picks would just make the staleness harder to notice.
        recommendation = {}

    return {
        "league_id": league_id,
        "season": season,
        "mode": mode,
        "auto_publish_enabled": auto_publish_enabled,
        "auto_publish_disabled_by": auto_publish_disabled_by,
        "job_state": job_state,
        "recommendation": recommendation,
        "last_clicker_action": last_clicker_action,
        "recent_picks": recent_picks,
        "team_ids": team_ids,
        "team_rosters": team_rosters,
        "team_aggregates": team_aggregates,
        "on_the_clock_team_id": on_the_clock_team_id,
        "autodraft_active_team_id": autodraft_active_team_id if draft_state != "complete" else None,
        "draft_state": draft_state,
        "pipeline_health": pipeline_health,
        "connector_health": connector_health,
        "recent_errors": recent_errors,
        "listener_state": listener_state,
        "listener_last_event_at": listener_last_event_at,
        "listener_error": listener_error,
    }


def practice_sync_job_status() -> dict:
    """The newest practice room connector run's state, and whether its room is connected."""
    try:
        run = draft_run_service.latest_practice_connector()
    except Exception as e:
        logger.error(f"Failed to look up the practice room connector run: {e}")
        run = None
    job_state = draft_run_service.run_job_state(run)
    active_league_id = run.params.get("league_id") if run is not None else None
    room_connected = job_state == "Active" and draft_state_service.room_connected(active_league_id)
    return {
        "job_state": job_state,
        "pod_active": job_state == "Active",
        "room_connected": room_connected,
        "room_handshake_complete": room_connected,
        "active_league_id": active_league_id,
        "room_identifier": _practice_room_identifier(run),
        "run_id": run.run_id if run is not None else None,
    }
