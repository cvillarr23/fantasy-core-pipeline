"""
Recheck vorp_matrix's market weight against real ESPN start% (live weeks, not a replay).

market_weight_sweep chose ESPN_MARKET_WEIGHT on FantasyPros ECR because no archive of ESPN
start% existed. Once espn_player_ownership holds in-season snapshots, this scores the same
weights with the real "espn" source: for each week it recomputes VORP in memory with
vorp_matrix.compute_vorp_frame at every weight, then scores the decisions each weight would
have made against that week's actual points:

- lineup: every team's roster that week, solved with the league's lineup slots, starters'
  actual points (and the hindsight optimum over the same roster);
- waivers: our bench against the best free agent per position (propose_waiver_moves), each
  proposed move scored as the added player's actual points minus the dropped player's, from
  that week through the last dumped week;
- ranking: Spearman of vorp_score against actual points per position, over rostered players.

Rosters are each week's own, from fantasy_player_week_scores, so baselines and the free-agent
pool are the ones that week had, not today's league_rosters. Actual points come from that
table's league scores for rostered players, else from weekly_stats rows whose actuals were
refreshed (actual_refreshed); an unrefreshed weekly_stats.actual_points is ignored, since it
can be a stale default. Nothing is persisted:
run_vorp_pipeline writes vorp_score, so never run it against production to answer this.

Inputs are CSV dumps in one directory, so this never needs production credentials. As a
read-only role (2026, weeks 10 onward). weekly_stats must be the whole pool, free agents
included, or there is no replacement baseline and no waiver side:

    \\copy (SELECT o.week, o.player_id, p.position, o.percent_started FROM espn_player_ownership o
            JOIN players p USING (player_id) WHERE o.season = 2026 AND o.week >= 10
            AND o.percent_started IS NOT NULL) TO 'espn.csv' CSV HEADER
    \\copy (SELECT s.week, p.player_id, p.position, s.projected_points, s.team_implied_total,
            s.avg_separation, s.pressure_rate_allowed, s.depth_chart_delta, s.team, s.opponent,
            d.strength_z AS defense_strength_z, s.actual_points,
            (s.actual_points_updated_at IS NOT NULL) AS actual_refreshed
            FROM players p JOIN weekly_stats s ON p.player_id = s.player_id
            LEFT JOIN defense_position_strength d ON d.defense_team = s.opponent
            AND d.position = p.position AND d.season = 2026
            WHERE s.season = 2026 AND s.week >= 10) TO 'weekly_stats.csv' CSV HEADER
    \\copy (SELECT f.week, f.team_id, f.espn_id, f.player_id, f.payload->>'slot' AS slot,
            f.actual_points FROM fantasy_player_week_scores f WHERE f.season = 2026
            AND f.week >= 10) TO 'rosters.csv' CSV HEADER
    \\copy (SELECT team_count, lineup_slot_counts FROM league_settings) TO 'league_settings.csv'
            CSV HEADER

    python -m src.backtesting.market_weight_recheck --season 2026 --dir dumps --team-id <ESPN_TEAM_ID> --weights 0 0.1 0.2
"""
import argparse
import json
import logging
import os

import polars as pl

from src.backtesting.waiver_strategy import MARGIN_THRESHOLD, propose_waiver_moves
from src.optimization import vorp_matrix
from src.optimization.lineup_solver import build_and_solve_lineup

logger = logging.getLogger("BacktestMarketWeightRecheck")

DEFAULT_WEIGHTS = (0.0, 0.2)
NON_STARTER_SLOTS = {"BE", "IR"}


def load_dumps(directory: str) -> dict:
    """The four CSVs named in the module docstring, with vorp_matrix's dtypes."""
    stats_schema = {
        **{k: v for k, v in vorp_matrix.STATS_SCHEMA.items() if k not in ("is_rostered", "is_starter")},
        "week": pl.Int64, "actual_points": pl.Float64, "actual_refreshed": pl.Utf8,
    }
    stats = pl.read_csv(os.path.join(directory, "weekly_stats.csv"), schema_overrides=stats_schema)
    # psql's CSV writes booleans as t/f.
    stats = stats.with_columns(pl.col("actual_refreshed").str.to_lowercase().is_in(["t", "true"]))
    espn = pl.read_csv(
        os.path.join(directory, "espn.csv"),
        schema_overrides={"week": pl.Int64, "player_id": pl.Utf8, "percent_started": pl.Float64},
    )
    rosters = pl.read_csv(
        os.path.join(directory, "rosters.csv"),
        schema_overrides={"week": pl.Int64, "team_id": pl.Utf8, "espn_id": pl.Utf8,
                          "player_id": pl.Utf8, "slot": pl.Utf8, "actual_points": pl.Float64},
    )
    settings = pl.read_csv(os.path.join(directory, "league_settings.csv")).row(0, named=True)
    league_config = {
        "team_count": int(settings["team_count"]),
        "lineup_slot_counts": json.loads(settings["lineup_slot_counts"]),
    }
    return {
        "stats": stats.drop("actual_points", "actual_refreshed"), "espn": espn, "rosters": rosters,
        "actuals": combine_actuals(rosters, stats), "league_config": league_config,
    }


def combine_actuals(rosters: pl.DataFrame, stats: pl.DataFrame) -> pl.DataFrame:
    """week, player_id, actual_points: the league's score for a rostered player, else a
    refreshed weekly_stats actual. A rostered player ESPN scored nothing (no stat line, e.g.
    a bye) is 0.0."""
    league = rosters.filter(pl.col("player_id").is_not_null()).select(
        "week", "player_id", pl.col("actual_points").fill_null(0.0),
    )
    refreshed = stats.filter(pl.col("actual_refreshed") & pl.col("actual_points").is_not_null()).select(
        "week", "player_id", "actual_points",
    )
    return pl.concat([league, refreshed]).unique(subset=["week", "player_id"], keep="first", maintain_order=True)


def market_for_week(espn: pl.DataFrame, week: int) -> pl.DataFrame:
    """vorp_matrix.load_market_percent_started over the dump: each player's latest
    percent_started at or before the week."""
    latest = (
        espn.filter((pl.col("week") <= week) & pl.col("percent_started").is_not_null())
        .sort("week", descending=True)
        .unique(subset="player_id", keep="first")
    )
    return vorp_matrix._market_frame(list(latest.select(["player_id", "percent_started"]).iter_rows()))


def week_inputs(dumps: dict, week: int) -> tuple:
    """(stats frame in compute_vorp_frame's shape plus that week's actual_points, null where
    unknown; that week's rosters; roster_df of slot_position/position). Rostered players
    without an internal player_id can't be matched to stats, as in sync_league."""
    rosters = dumps["rosters"].filter((pl.col("week") == week) & pl.col("player_id").is_not_null())
    on_roster = rosters.select(
        "player_id", (~pl.col("slot").is_in(list(NON_STARTER_SLOTS))).alias("is_starter"),
    ).unique(subset="player_id")
    stats = (
        dumps["stats"].filter(pl.col("week") == week)
        .join(on_roster, on="player_id", how="left")
        .with_columns(pl.col("is_starter").is_not_null().alias("is_rostered"))
        .join(dumps["actuals"].filter(pl.col("week") == week).drop("week"), on="player_id", how="left")
    )
    positions = dumps["stats"].select("player_id", "position").unique(subset="player_id")
    roster_df = (
        rosters.join(positions, on="player_id", how="inner")
        .select(pl.col("slot").alias("slot_position"), "position")
    )
    return stats, rosters, roster_df


def vorp_by_weight(stats: pl.DataFrame, season: int, league_config: dict, roster_df: pl.DataFrame,
                   market: pl.DataFrame, weights) -> dict:
    """weight -> {player_id: vorp_score}. stats is one week's (run_vorp_pipeline's frame)."""
    frame = stats.select(list(vorp_matrix.STATS_SCHEMA) + ["week"]).with_columns(pl.lit(season).alias("season"))
    out = {}
    for weight in weights:
        scored = vorp_matrix.compute_vorp_frame(frame, league_config, roster_df, market, weight)
        out[weight] = dict(scored.select("player_id", "vorp_score").iter_rows())
    return out


def score_lineups(rosters: pl.DataFrame, stats: pl.DataFrame, vorp: dict,
                  lineup_slot_counts: dict) -> dict:
    """Every team's lineup at this weight: starters' actual points, the hindsight optimum,
    and each team's starter set (to count decisions that differ between weights). A
    rostered player with no stats row (a bye) or in IR is not in the pool, as in
    lineup_solver.load_roster_pool."""
    info = {r["player_id"]: r for r in stats.select("player_id", "position", "actual_points").iter_rows(named=True)}
    points = optimal = 0.0
    starters_by_team = {}
    for team_id in sorted(rosters["team_id"].unique().to_list()):
        team = rosters.filter((pl.col("team_id") == team_id) & (pl.col("slot") != "IR"))
        pool = [
            {"player_id": pid, "name": pid, "position": info[pid]["position"], "vorp_score": vorp.get(pid, 0.0)}
            for pid in team["player_id"].to_list() if pid in info
        ]
        actual = {pid: info[pid]["actual_points"] or 0.0 for pid in (p["player_id"] for p in pool)}
        starters = build_and_solve_lineup(pool, lineup_slot_counts, allow_unfilled=True)
        best = build_and_solve_lineup(
            [{**p, "vorp_score": actual[p["player_id"]]} for p in pool], lineup_slot_counts, allow_unfilled=True,
        )
        points += sum(actual[p["player_id"]] for p in starters)
        optimal += sum(actual[p["player_id"]] for p in best)
        starters_by_team[team_id] = frozenset(p["player_id"] for p in starters)
    return {"points": points, "optimal": optimal, "starters": starters_by_team}


def waiver_moves(rosters: pl.DataFrame, stats: pl.DataFrame, vorp: dict, team_id: str) -> list:
    """propose_waiver_moves for our team: bench (not IR) against the best unrostered player
    per position, both limited to players with a stats row that week."""
    positions = dict(stats.select("player_id", "position").iter_rows())
    ours = rosters.filter((pl.col("team_id") == team_id) & (pl.col("slot") == "BE"))
    bench: dict = {}
    for pid in ours["player_id"].to_list():
        if pid in positions:
            bench.setdefault(positions[pid], []).append({"player_id": pid, "vorp_score": vorp.get(pid, 0.0)})
    free_agents: dict = {}
    for pid in stats.filter(~pl.col("is_rostered"))["player_id"].to_list():
        entry = {"player_id": pid, "vorp_score": vorp.get(pid, 0.0)}
        current = free_agents.get(positions[pid])
        if current is None or entry["vorp_score"] > current["vorp_score"]:
            free_agents[positions[pid]] = entry
    return propose_waiver_moves(bench, free_agents, MARGIN_THRESHOLD)


def move_net(move: dict, actuals: pl.DataFrame, week: int) -> float:
    """Added minus dropped player's actual points from `week` on. An unknown week counts 0,
    and a free agent's actuals are unknown until someone rosters him, so a move's total is a
    floor: compare weights by the players their moves differ on."""
    later = actuals.filter(pl.col("week") >= week)

    def total(pid):
        return float(later.filter(pl.col("player_id") == pid)["actual_points"].fill_null(0.0).sum())

    return total(move["add_player_id"]) - total(move["drop_player_id"])


def rank_correlation(stats: pl.DataFrame, vorp: dict) -> float | None:
    """Mean over positions of Spearman(vorp_score, actual_points) among rostered players."""
    ranked = (
        stats.filter(pl.col("is_rostered") & pl.col("actual_points").is_not_null())
        .with_columns(pl.col("player_id").replace_strict(vorp, default=0.0).cast(pl.Float64).alias("vorp"))
        .group_by("position")
        .agg(pl.corr("vorp", "actual_points", method="spearman").alias("rho"), pl.len().alias("n"))
        .filter((pl.col("n") >= 3) & pl.col("rho").is_not_nan())
    )
    return None if ranked.is_empty() else float(ranked["rho"].mean())


def run_recheck(dumps: dict, season: int, team_id: str, weights=DEFAULT_WEIGHTS) -> list:
    """One row per (week, weight)."""
    weights = sorted(set(weights) | {0.0})
    league_config = dumps["league_config"]
    actuals = dumps["actuals"]
    rows = []
    for week in sorted(dumps["stats"]["week"].unique().to_list()):
        stats, rosters, roster_df = week_inputs(dumps, week)
        if rosters.is_empty():
            logger.warning(f"Week {week}: no rosters in the dump, skipped.")
            continue
        vorp = vorp_by_weight(stats, season, league_config, roster_df, market_for_week(dumps["espn"], week), weights)
        base = None
        for weight in weights:
            lineup = score_lineups(rosters, stats, vorp[weight], league_config["lineup_slot_counts"])
            moves = waiver_moves(rosters, stats, vorp[weight], team_id)
            if base is None:
                base = {"lineup": lineup, "moves": moves}
            base_moves = {(m["drop_player_id"], m["add_player_id"]) for m in base["moves"]}
            rows.append({
                "week": week, "weight": weight,
                "lineup_points": lineup["points"], "optimal_points": lineup["optimal"],
                "lineups_changed": sum(
                    1 for t, s in lineup["starters"].items() if s != base["lineup"]["starters"].get(t)
                ),
                "waiver_moves": len(moves),
                "waiver_moves_changed": len({(m["drop_player_id"], m["add_player_id"]) for m in moves} ^ base_moves),
                "waiver_net": sum(move_net(m, actuals, week) for m in moves),
                "spearman": rank_correlation(stats, vorp[weight]),
            })
    return rows


def results_table(rows: list) -> str:
    """Markdown: each week, then pooled ("all"), with lineup and waiver deltas from weight 0
    in the same week."""
    lines = [
        "| week | weight | lineup pts | vs w=0 | lineup eff. | lineups changed | waiver moves | moves changed | waiver net | vs w=0 | spearman |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for week, group in _groups(rows):
        base = next(r for r in group if r["weight"] == 0.0)
        for r in group:
            eff = r["lineup_points"] / r["optimal_points"] if r["optimal_points"] else 0.0
            rho = "" if r["spearman"] is None else f"{r['spearman']:.3f}"
            lines.append(
                f"| {week} | {r['weight']:g} | {r['lineup_points']:.1f} | "
                f"{r['lineup_points'] - base['lineup_points']:+.1f} | {eff:.3f} | {r['lineups_changed']} | "
                f"{r['waiver_moves']} | {r['waiver_moves_changed']} | {r['waiver_net']:+.1f} | "
                f"{r['waiver_net'] - base['waiver_net']:+.1f} | {rho} |"
            )
    return "\n".join(lines)


def _groups(rows: list):
    weeks = sorted({r["week"] for r in rows})
    for week in weeks:
        yield week, [r for r in rows if r["week"] == week]
    pooled = []
    for weight in sorted({r["weight"] for r in rows}):
        rs = [r for r in rows if r["weight"] == weight]
        rhos = [r["spearman"] for r in rs if r["spearman"] is not None]
        pooled.append({
            "weight": weight,
            **{k: sum(r[k] for r in rs) for k in (
                "lineup_points", "optimal_points", "lineups_changed", "waiver_moves",
                "waiver_moves_changed", "waiver_net",
            )},
            "spearman": sum(rhos) / len(rhos) if rhos else None,
        })
    if weeks:
        yield "all", pooled


def main() -> None:
    parser = argparse.ArgumentParser(description="Score market weights on real ESPN start% against actuals.")
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--dir", required=True, help="Directory holding the four CSV dumps.")
    parser.add_argument("--team-id", required=True, help="Our ESPN team id, for the waiver check.")
    parser.add_argument("--weights", type=float, nargs="+", default=list(DEFAULT_WEIGHTS))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(results_table(run_recheck(load_dumps(args.dir), args.season, args.team_id, args.weights)))


if __name__ == "__main__":
    main()
