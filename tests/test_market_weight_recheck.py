import json

import polars as pl
import pytest

from src.backtesting import market_weight_recheck as recheck
from src.optimization import vorp_matrix

STATS_HEADER = (
    "week,player_id,position,projected_points,team_implied_total,avg_separation,"
    "pressure_rate_allowed,depth_chart_delta,team,opponent,defense_strength_z,actual_points,actual_refreshed"
)


def _write_dumps(tmp_path, stats, espn, rosters, slots):
    """stats rows are (week, player_id, position, projected, actual); actuals are refreshed and
    rostered players get the same league score."""
    (tmp_path / "weekly_stats.csv").write_text(
        STATS_HEADER + "\n" + "\n".join(f"{w},{pid},{pos},{proj},,,,,,,,{act},t" for w, pid, pos, proj, act in stats)
    )
    actual = {(w, pid): act for w, pid, _, _, act in stats}
    (tmp_path / "espn.csv").write_text(
        "week,player_id,position,percent_started\n" + "\n".join(f"{w},{pid},{pos},{pct}" for w, pid, pos, pct in espn)
    )
    (tmp_path / "rosters.csv").write_text(
        "week,team_id,espn_id,player_id,slot,actual_points\n"
        + "\n".join(f"{w},{team},{pid},{pid},{slot},{actual[(w, pid)]}" for w, team, pid, slot in rosters)
    )
    (tmp_path / "league_settings.csv").write_text(
        'team_count,lineup_slot_counts\n2,"' + json.dumps(slots).replace('"', '""') + '"\n'
    )
    return recheck.load_dumps(str(tmp_path))


def _qb_flip_dumps(tmp_path):
    """Team 1 holds qa (more projected, little started, scores 5) and qb (a point less
    projected, widely started, scores 25). The best free agent, qf, sets the baseline."""
    return _write_dumps(
        tmp_path,
        stats=[(10, "qa", "QB", 20.0, 5.0), (10, "qb", "QB", 19.0, 25.0), (10, "qc", "QB", 18.0, 12.0),
               (10, "qf", "QB", 10.0, 3.0)],
        espn=[(10, "qa", "QB", 10.0), (10, "qb", "QB", 90.0), (10, "qc", "QB", 50.0), (10, "qf", "QB", 1.0)],
        rosters=[(10, "1", "qa", "QB"), (10, "1", "qb", "BE"), (10, "2", "qc", "QB")],
        slots={"QB": 1, "BE": 5},
    )


def test_load_dumps_reads_ids_as_strings_and_slot_counts_as_json(tmp_path):
    dumps = _qb_flip_dumps(tmp_path)
    assert dumps["league_config"] == {"team_count": 2, "lineup_slot_counts": {"QB": 1, "BE": 5}}
    assert dumps["rosters"]["team_id"].dtype == pl.Utf8
    assert dumps["stats"]["defense_strength_z"].dtype == pl.Float64


def test_week_inputs_marks_that_weeks_roster_and_starters(tmp_path):
    stats, _, roster_df = recheck.week_inputs(_qb_flip_dumps(tmp_path), 10)
    flags = {r["player_id"]: (r["is_rostered"], r["is_starter"]) for r in stats.iter_rows(named=True)}
    assert flags == {"qa": (True, True), "qb": (True, False), "qc": (True, True), "qf": (False, None)}
    assert sorted(roster_df.rows()) == [("BE", "QB"), ("QB", "QB"), ("QB", "QB")]


def test_actuals_prefer_league_scores_and_ignore_unrefreshed_rows():
    rosters = pl.DataFrame(
        {"week": [10, 10], "team_id": ["1", "1"], "player_id": ["scored", "bye"], "slot": ["RB", "BE"],
         "actual_points": [12.0, None]},
    )
    stats = pl.DataFrame(
        {"week": [10, 10, 10, 10], "player_id": ["scored", "bye", "fa", "stale_fa"],
         "actual_points": [99.0, 99.0, 7.0, 0.0], "actual_refreshed": [True, True, True, False]},
    )
    out = {(w, pid): pts for w, pid, pts in recheck.combine_actuals(rosters, stats).iter_rows()}
    assert out == {(10, "scored"): 12.0, (10, "bye"): 0.0, (10, "fa"): 7.0}


def test_market_for_week_takes_each_players_latest_snapshot_at_or_before_the_week():
    espn = pl.DataFrame(
        {"week": [10, 11, 12, 10], "player_id": ["a", "a", "a", "b"], "position": ["RB"] * 4,
         "percent_started": [10.0, 40.0, 99.0, 70.0]},
    )
    assert dict(recheck.market_for_week(espn, 11).iter_rows()) == {"a": 40.0, "b": 70.0}


def test_weight_zero_matches_compute_vorp_frame_without_a_market(tmp_path):
    dumps = _qb_flip_dumps(tmp_path)
    stats, _, roster_df = recheck.week_inputs(dumps, 10)
    vorp = recheck.vorp_by_weight(stats, 2026, dumps["league_config"], roster_df, recheck.market_for_week(dumps["espn"], 10), [0.0])
    plain = vorp_matrix.compute_vorp_frame(
        stats.select(list(vorp_matrix.STATS_SCHEMA) + ["week"]).with_columns(pl.lit(2026).alias("season")),
        dumps["league_config"], roster_df, None, 0.0,
    )
    assert vorp[0.0] == dict(plain.select("player_id", "vorp_score").iter_rows())


def test_a_weight_that_flips_a_start_is_scored_by_actual_points(tmp_path):
    rows = recheck.run_recheck(_qb_flip_dumps(tmp_path), 2026, team_id="1", weights=[0.5])
    by_weight = {r["weight"]: r for r in rows}

    # Weight 0 starts qa (5) and qc (12); 0.5 lifts the widely started qb (25) past qa.
    assert by_weight[0.0]["lineup_points"] == pytest.approx(17.0)
    assert by_weight[0.5]["lineup_points"] == pytest.approx(37.0)
    assert by_weight[0.5]["lineups_changed"] == 1
    assert by_weight[0.0]["optimal_points"] == pytest.approx(37.0)


def test_waiver_moves_scores_add_minus_drop_from_the_week_on():
    stats = pl.DataFrame(
        {"player_id": ["bench", "fa", "fa_worse", "rostered_elsewhere"],
         "position": ["RB"] * 4, "is_rostered": [True, False, False, True]},
    )
    rosters = pl.DataFrame(
        {"week": [10, 10], "team_id": ["1", "2"], "player_id": ["bench", "rostered_elsewhere"], "slot": ["BE", "BE"]},
    )
    vorp = {"bench": -5.0, "fa": 2.0, "fa_worse": 1.0, "rostered_elsewhere": 9.0}

    moves = recheck.waiver_moves(rosters, stats, vorp, "1")

    assert [(m["drop_player_id"], m["add_player_id"]) for m in moves] == [("bench", "fa")]
    actuals = pl.DataFrame(
        {"week": [9, 10, 11, 10, 11], "player_id": ["fa", "fa", "fa", "bench", "bench"],
         "actual_points": [50.0, 10.0, None, 4.0, 1.0]},
    )
    assert recheck.move_net(moves[0], actuals, 10) == pytest.approx(10.0 - 5.0)


def test_rank_correlation_uses_rostered_players_per_position():
    stats = pl.DataFrame(
        {"player_id": ["a", "b", "c", "fa"], "position": ["WR"] * 4,
         "is_rostered": [True, True, True, False], "actual_points": [30.0, 20.0, 10.0, 99.0]},
    )
    assert recheck.rank_correlation(stats, {"a": 3.0, "b": 2.0, "c": 1.0, "fa": 0.0}) == pytest.approx(1.0)
    assert recheck.rank_correlation(stats, {"a": 1.0, "b": 2.0, "c": 3.0}) == pytest.approx(-1.0)


def test_results_table_pools_weeks_and_shows_deltas_from_weight_zero():
    def row(week, weight, pts, net):
        return {"week": week, "weight": weight, "lineup_points": pts, "optimal_points": 100.0,
                "lineups_changed": 0, "waiver_moves": 1, "waiver_moves_changed": 0, "waiver_net": net,
                "spearman": 0.5}

    table = recheck.results_table([row(10, 0.0, 80, 2), row(10, 0.2, 84, 1), row(11, 0.0, 90, 0), row(11, 0.2, 88, 0)])

    assert "| 10 | 0.2 | 84.0 | +4.0 | 0.840 |" in table
    assert "| all | 0.2 | 172.0 | +2.0 | 0.860 |" in table
    assert "| -1.0 | 0.500 |" in table
