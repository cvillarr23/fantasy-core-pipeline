"""Every CronJob entrypoint runs through ``run_job`` under a stable service name."""
import runpy
import sys
from unittest.mock import patch

import pytest

ENTRYPOINTS = [
    ("src.ingestion.sync_rumors", "sync-rumors"),
    ("src.ingestion.sync_players", "sync-players"),
    ("src.ingestion.sync_league", "sync-league"),
    ("src.ingestion.sync_projections", "sync-projections"),
    ("src.ingestion.sync_kicker_dst", "sync-kicker-dst"),
    ("src.ingestion.sync_espn_projections", "sync-espn-projections"),
    ("src.ingestion.sync_espn_ownership", "sync-espn-ownership"),
    ("src.ingestion.sync_injuries", "sync-injuries"),
    ("src.ingestion.metrics_extractor", "metrics-extractor"),
    ("src.ingestion.sync_actual_scores", "sync-actual-scores"),
    ("src.optimization.vorp_matrix", "vorp-matrix"),
    ("src.optimization.lineup_solver", "lineup-solver"),
    ("src.optimization.waiver_evaluator", "waiver-evaluator"),
    ("src.services.rumor_action_service", "rumor-action-service"),
    ("src.jobs.draft_prep_refresh", "draft-prep-refresher"),
    ("src.jobs.trade_candidates", "trade-candidates"),
]


@pytest.mark.filterwarnings("ignore::RuntimeWarning")
@pytest.mark.parametrize("module, service_name", ENTRYPOINTS)
def test_main_block_runs_the_handler_through_run_job(module, service_name):
    with patch("src.job.run_job", return_value=0) as run_job, patch.object(sys, "argv", [module, "--season", "2026"]):
        with pytest.raises(SystemExit) as exited:
            runpy.run_module(module, run_name="__main__")
    assert exited.value.code == 0
    run_job.assert_called_once()
    assert run_job.call_args.args[0] == service_name
    assert callable(run_job.call_args.args[1])
