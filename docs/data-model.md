---
title: Data model
description: Every Postgres table, how they relate, who writes each one, and the JSONB shapes you query most.
sidebar_position: 1
---

The `fantasy_football` Postgres database holds player metrics, league state, draft state, bot audit trails and queued actions. Core creates every table at API startup; see [Migrations](./migrations.md). The DDL lives in `src/models.py`, plus the `activity_*` tables in `src/services/activity_service.py` and the `run_*` tables in `src/services/run_log_service.py`.

:::tip[Two things to know first]
- `players.player_id` is a **Sleeper** id. ESPN's id is `players.espn_id`. The two id spaces overlap numerically, so never use one where the other is expected.
- `weekly_stats` is keyed by `(player_id, season, week)`. Always filter on `season` as well as `week`.
:::

## How do the tables relate?

### Players, stats and league

```mermaid
erDiagram
    players ||--o{ weekly_stats : "player_id"
    players ||--o{ league_rosters : "player_id"
    league_settings ||--o{ league_teams : "league_id"
    league_teams ||--o{ league_rosters : "team_id"
    defense_position_strength }o--o{ weekly_stats : "opponent + position"
    players {
        varchar player_id PK "Sleeper id"
        varchar espn_id "ESPN id"
        varchar gsis_id "nflverse id"
    }
    weekly_stats {
        varchar player_id PK
        int season PK
        int week PK
        real projected_points "consensus"
        real sleeper_projected_points
        real espn_projected_points
        real vorp_score
    }
    league_rosters {
        varchar team_id PK
        varchar player_id PK
        varchar slot_position
    }
```

`league_rosters.team_id` and `league_teams.team_id` hold the same ESPN team id but have no foreign key.

### Draft day

```mermaid
erDiagram
    draft_config ||--o{ draft_picks : "league_id"
    draft_config ||--o{ draft_slots : "league_id"
    players ||--o{ draft_picks : "player_id"
    draft_config {
        varchar league_id PK
        varchar team_id
        int season
        varchar mode "live or practice"
        bool auto_publish_enabled
    }
    draft_picks {
        varchar league_id PK
        int season PK
        int pick_number PK
        varchar espn_player_id
        varchar player_id FK "nullable"
    }
    draft_slots {
        varchar league_id PK
        int season PK
        varchar team_id PK
        int slot_number
    }
```

The relationships here are logical. Only `draft_picks.player_id` has a real foreign key.

### Signals and LLM calls

```mermaid
erDiagram
    players ||--o{ raw_signals : "player_id, SET NULL"
    players ||--o{ rumor_signals : "player_id, CASCADE"
    raw_signals }o--o{ rumor_signals : "source_raw_signal_ids"
    llm_call_metrics {
        varchar provider
        varchar call_site
        int attempt_number
        bool success
    }
```

### Actions and audit trail

```mermaid
erDiagram
    activity_actions ||--o{ activity_events : "action_id"
    activity_actions ||--o| activity_outbox : "action_id"
    activity_actions ||--o| activity_outbox : "depends_on"
    activity_actions ||--o{ bot_decisions : "tracking_id = id"
    execution_log }o--o{ bot_decisions : "tracking_id (by convention)"
    activity_actions {
        text id PK "the tracking_id"
        text kind "queue name"
        text execution
        text outcome
    }
```

`bot_decisions.tracking_id` matches `activity_actions.id` for queued actions, but neither link is a foreign key.

### Run audit log

```mermaid
erDiagram
    run_log ||--o{ run_links : "run_id"
    run_log ||--o| job_run_outbox : "run_id"
    run_log ||--o{ run_log : "parent_run_id"
    run_links }o--o| raw_signals : "ref_type=raw_signal"
    run_links }o--o| rumor_signals : "ref_type=rumor_signal"
    run_links }o--o| activity_sessions : "ref_type=llm_session"
    run_links }o--o| activity_actions : "ref_type=activity_action"
    run_log {
        text id PK
        text job_name
        text trigger_type "schedule | chain | event | cli | mcp | approval (plus cutover legacy values)"
        jsonb trigger "what asked for the run: launcher params + downstream, cronjob, queue + tracking_id, an approval's key/title/link/then"
        text status "queued | waiting | skipped | cancelled | timeout | running | success | failure"
        text dedupe_key UK "nullable"
        timestamptz scheduled_for
        int attempt
        text requested_by
        text chain_root_id
        text event_id
        text end_reason
        text executor "pod | inline | fan_out, set when the launcher claims the run; approval from insert"
        text k8s_job "the pod's Job name, for the current attempt"
        timestamptz expires_at "when a queued run stops being worth starting, or a waiting approval expires"
        timestamptz cancel_reconciled_at "the watcher stopped a cancelled run's workload"
    }
    job_overrides {
        text job_or_chain PK
        timestamptz paused_until
        text reason
        text set_by
        timestamptz set_at
    }
    job_run_outbox {
        text run_id PK "FK run_log.id, cascade"
        jsonb body "RunCommand"
        timestamptz published_at
        int attempts
        timestamptz next_attempt_at
        text last_error
    }
    launcher_heartbeat {
        smallint id PK "always 1"
        timestamptz at
        jsonb queue_depths
    }
```

A worker run's `trigger.tracking_id` is the `activity_actions.id` it executed, which links it to the run that queued that action. Only `run_links.run_id` and `job_run_outbox.run_id` are foreign keys.

### Score history

```mermaid
erDiagram
    fantasy_matchups ||--o{ fantasy_team_week_scores : "matchup_period"
    fantasy_team_week_scores ||--o{ fantasy_player_week_scores : "team + week"
    players ||--o{ fantasy_player_week_scores : "player_id, SET NULL"
```

## What does each table hold, and who writes it?

"Worker" is `fantasy-browser-worker`. "Core API" means a request handler in this repo. Schedules for the CronJobs are in [Ingestion](./ingestion.md).

### Players and stats

| Table | Holds | Written by |
|---|---|---|
| `players` | One row per player: name, position, team, injury status and the three id spaces. | `sync_players` (Sleeper). `sync_id_crosswalk`, `sync_skill_position_crosswalk` and `sync_kicker_dst` backfill `espn_id` and `gsis_id`. |
| `weekly_stats` | One row per player per week: nflverse usage metrics, projections, actual points and the VORP audit columns. | `metrics_extractor` (usage metrics), `sync_projections` (`sleeper_projected_points`), `sync_espn_projections` and `sync_kicker_dst` (`espn_projected_points`), each recomputing `projected_points` as the mean of the non-null sources ([consensus](./decision-pipelines/projections-and-vorp.md#which-projection-does-vorp-use)), `vorp_matrix` (VORP columns), `sync_actual_scores` (`actual_points`). |
| `player_injuries` | ESPN's current injury report: one row per injured player keyed by `espn_id` (never `player_id`), with the feed's `status`, `fantasy_status`, injury type and detail, `return_date` and `reported_at`. Replaced wholesale on every sync, so a missing row means healthy. ESPN's live fantasy `injuryStatus` stays the authority on status; this table only adds the return date. The trade context maps it onto `expected_return_week`. | `sync_injuries` |
| `espn_player_ownership` | One row per player per week: ESPN's percent owned, percent started, 24h change in percent owned and positional rank. Every metric is nullable. Older weeks are kept as history. `vorp_matrix` reads `percent_started` when `ESPN_MARKET_WEIGHT` is nonzero. Backtests never write stand-in data here: their FantasyPros ECR goes in `fp_weekly_ecr`, which exists only in `backtest_<season>` schemas (`backtest_schema.BACKTEST_ONLY_DDL`). | `sync_espn_ownership` |
| `defense_position_strength` | Last season's points allowed by defense and position, as a z-score. Used only when `MATCHUP_WEIGHTING_ENABLED=true`. | `sync_defense_strength` |

### League

| Table | Holds | Written by |
|---|---|---|
| `league_settings` | Team count, scoring, `lineup_slot_counts` and `playoff_settings` (JSONB). One row per league. | `sync_league` |
| `league_teams` | Team id to display name, plus `ir_slots_used`. | `sync_league` |
| `league_rosters` | Which player sits in which slot on which team, with `is_starter` and ESPN's `espn_injury_status`. | `sync_league`, and a live refresh when the waiver routes find rosters stale. |

### Draft day

| Table | Holds | Written by |
|---|---|---|
| `draft_config` | League, team, season, mode and the auto-publish switch for the draft listener. | Core API (`/v1/draft/*`) and `draft_matrix` (it flips the switch when its circuit breaker trips). |
| `draft_picks` | One row per pick. `espn_player_id` always holds the stream's id; `player_id` is null until the crosswalk resolves it. | `draft_matrix` listener |
| `draft_slots` | Each team's round-1 slot, inferred from pick order. | `draft_matrix` listener |

### Automation and audit

| Table | Holds | Written by |
|---|---|---|
| `execution_log` | One row per worker transaction, plus inbox, response and offer rows. Shared by several writers, so read `transaction_type` first. | Worker. Core also writes `rumor_action_trigger` and `draft_target_publish` rows and updates trade rows. |
| `bot_decisions` | Why an action was taken: the VORP numbers, matchup multiplier and so on. | Core API, in the `/v1/trigger/*` and trade handlers. |
| `activity_actions` | One row per queued action with delivery state (`execution`) and verification state (`outcome`). | Core API and the activity runner. |
| `activity_events` | Timeline of an action's stages. | Core API and the activity runner. |
| `activity_outbox` | Message waiting to be published, with retry state and optional `depends_on` hold. | Core API and the activity runner. |
| `activity_sessions` | LLM chat session transcripts. The runner clears old content. | `llm_history` and the activity runner. |
| `activity_reads` | Which user has read which activity item. | Core API (`POST /v1/activity/read/{identity}`). |
| `rumor_action_checkpoints` | Per-team watermark and in-flight state for rumor actions. | `rumor_action_service` |
| `run_log` | One row per launcher or bot run: trigger, lifecycle status, dedupe and chain identity, error and a `summary`. The outermost `run_scope` adopts `RUN_ID`; child processes receive it as `RUN_PARENT_ID`. Purged after `RUN_LOG_RETENTION_DAYS` (90). | Launcher and `run_log_service.run_scope` in core entrypoints; the worker's `db/run_log.js`. |
| `run_links` | What each run read (`input`) and wrote (`output`): raw signals, rumor signals, LLM sessions, queued actions. | Same as `run_log`, plus the `/v1/trigger/*` handlers via `X-Run-Id`. |
| `job_run_outbox` | A launcher run command (`RunCommand`) waiting to be published to `job_runs`, with retry state. Deleted with its `run_log` row. | `launcher.publish.publish_run`; delivered by the activity runner and the launcher. |
| `job_overrides` | Pause window and audit details for a job or chain. A NULL `paused_until` pauses until the row is deleted. | Unified job launcher. |
| `launcher_heartbeat` | The launcher's last heartbeat and a JSON object of queue depths; the singleton row has `id=1`. | Unified job launcher. |
| `trade_candidate_runs` | The latest trade-candidate run per league, season and week: `run_id` (the `run_log` id), `computed_at`, horizon and `counts`. A missing row means the job never ran for that week. | `python -m src.jobs.trade_candidates` |
| `trade_candidates` | One scored package per row for that run: both sides' ESPN ids, positions and player snapshots, `status`, `reasons`, the key score fields (including `rest_of_season_value`, `costs_playoff_value` and `roster_spot_value`, the first and last null when unavailable), `acceptance_likelihood` and `expected_score` (final score × likelihood when the final score is not negative, else the final score unchanged; for sorting) and the full trade score in `score`. A run replaces its week's rows in one transaction. | `python -m src.jobs.trade_candidates` |

### Signals and metrics

| Table | Holds | Written by |
|---|---|---|
| `raw_signals` | News and rumor items, deduplicated on `(source, source_item_id)`. `source` is `rotowire_rss`, `reddit_fantasyfootball`, `espn_news` or `bluesky`. `headline` (ESPN only) and `author` (ESPN and Bluesky) are null on RotoWire, Reddit and older rows. The rumor digest reads only `rotowire_rss` and `reddit_fantasyfootball`. `GET /v1/news` reads it through the `(player_id, published_at DESC)` index. Reddit's score isn't stored. | `sync_rumors` |
| `rumor_signals` | The LLM's verdict per player and run. The latest row per player is the current signal. | Worker's rumor digest bot. |
| `llm_call_metrics` | One row per provider attempt, including failed fallbacks. | Core `llm_client`, and the worker's `llm_client.js`. |
| `backtest_results` | One row per backtest run, with a `summary_json` blob. Rows come only from a manual run of `python -m src.backtesting.season_replay --season N` or `src/backtesting/market_weight_sweep.py`. Nothing schedules a backtest, so an empty table in production is expected. See [Run a backtest](./decision-pipelines/run-backtest.md). | `src/backtesting/report.py` |

### Score history

| Table | Holds | Written by |
|---|---|---|
| `fantasy_matchups` | One row per team per matchup period. | `sync_actual_scores` |
| `fantasy_team_week_scores` | A team's score for a week, with the ESPN payload. | `sync_actual_scores` |
| `fantasy_player_week_scores` | A player's score on a team for a week, with the ESPN payload. | `sync_actual_scores` |

## What shape is the JSONB?

Several JSONB columns hold different shapes depending on the row. Version strings live inside the value, so a reader can ignore a shape it doesn't recognize.

| Column | Version or key tag | Where it's checked |
|---|---|---|
| `execution_log.counter_offer->'evaluation'` (offers) | `proposal-evaluation-v1` | `trade_offer_service._stored_evaluation` |
| `execution_log.counter_offer->'evaluation'` (inbox) | `incoming-trade-evaluation-v1` | `trade_inbox_service._evaluation` |
| `counter_offer->'score'->scoring_version` | `trade-score-v6` since the acceptance estimate (stored `trade-score-v5`, `v4`, `v3`, `v2` and `v1` still read; v5 and earlier have no `acceptance`, v4 and earlier no `roster_spot` component, v1 no `score.components`) | `trade_score_service.SCORING_VERSION` |
| `counter_offer->>'offer_key'` hash input | `trade-offer-v1` | `trade_offer_service.compute_offer_key` |
| `counter_offer->>'decision_key'` hash input | `trade-response-v1` | `trade_inbox_service.compute_decision_key` |

:::warning
An unrecognized evaluation version or an invalid payload is read as `null` and logged, so a bad row costs one panel, not the whole list. Don't treat `null` as "never scored".
:::

### `execution_log.counter_offer`

Which fields exist depends on `transaction_type`.

| `transaction_type` | Written by | Fields you can rely on |
|---|---|---|
| `trade_offer_submit` | Worker stages it; core approves it. | `offer_key`, `source` (`counter_offer`, `proposal` or `manual`), `from_team_id`, `to_team_id`, `incoming_player_ids`, `outgoing_player_ids`. Optional: `message`, `related_transaction_id`, `thread_root_id`, `evaluation`, `drafted_message` (original text, possibly null), `message_edited` (boolean), `edited_by` (editor label), `superseded_by` (replacement offer key), `scan_run_id` (the staging `trade-scan` run, which becomes the `trade-submit` run's parent). |
| `trade_inbox` | Worker refresh; core adds `triage`. | `espn_transaction_id`, `fingerprint`, `proposing_team_id`, `our_team_id`, `send_espn_ids`, `receive_espn_ids`, `proposed_date`, `expiration_date`, `comment`. Optional: `thread_root_id`, `score`, `evaluation`, `triage`, `our_counter`. |
| `trade_response` | Worker | `espn_transaction_id`, `action`, `decision_key`. |

`triage` is `{state, by?, at?, snooze_until?}`, where `state` is `dismissed` or `snoozed`. Field-level detail for the inbox is in [Incoming trade inbox API](./decision-pipelines/incoming-trade-api.md).

### `execution_log.outcome_details`

Core merges keys into this column with `||`, so existing keys survive.

<details>
<summary>Trade offer approval (<code>transaction_type = 'trade_offer_submit'</code>)</summary>

Stored under the `approval` key when a human approves an offer.

| Field | Meaning |
|---|---|
| `offer_key` | Hash of the offer. |
| `approved_by`, `approved_at` | Who approved, as a UTC ISO timestamp. |
| `tracking_id` | UUID shared with `bot_decisions`. |
| `payload` | The approved send: the fields the `trade-submit` run rebuilds from the offer. |
| `run_id` | The `trade-submit` launcher run that sends it (absent on approvals made before approval started a run). |
| `approval_run_id` | The offer's approval run (`run_log`, executor `approval`), which the send starts from. Absent for legacy offers with none. |
| `publish_error` | Set when the run provably wasn't queued, so the approval can be retried. |

The row's `status` moves `awaiting_approval` → `approval_pending` → `approved`, where
`approved` means the `trade-submit` run is queued. A row left `approval_pending` by an
unknown failure resumes when approved again.
An edited approval moves original staged copies from `awaiting_approval` → `superseded`,
with `counter_offer.superseded_by` pointing to the replacement key. The replacement keeps
the original `dry_run` and stores `drafted_message`, `message_edited: true` and `edited_by`;
the editor remains unchanged when another approver retries after a run that provably wasn't queued.
Dismissal is stored under the `dismissal` key: `{reason, dismissed_by, dismissed_at}`, with
`reason` `manual` (the Trades page), `replaced_by_scan` (the next scan) or `expired` (the
offer's approval run expired; `dismissed_by: "expired"`, plus `approval_run_id`).
A partial expression index on `counter_offer->>'offer_key'` for `trade_offer_submit` rows
supports approval lookups.
</details>

`outcome_details.resolution` on a `trade_offer_submit` row is `{outcome, resolved_at, espn_transaction_id}`, set when the worker reports how ESPN resolved the sent offer. Its presence ends the hold on the offer's outgoing players.

<details>
<summary>Incoming inbox publications (<code>transaction_type = 'trade_inbox'</code>)</summary>

Stored under `incoming_publications`, an object keyed by the publication key (the decision key for accept and decline, a separate key for counters).

| Field | Meaning |
|---|---|
| `kind` | `decision` or `counter`. |
| `status` | `pending` while claiming, then `queued`, or `failed_before_publish`. `queued` means broker-confirmed, not processed by ESPN. |
| `tracking_id`, `approved_by`, `approved_at` | Identity of the request. |
| `fingerprint`, `review_token` | The offer version the human reviewed. |
| `decision_key`, `action` | Present on decisions only. |
| `payload` | The message published, minus `traceparent`. |
| `publish_error` | Set when `failed_before_publish`. |

Recovery rules are in [Incoming trade inbox API](./decision-pipelines/incoming-trade-api.md).
</details>

<details>
<summary>Rumor action runs (<code>transaction_type = 'rumor_action_trigger'</code>)</summary>

Core writes a free-form summary of each run: counts of accepted, duplicate and failed actions, plus the run's `source` (`cli` or `http`). `status` is `success`, `partial_failure` or `failure`.
</details>

### `bot_decisions.inputs`

`inputs` holds the justification for one action. `season` and `week` are copied into typed columns for filtering. The keys depend on `action`:

| `action` | `bot_name` | `inputs` keys |
|---|---|---|
| `lineup_swap` | `lineup_bot` | `add_player_vorp_score`, `drop_player_vorp_score`, `matchup_multiplier`, `season`, `week`, and the lineup source: `source_mode`, `source_season`, `source_weeks`, `held_slots`. |
| `lineup_ir_move`, `lineup_ir_activate` | `lineup_bot` | `season`, `week`, `ir_player_vorp_score`, `ir_player_internal_id`, `makes_room_for_player_id`. |
| `waiver_claim` | `waiver_sniper` | `add_player_vorp_score`, `drop_player_vorp_score`, `season`, `week`; with an IR move, also `ir_player_vorp_score`, `ir_player_internal_id`. |
| `draft_pick` | `draft_clicker` | `vorp_score` (scarcity-adjusted), `season`. |
| `trade_offer` | `trade_builder` | `season`, `execution_log_id`, plus the approval fields. |
| `trade_inbox_decision_*`, `trade_inbox_counter` | `trade_inbox` | `season`, `week`, `execution_log_id`, plus the publication claim. |

:::note
The column is `inputs`, but request payloads call the same object `decision_inputs`. `target_player_id` and `drop_player_id` are not foreign keys and hold ESPN ids. Rows written before lineup ids were switched to ESPN ids hold internal Sleeper ids for `lineup_swap`.
:::

### Other JSONB columns

| Column | Shape |
|---|---|
| `league_settings.lineup_slot_counts` | Slot name to count, such as `{"QB": 1, "RB": 2, "BE": 6, "IR": 1}`. The `BE` count drives bench size. |
| `league_settings.scoring_settings` | ESPN's scoring settings, as synced. |
| `league_settings.playoff_settings` | `{regular_season_end_week, playoff_team_count, playoff_matchup_period_length, playoff_weeks, trade_deadline}` from ESPN mSettings (`src/league_schedule.py`). `playoff_weeks` is `[]` when ESPN's settings are missing. `trade_deadline` is ISO-8601 UTC and is stored only. `draft_prep_refresh --rest-of-season` reads it. |
| `backtest_results.summary_json` | The full lineup, waiver and draft breakdown behind the point totals. |
| `fantasy_*_week_scores.payload` | The raw ESPN scoring payload kept for audit. |
| `activity_actions.payload`, `.evidence` | The queued message body, and what verification found. Secret-looking keys are redacted from the stored payload. |
| `activity_events.detail` | Per-stage detail. Dependency events carry `depends_on`, and failures add `reason`. |
| `rumor_action_checkpoints.state` | `{watermark, signals, actions, failed_jobs}`. |
| `trade_candidate_runs.counts` | `{enumerated, prefiltered, scored, proposable, needs_drop, one_sided, teams: [{team_id, name, proposable, needs_drop, one_sided}]}`. |
| `trade_candidates.score` | The `POST /v1/trade/score` response for the package, as scored at `computed_at`. `send_players` / `receive_players` hold `{espn_id, player_id, name, position, nfl_team, vorp, nfl_bye_week}`. |
| `run_log.trigger` | Explicit launcher triggers use `chain`, `event`, `cli` or `mcp`; while schedules are cut over, the `RUN_CRONJOB` name heuristic remains available. A chain root (`job_name` = the chain, `chain_root_id` = its own id) stores `{chain, from_step}`; `from_step` is set for a manual run with `downstream`. A launcher run stores `{params, downstream}`. Worker runs: `{queue, tracking_id}`. HTTP: `{route}`. Launch details are not here: see the next row. |
| `run_log.executor`, `k8s_job`, `expires_at`, `cancel_reconciled_at` | Launch details, written only by `src/launcher/runs.py`. A row with an `executor` is a launcher run (a queued row and the browser worker's rows have none). `claim` sets `executor` and `k8s_job` (a retry overwrites both); `expires_at` is the run command's expiry; `cancel_reconciled_at` is set once the watcher has stopped a cancelled run's workload. A fan-out parent has executor `fan_out` and no `k8s_job`: its children (`parent_run_id` = the parent, `dedupe_key` `job@parent#param=value`) do the work, and the scheduler ends it. Startup moves these out of `trigger` for older rows and removes the keys; partial indexes serve the pod cap and the watcher's selection. |
| `run_log.end_reason` | Why a run ended without running or early. Scheduler values: `paused` (a slot or chain step while its job or chain is paused), `chain_step` (a standalone slot on a day a chain run covers that job), `dependency_failed` (a chain step whose `on: success` parent didn't succeed), `max_duration` (chain steps not started in time, and the chain root's `timeout`), `publish_failed` and `unknown_chain` (chain roots). Launcher admission: `chain_ended` (a queued chain step whose root is no longer `running`, cancelled or past `max_duration`). Leader takeover: `launcher_lost` (an inline run still `running` when a new launcher took the Lease; its process died with the previous leader). |
| `run_log.summary` | Always: `log_tail` (the run's last 50 INFO+ log lines, library noise excluded), `warnings`, `errors` and `last_message`. Jobs add their own counters and an optional one-line `headline`, such as the rumor syncer's `fetched`/`new`/`per_source` or the rumor action trigger's `RunOutcome` details. |
| `run_log.summary.resources` | Launcher runs only, written by the run itself as it finishes: `run_scope` in core (`src/run_usage.py`) and the browser worker's `db/run_log.js` for node jobs. A pod run reads its container's cgroup v2 (`source: "cgroup"`): `cpu_seconds`, `cpu_throttled_seconds`, `peak_memory_bytes` (`memory.peak`) and `limits` (`cpu_cores`, `memory_bytes`, null when unlimited). An inline run, or a pod without cgroup v2, uses `getrusage` (`source: "rusage"`: CPU and peak memory only). Every record also has `attempt` and `wall_seconds`. A run killed by its limit or deadline records nothing. `GET /v1/jobs/resource-suggestions` suggests catalog `resources` from successful pod runs. |

## Design notes

### Which id does each table store?

`raw_signals`, `rumor_signals`, `execution_log` and `bot_decisions` store the internal `players.player_id` (Sleeper's id), never an ESPN id. Translate through `players.espn_id` before you forward one into an ESPN-only field, such as the worker's lineup or waiver player ids. The two spaces collide numerically, so a mix-up is silent downstream. The API's `_reject_internal_player_id` check exists to catch it, and returns 422.

### How is `rumor_signals` shaped?

| Choice | Why |
|---|---|
| No `CHECK` constraints on `sentiment` or `suggested_action` | The worker's digest bot validates its own output, as `raw_signals` leaves interpretation out of the schema |
| `ON DELETE CASCADE` on `player_id` | A signal with no player is meaningless, unlike raw ingestion history, which uses `SET NULL` |
| No watermark table | Every row a digest run writes, including `no_op` verdicts, carries that run's highest `raw_signals.id` as `max_raw_signal_id`. `MAX(max_raw_signal_id)` is the watermark. It holds because the digest writes one verdict per distinct player in its batch |
| `source_raw_signal_ids` | Provenance: which `raw_signals` rows produced a verdict |
| No `UNIQUE(player_id)` | A later run re-evaluates a player as items arrive. The latest row per player is the current signal |

## Related

- [Migrations](./migrations.md): how these tables are created and changed.
- [Read-only access](./read-only-access.md): querying them without write rights.
- [API reference](./api-reference.md): the endpoints that read and write them.
