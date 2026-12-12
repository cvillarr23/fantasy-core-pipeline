---
title: Jobs CLI and MCP tools
description: Start, inspect, cancel and pause launcher jobs from a terminal or an MCP client.
sidebar_position: 9
---

Use the jobs CLI or the MCP tools to drive launcher jobs without the web UI. Both call the Jobs API, so the API key check and status mapping stay in one place.

```mermaid
flowchart LR
    CLI["python -m src.cli jobs"] -->|"trigger: cli"| API["Jobs API<br/>/v1/jobs, /v1/runs"]
    MCP["MCP tools<br/>run_job, get_run, ..."] -->|"trigger: mcp"| API
    API --> L[Job launcher]
```

:::note[Prerequisites]
- Run commands from a checkout with `pip install -r requirements.txt` done.
- Set `CORE_API_BASE_URL` to your API's base URL, without `/v1`. If unset, it defaults to the in-cluster service address, which only resolves inside the cluster.
- Set `TRIGGER_API_KEY` for any command that changes state. Without it the command exits 1.
:::

## Which commands are there?

| Command | What it does |
|---|---|
| `python -m src.cli jobs list` | Catalog jobs, chains and their last runs |
| `python -m src.cli jobs run <job> [--param KEY=VALUE]... [--downstream] [--yes]` | Start a run now |
| `python -m src.cli jobs status <run_id>` | Show one run |
| `python -m src.cli jobs cancel <run_id>` | Cancel a queued or running run |
| `python -m src.cli jobs pause <job> --reason <text> [--until <ISO 8601 time with offset>]` | Stop scheduling a job or chain. Omit `--until` to pause indefinitely |
| `python -m src.cli jobs resume <job>` | Lift a pause |
| `python -m src.cli jobs resources [--days 30] [--min-runs 5]` | Suggest catalog `resources` from measured runs |

Each command prints the API's JSON response. The exit status is 0 on success, 1 when the API refuses, can't be reached, or a job that acts on ESPN lacks `--yes`, and 2 on a usage error.

```bash title="Run a job for one week, with its downstream steps"
python -m src.cli jobs run lineup-optimizer --param week=9 --downstream --yes
```

| Flag | Behavior |
|---|---|
| `--param KEY=VALUE` | Repeatable. `VALUE` is read as JSON when it parses (`4`, `true`) and as text otherwise |
| `--downstream` | Also runs the job's downstream chain steps |
| `--yes` | Required for jobs the catalog flags `acts`, which make real ESPN moves or proposals |

## Which MCP tools match?

| MCP tool | CLI equivalent |
|---|---|
| `list_jobs` | `jobs list` |
| `run_job(name, params, downstream)` | `jobs run` |
| `get_run(run_id)` | `jobs status` |
| `cancel_run(run_id)` | `jobs cancel` |
| `pause_job(name, reason, until)` | `jobs pause` |
| `resume_job(name)` | `jobs resume` |

The tool's docstring tells the model to get your go-ahead before it runs a job that acts on ESPN. Runs started this way are recorded with `trigger` `cli` or `mcp`. Other MCP tools expose read-only data, such as `get_team_roster`, `get_free_agents`, `score_trade_proposal` and `list_trade_candidates`.

## Related

- [API reference](./api-reference.md): the `/v1/jobs` and `/v1/runs` routes.
- [Queue publishing](./queue-publishing.md): the `job_runs` command each run publishes.
