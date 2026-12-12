# fantasy-core-pipeline

The decision engine and control API for an automated ESPN fantasy football manager. It ingests player, projection and league data, scores every player by value over replacement (VORP), solves lineups and waiver claims, scores trades, and publishes approved actions to RabbitMQ for `fantasy-browser-worker` to carry out.

This project is unofficial and not affiliated with ESPN or Disney. It is for personal use on your own leagues. Read the [disclaimer and scope](https://github.com/cvillarr23/fantasy-project/blob/main/DISCLAIMER.md) before using it.

## Where it fits

Core decides and publishes. It is the only service that publishes ESPN actions to RabbitMQ; the worker consumes the queues, writes to ESPN and verifies the result.

```mermaid
flowchart LR
    I[Ingestion] -->|weekly_stats| V[VORP matrix]
    V --> S["Solvers and scorers<br/>lineup, waivers, trades, draft"]
    S -->|"POST /v1/trigger/*"| API[Core API]
    UI[Web UI] -->|"/v1/*"| API
    API <--> PG[(Postgres)]
    API -->|action queues| MQ[(RabbitMQ)]
    MQ --> W[fantasy-browser-worker]
    W --> E([ESPN])
```

| Part | Where | Role |
|---|---|---|
| Control API | `src/api/` | FastAPI routes under `/v1`, plus an MCP server mounted at the app root |
| Ingestion | `src/ingestion/` | Syncs players, projections, league state and scores |
| Optimizers | `src/optimization/` | Lineup solver and live draft board, built on PuLP |
| Job launcher | `src/launcher/` | Runs jobs from schedules, chains and events as Kubernetes Jobs |

A person approves every trade before it reaches ESPN.

## Quick start

You need Python 3.11. The test suite needs no database or broker.

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
DB_PASSWORD=test pytest tests/
```

To run the API itself, you need reachable Postgres, Redis and RabbitMQ. Point the variables in [Configuration](#configuration) at them, then start it. Startup creates the tables.

```bash
uvicorn src.api.main:app --port 8000
```

FastAPI serves interactive docs at `/docs`.

## Configuration

Core reads its settings from environment variables. These are the ones you need to get started; the [documentation](docs/) covers the rest on the page for each feature.

| Variable | Used by | Purpose |
|---|---|---|
| `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` | Everything | Postgres connection. `DB_NAME` defaults to `fantasy_football` and `DB_USER` to `bot_admin`. `DB_HOST` defaults to an in-cluster service name, so set it outside a cluster |
| `REDIS_HOST`, `REDIS_PORT` | API, draft listener, live poller | Redis for idempotency keys, draft state and live game data. `REDIS_PORT` defaults to `6379` |
| `AMQP_URL` | API, `sync_players` | RabbitMQ connection URL |
| `TRIGGER_API_KEY` | API, solvers, CLI | Required in the `X-API-Key` header of `/v1/trigger/*` and the other write routes. No default |
| `CORE_API_BASE_URL` | Solvers, CLI | API base URL, without `/v1` |
| `ESPN_LEAGUE_ID`, `ESPN_TEAM_ID` | Ingestion, solvers | The league and team to manage |
| `ESPN_S2`, `ESPN_SWID` | `sync_league` and other ESPN reads | Your ESPN session cookies. Keep them in a secret store and never commit them |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Tracing | Bare `http://<host>:4318`. Tracing is off when unset |

## Development

```bash
black --check .                     # reports drift, doesn't block CI
mypy src/                           # reports drift, doesn't block CI
DB_PASSWORD=test pytest tests/ -v   # blocks merges
```

After you add or change a route, regenerate the API docs, or `tests/test_api_docs.py` fails:

```bash
DB_PASSWORD=test python scripts/export_openapi.py
```

Enable the pre-commit hook, which runs pytest, once per clone with `git config core.hooksPath .githooks`. See [Development](docs/development.md) for CI details and the published image.

## Documentation

The full documentation is in the [`docs/`](https://github.com/cvillarr23/fantasy-core-pipeline/tree/main/docs) folder.

| Read | To |
|---|---|
| [Decision pipelines](docs/decision-pipelines/index.md) | Predict a lineup, waiver, trade, rumor or draft decision from its inputs |
| [API reference](docs/api-reference.md) and [queue publishing](docs/queue-publishing.md) | Look up routes, payloads and queue contracts |
| [Data model](docs/data-model.md) and [ingestion](docs/ingestion.md) | See which tables exist and which job fills each |
| [Jobs CLI and MCP tools](docs/jobs-cli.md) | Start and inspect jobs without the web UI |
| [Read-only access](docs/read-only-access.md) | Query the database safely |
| [Development](docs/development.md) | Run the checks and understand the image |

## License

Code, configuration and documentation are licensed under the [MIT License](LICENSE). Third-party dependencies retain their own licenses. See [third-party notices](THIRD_PARTY_NOTICES.md) for dependency licenses and image redistribution.
