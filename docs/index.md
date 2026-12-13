---
title: Core pipeline
description: What the core pipeline does, where it fits in the platform, and where each part is documented.
sidebar_position: 0
slug: /
---

The core pipeline is the decision engine and control API for an automated ESPN fantasy football manager. It ingests player, projection and league data, scores every player by value over replacement (VORP), solves lineups and waiver claims, scores trades, and publishes approved actions to RabbitMQ for the [browser worker](/worker/) to carry out.

```mermaid
flowchart LR
    I[Ingestion] -->|weekly_stats| V[VORP matrix]
    V --> S["Solvers and scorers<br/>lineup, waivers, trades, draft"]
    S -->|"POST /v1/trigger/*"| API[Core API]
    UI[Web UI] -->|"/v1/*"| API
    API <--> PG[(Postgres)]
    API -->|action queues| MQ[(RabbitMQ)]
    MQ --> W[Browser worker]
    W --> E([ESPN])
```

Core is the only service that publishes ESPN actions to RabbitMQ. A person approves every trade before it reaches ESPN.

## Where do I look?

| I want to… | Read |
|---|---|
| Set the database, broker, API key and league variables | [Configuration](#configuration) |
| Understand how a lineup, waiver, trade, rumor or draft decision is made | [Decision pipelines](decision-pipelines/index.md) |
| Look up routes and their payloads | [API reference](api-reference.md) and the [API explorer](/core/api/) |
| See which queues core publishes to and what each message holds | [Queue publishing](queue-publishing.md) |
| Find which table a job fills | [Data model](data-model.md) and [Ingestion](ingestion.md) |
| Start and inspect jobs without the web UI | [Jobs CLI and MCP tools](jobs-cli.md) |
| Query the database safely | [Read-only access](read-only-access.md) |
| Run tests and understand the container image | [Development](development.md) |

## Configuration

Core reads its settings from environment variables. These are the ones you need to get started; each feature page lists the rest, and the [environment variable reference](/reference/configuration) lists every variable across the platform.

| Variable | Purpose |
|---|---|
| `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` | Postgres connection. Set `DB_HOST` outside a cluster. |
| `REDIS_HOST`, `REDIS_PORT` | Redis for idempotency keys, draft state and live game data. |
| `AMQP_URL` | RabbitMQ connection URL. |
| `TRIGGER_API_KEY` | Required in the `X-API-Key` header of `/v1/trigger/*` and the other write routes. It has no default. |
| `ESPN_LEAGUE_ID`, `ESPN_TEAM_ID` | The league and team to manage. |

To install the whole platform, follow [Self-host on Kubernetes](/installation/kubernetes) or [Local development](/installation/local-development).
