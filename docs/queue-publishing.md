---
title: Queue publishing
description: The RabbitMQ queues core publishes to, what each message contains, and how idempotency keys stop duplicates.
sidebar_position: 6
---

Core publishes to seven RabbitMQ queues. Six are consumed by `fantasy-browser-worker`: the API sends all six, and `sync_players` also publishes straight to `waiver_actions`. The seventh, `job_runs`, carries run commands to core's own job launcher. Every message is durable JSON on the default exchange, with the queue name as the routing key. Core also publishes facts to the `job_events` topic exchange, described in [How do events start runs?](#how-do-events-start-runs).

:::tip[Accepted is not done]
A `202` or `queued` status means the message left core, not that ESPN changed. The worker confirms results into `execution_log`, and the activity runner verifies them. See [Activity submissions](./activity-api.md).
:::

## How does a message get from a request to the worker?

```mermaid
sequenceDiagram
    participant C as Caller
    participant API as Core API
    participant DB as Postgres
    participant R as Activity runner
    participant MQ as RabbitMQ
    participant W as Browser worker
    C->>API: POST /v1/trigger/lineup (X-API-Key)
    API->>DB: activity_actions + activity_outbox + bot_decisions
    API->>MQ: publish (confirmed)
    API-->>C: 202 accepted, tracking_id
    Note over R,DB: If the publish failed, the runner retries from the outbox
    MQ->>W: deliver
    W->>DB: execution_log row
    R->>DB: verify against ESPN, update outcome
```

Trigger queues go through the **outbox**. The API saves the action and the message in one transaction, publishes immediately, and leaves retries to the activity runner. A saved message is never lost if the broker is down.

The trade queues skip the outbox. They claim the offer in `execution_log` first, then publish, and reconcile by hand if the result is uncertain. An approved outgoing offer is the exception: its claim queues a `trade-submit` launcher run through `job_runs`, keyed `trade-submit@<offer_key>`, so approving a pending claim again resumes it instead of needing a hand reconcile.

## What queues are there?

| Queue | Path | Source | Idempotency key |
|---|---|---|---|
| `lineup_updates` | Outbox | `POST /v1/trigger/lineup` | `lineup-<team>-<hash>` |
| `waiver_actions` | Outbox | `POST /v1/trigger/waiver` | `waiver-<team>-<hash>` |
| `draft_targets` | Outbox | `POST /v1/trigger/draft-pick` | `<league>:<pick_number>:<espn_id>` |
| `trade_responses` | Direct from API | `POST /v1/trade/incoming/{id}/decision` and `.../decision/retry` | `decision_key` |
| `trade_negotiations` | Direct from API | `POST /v1/trade/incoming/{id}/counter` | Publication key in `outcome_details` |
| `waiver_actions` (alerts) | Ingestor | `sync_players` | None |
| `job_runs` | Run outbox | `launcher.publish.publish_run` (Jobs API, scheduler, `POST /v1/trade/offers/{offer_key}/approve`) | `run_log.dedupe_key` |

The outboxes publish with a passive queue declaration, so `lineup_updates`, `waiver_actions`, `draft_targets` and `job_runs` must already exist on the broker. The trade queues are declared durable on publish.

:::note
`POST /v1/trigger/rumor-action` has no queue of its own. It evaluates rumor signals and sends the resulting moves through the lineup and waiver triggers.
:::

## What do the messages contain?

Every API message carries a nullable `traceparent` field, and the same value goes in the AMQP headers, so a worker span can join the API's trace. It is separate from `tracking_id`, which is the human-facing UUID. A caller running inside a recorded run (`run_log_service.run_scope`) also sends an `X-Run-Id` header through `trigger_client`, and the API links the new action to that run for the audit log. Lineup, waiver claim and draft player IDs are **ESPN IDs**; those trigger routes reject a Sleeper ID with a 422. Counter staging and injury alerts use Sleeper IDs.

See the [queue contract explorer](/reference/queues) for schemas, required fields and placeholder examples, or download the [AsyncAPI 3.0 spec](./asyncapi.yaml).

:::warning[Two payloads on one queue]
`waiver_actions` carries both API claims (ESPN player IDs) and ingestor injury alerts (Sleeper player IDs). Injury alerts have `event_type: "INJURY_STATUS_CHANGE"` and no `team_id`, `tracking_id` or trace context. A consumer must not treat them as claims.
:::

Lineup and waiver triggers use ESPN player IDs. `trade_negotiations` uses internal Sleeper IDs because the worker stages the counter from core's player mapping. Core strips `decision_inputs`, swap `kind`, and request-only `after_tracking_id` before publishing.

Draft targets expire while waiting in the outbox. The route returns 409 for a filled or expired pick and 503 on delivery failure; retry with the same key.

### Direct publisher: injury alerts

Player sync publishes injury alerts directly when a rostered player's status changes to `Questionable`, `Doubtful` or `Out`. It checks that the queue exists before publishing.

## How do I update the contract?

Edit `docs/asyncapi.yaml` alongside publisher changes. The contract tests validate real publisher output, reject undocumented fields, and compare channels with the shared queue constants.

```bash
DB_PASSWORD=test pytest tests/test_asyncapi_docs.py
npx @asyncapi/cli validate docs/asyncapi.yaml
```

## How does idempotency work?

A repeated request returns `status: "duplicate"` with the original `tracking_id` instead of publishing again. The guard is a unique index on `activity_actions(league_id, kind, idempotency_key)`, where `kind` is the queue name.

| Rule | Detail |
|---|---|
| Season and week suffix | If `decision_inputs` has `season` and `week`, they are appended to the key, so a week-old key can't swallow next week's action. |
| Reuse window | After a key's action has finished (not queued, delivered or running) and the TTL has passed, the key is released and can be used again. |
| Pending work | An action still queued, delivered or running keeps its key, however old. |
| No key | The request always publishes. The web UI's manual moves omit it. |

| Queue | Key release TTL | How the caller builds the key |
|---|---|---|
| `lineup_updates` | 30 min | SHA-256 of the Job name, team, season and week, and the sorted swaps. The Job name comes from the CronJob's downward API, so each new Job publishes but pod retries within one Job don't. |
| `waiver_actions` | 7 days | SHA-256 of team, season, week, add and drop, plus the IR player if chained. No Job name: a claim stays queued on ESPN until waivers process, so any re-run that week must dedupe. If season or week is missing, no key is sent. |
| `draft_targets` | 15 min | `<league_id>:<pick_number>:<espn_id>`. |

Callers retry connection errors, timeouts and 5xx responses, six attempts with a 5 s delay that doubles to 30 s. They never retry a 4xx.

## How does a claim wait for an IR move?

An add-only waiver claim can be chained behind an IR move that makes room for it.

```mermaid
stateDiagram-v2
    [*] --> Held: POST /trigger/waiver with after_tracking_id
    Held --> Published: IR move verified_complete before hold_until
    Held --> Cancelled: IR move rejected, expired, failed or needs manual check
    Held --> Cancelled: hold_until passes
    Published --> [*]
    Cancelled --> [*]
```

| Rule | Detail |
|---|---|
| Caller order | Post the IR move to `/v1/trigger/lineup` first. Then post the claim with `after_tracking_id` set to the returned `tracking_id`. |
| Requirements | The claim must omit `drop_player_id`. The parent must exist, belong to the same team, contain an `ir` entry and not be failed. |
| Hold length | `ACTIVITY_DEPENDENCY_HOLD_SECONDS`, default 3600. |
| Failure | A cancelled claim is marked `skipped` and its key is released, so a fresh IR move can queue a new claim. |
| Transient parent failure | The claim stays held. |
| Unreadable parent | The route returns 503 and queues nothing. |

## How do run commands reach the launcher?

`src/launcher/publish.publish_run` validates the job and its params against the catalog, then writes the `queued` `run_log` row and a `job_run_outbox` row in one transaction and publishes a `RunCommand` to `job_runs`. A failed publish is retried by `activity_runner.drain_job_runs`, which both the API's background tick and the launcher loop call.

| Trigger | `dedupe_key` |
|---|---|
| `schedule` | `job@slot` |
| `chain` | `job@chain_root` |
| `event` | `job@key@debounce_window` |
| `manual`, `cli`, `mcp` | A fresh UUID (the run id) |
| A fan-out child (any trigger) | `job@parent_run#param=value` |

A second request with a used key returns the existing run as `duplicate`, because `run_log.dedupe_key` is unique. The launcher acks each command once it has checked the run is still `queued` at the command's current `attempt` and added it to its pending list, not when the run starts, so a run waiting for the pod cap never trips RabbitMQ's 30-minute `consumer_timeout`. After a restart it rebuilds that list from queued `run_log` rows. The initial attempt past `expires_at` ends as `skipped (expired)`; retries of an attempt that already started keep their retry budget. A run refused by `overlap: forbid` ends as `skipped (overlap)`, except that a `schedule`, `chain` or `event` run waits when every run holding the job is an event run. An event is a speed-up over the job's schedule, so a slot or chain step that skipped behind one would alert, and could fail its chain, for work done moments early. A manual, CLI or MCP run still gets the 409, and a waiting run still expires at its `expires_at`.

A job with catalog `fan_out: {param, values}` fans out each run that leaves `param` unset. The launcher claims that run with executor `fan_out` and starts nothing for it. The scheduler then publishes one child command per value, with the parent's params plus `param=value`, the parent's trigger and chain root, and `parent_run_id` = the parent. Children are ordinary commands: they wait for the pod cap like any run, and neither their parent nor their siblings count as an overlap. A child whose parent has ended (cancelled) is `skipped (fan_out_ended)`. The parent ends `success` once every child succeeds, or `failure` (`fan_out_failed`) once none is pending and any did not.

Jobs that share a resource (trade-scan and trade-inbox both drive the stored ESPN browser session) name a catalog concurrency group: top-level `groups: {<name>: {limit: N}}` and `group: <name>` on each job. A run whose group already has `limit` launcher runs of its jobs `running` waits, under `forbid` too, since another job holds the resource; its `expires_at` still bounds the wait. A fan-out parent takes no slot, its children each do. KEDA browser worker pods aren't counted yet: they join groups once the worker runs under the launcher.

The pod gets `RUN_ID`, `RUN_TRIGGER`, `RUN_PARENT_ID` and `JOB_NAME=<job>@<dedupe_key>`. Its outermost `run_scope` adopts the row and keeps the catalog job name.

### How do approval runs work?

An approval run waits for a person. It is a `run_log` row with executor `approval` and status `waiting`, written directly, not through `job_runs`: by core, or by the worker's trade scan for each staged offer (see below). It launches nothing and is never `running`, so it holds no pod, concurrency-group or overlap slot, and the watcher has nothing to stop when it is cancelled. Its `expires_at` is when it expires.

There are two ways to open one:

| From | How | Row |
|---|---|---|
| A running process | `POST /v1/runs/{run_id}/approvals {key, title, then?, link?, expires_at?}` (`X-API-Key`). `then = {job, params}` is validated against the catalog. `expires_at` defaults to 24h and is capped at 7 days | `job_name=approval`, `trigger_type=approval`, `parent_run_id` = the asking run, dedupe `approval@<run_id>#<key>`, so a repeat returns `duplicate` |
| A chain step | `steps.<name>: {approval: {timeout, title}, after: [...]}`. The name must not be a catalog job | `job_name` = the step, `trigger_type=chain`, parented to the chain root, dedupe `<step>@<root>`. It expires after `timeout`, never past the chain's `max_duration` |

It ends one of these ways:

| Event | Status / `end_reason` | Then |
|---|---|---|
| Approved (`POST /v1/runs/{id}/approve`) | `success` / `approved` | `then` starts as a `manual` run by the approver, parented to the approval, dedupe `<job>@<approval id>`, with no chain root. A chain step's `on: success` edges run |
| Dismissed (`POST /v1/runs/{id}/dismiss`) | `skipped` / `dismissed` | Nothing. A chain step's `on: success` edges skip as `dependency_failed` |
| Replaced by a newer one (`approval_service.resolve_approval(..., "superseded")`) | `skipped` / `superseded` | Same as dismissed |
| Past `expires_at` (the scheduler's sweep, every tick) | `skipped` / `expired` | Same as dismissed. An expired approval can't be approved even before the sweep reaches it |
| Its chain root is cancelled | `cancelled` | Nothing |

The approve and dismiss routes record the caller (`x-auth-request-user`) as `requested_by`, and answer 409 for an approval that is no longer waiting or has expired. A route that owns more state, such as trade approval, calls `approval_service.resolve_approval` on its own cursor and `start_approved_run` after its commit. If starting `then` fails, the scheduler starts it on a later tick, while the approval is younger than `manual_queue_ttl`; the dedupe key keeps it to one run. A declined approval is a decision, not a failure: a chain root whose only unsuccessful steps were declined, or skipped because of one, ends `success`.

Trade offers are the one approval core doesn't open. Worker pods have no API key, so the trade scan inserts each staged offer's approval itself (the worker's `db/run_log.js` `openApproval`, mirroring `Runs.insert_approval`: dedupe `approval@<scan run>#<offer_key>`, `then = {trade-submit, {offer_key}}`, `link = /trades?offer=<key>`, `expires_at` the earlier of the next `trade-scan` slot and 72h). The only other change the worker makes is waiting → `superseded` when the next scan retires the offer. Core does everything else: the Trades page's approve and dismiss routes resolve it in their claim transaction (the generic approve and dismiss routes answer 409 for it), and the expiry sweep dismisses the offer in the same transaction (`dismissed_by: "expired"`). `tests/test_trade_approval_postgres.py` pins the shared contract. See [outgoing offers](./decision-pipelines/outgoing-trades.md#what-waits-for-your-approval).

## How do events start runs?

An event is a fact, such as `rumor.signal_created`, that can start runs. A job subscribes through catalog `on_event`, with a `debounce`.

```mermaid
flowchart LR
  emit[emit_event or the worker] -->|routing key = event key| ex[(job_events topic)]
  ex -->|"#"| q[(job_events.launcher)]
  q --> sched[scheduler: on_event, debounce]
  sched -->|publish_run| runs[(job_runs)]
```

| Field | Meaning |
|---|---|
| `event_id` | A fresh UUID. The run it starts stores it in `run_log.event_id` |
| `key` | The fact, as `<domain>.<fact>` in lowercase. It is also the routing key, and never a wildcard |
| `subject` | What the fact is about, such as `player:4046` |
| `payload` | A JSON object for logs and other subscribers. Runs don't receive it, so a job with required params can't subscribe |
| `emitted_by_run_id` | The emitting `run_log` row, or `null` outside a run |
| `at` | When it happened, in ISO 8601 with a timezone |

**Publishing from core.** Call `src.launcher.events.emit_event(key, subject, payload)` after your own work has committed, so the run it starts can read that work. It returns the `event_id`, or `None` if the broker didn't take the event. A broker failure is logged and never raised, because a retry of the job wouldn't emit again and every subscriber has a schedule to fall back on. A bad key or an unserializable payload raises `ValueError`.

**Publishing from the worker.** Publish the same six fields as JSON to the `job_events` exchange, with `key` as the routing key, `persistent: true` and `contentType: application/json`, on a confirm channel. Check the exchange exists without changing it (`checkExchange`), and send the W3C `traceparent` as a message header, not in the body. Take `emitted_by_run_id` from the run the bot adopted: `RUN_ID` is only in the environment until it is adopted.

**`rumor.signal_created`.** The worker's rumor digest emits one per `rumor_signals` row, after that run's rows commit, with subject `player:<player_id>` and payload `{"signal_id": <rumor_signals.id>}`. `sync_rumors` doesn't emit it: `raw_signals` rows mean nothing to `rumor_action_service` until the digest has interpreted them.

The launcher owns `job_events.launcher`, a durable queue it declares at startup with no arguments, bound with `#`. Its depth is in the heartbeat and `GET /v1/launcher/health`. An event published before that queue first exists is lost, because nothing is bound to the exchange. Another subscriber binds its own queue.

### How does debounce work?

The first event in a window starts the run right away, and later events in that window start nothing. Windows are fixed, aligned to the Unix epoch, and picked from the event's own `at`, so a redelivered event is a no-op. An event is judged by its own `at`: once it is older than the `debounce` when the launcher handles it, it is skipped as expired, and a run it did start expires `debounce` after `at`.

| Case | Outcome |
|---|---|
| Key no job subscribes to | Acked and ignored |
| Several jobs subscribe to the key | Each gets its own run, on its own `debounce` |
| Job is paused | One `skipped (paused)` run per window, carrying the `event_id` |
| Another event run of the job is running | Waits for it, even under `overlap: forbid` |
| A non-event run of the job is running under `overlap: forbid` | `skipped (overlap)`, as for any other trigger |
| Run still waiting after `debounce` | `skipped (expired)`, because a later event has its own window |
| Malformed message | Logged and dropped |
| Launcher was down, events waiting in the queue | Processed on restart. An event older than its `debounce` is recorded as `skipped (expired)` and starts nothing, one row per old window. Newer ones start a run as usual |
| Event can't be recorded, for example `run_log` unavailable | Returned to the queue and retried for 15 minutes, holding up the events behind it, then dropped with an ERROR log |

:::warning[A run can miss a later event]
An event that lands after its window's run has read its data starts nothing. It waits for the next event in a later window or for the job's schedule, so a subscribed job should keep one. An emitter that sends a batch should commit the whole batch before the first `emit_event`.
:::

## Related

- [API reference](./api-reference.md): which endpoints publish and which need an API key.
- [Activity submissions](./activity-api.md): reading an action's delivery and verification state.
- [Incoming trade inbox API](./decision-pipelines/incoming-trade-api.md): the trade message contracts and recovery.
- [ESPN reverse engineering notes](/worker/espn-reverse-engineering): how the worker acts on these messages.
