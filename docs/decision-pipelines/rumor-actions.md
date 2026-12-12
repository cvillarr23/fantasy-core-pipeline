---
title: Rumor-driven actions and checkpoints
description: How qualifying news signals reuse decision rules and survive retries.
sidebar_position: 9
---

Qualifying rumor signals rerun the normal lineup or waiver rules. Use this page to see why a signal produced an action, no move or a deferred retry.

```mermaid
flowchart LR
    C[(Team checkpoint)] -->|watermark| F[Fetch newer signal IDs]
    F -->|confidence and action| Q[Qualify latest player signals]
    Q -->|target players| E[Normal lineup or waiver evaluation]
    E -->|matching moves| P[Save immutable payload and key]
    P -->|HTTP trigger| G[Gateway]
    G -->|accepted or duplicate| S[Save outcome]
    G -->|failure| R[Bounded retry]
    R -->|same payload and key| G
    S -->|fully accounted signals| C
```

## Which signals can act?

| Rule | Behavior |
| --- | --- |
| Read order | Increasing signal ID after the team's durable watermark |
| Confidence | At least `RUMOR_ACTION_CONFIDENCE_THRESHOLD`; default 0.75 |
| Duplicate player/action | Latest qualifying signal in the batch wins |
| Low-confidence/non-action rows | Still account for them so they cannot stall the cursor |

| Suggested action | Evaluation | Published subset |
| --- | --- | --- |
| `boost_waiver_priority` | Normal live waiver pools, >3 margin and IR gates | Moves adding a signaled player |
| `bench_watch` | Shared pregame lineup evaluation | Swaps removing a signaled current starter |

:::note[News does not override the optimizer]
Rumors add no score bonus and force no move. A qualifying signal with no normal-rule improvement becomes `no_beneficial_move`; unrelated moves wait for scheduled evaluation.
:::

Decision evidence adds signal ID, sentiment and confidence to VORP/source evidence. Missing inputs and identities are separate outcomes from no improvement.

## What starts a run?

| Trigger | When | No-benefit signal |
| --- | --- | --- |
| Schedule | Daily 21:45, or the `tuesday-weekly` chain's last step | Settled |
| `rumor.signal_created` event | After the 11:00 digest, once the catalog subscribes the job | Held for a later run |
| Manual or HTTP | On request | Settled |

The digest emits the event because it writes `rumor_signals`, the table this job reads. `sync_rumors` only writes `raw_signals`, so it emits nothing. The digest reads only RotoWire and Reddit rows, so the display-only `espn_news` and `bluesky` sources never reach this job. The schedule stays as the fallback, because an event is lost if the broker doesn't take it.

An event run reads VORP from the previous evening's refresh, which may not reflect the news behind a signal yet. It still publishes any move that clears the normal rules. A signal with no move stays behind the watermark instead of settling, so the 21:45 run evaluates it on fresh VORP. Signals settled in the meantime aren't evaluated or published again. Once a held signal is 24 hours old, the next run settles it whatever its trigger, so a paused or missed 21:45 run can't stall the cursor. `signals_held` in the outcome details counts the signals that run held, so a second event run on the same day re-evaluates and counts the same signals again.

## What survives a restart?

| Checkpoint field | Purpose |
| --- | --- |
| Team and version | PostgreSQL ownership; optimistic version check rejects overlapping updates |
| Watermark | Last contiguous fully accounted signal ID |
| Signal progress | Preparation, action links and recorded reasons |
| Prepared actions | Immutable payload, stable gateway key, attempt times and outcomes |
| Failed-job markers | Retain job failure state for seven days |

Preparation commits before HTTP publication. A crash after delivery replays the same key; database transactions never span gateway calls.

The legacy Redis `rumor_action:last_processed_id` initializes the first team checkpoint, then becomes a best-effort mirror. Pending work stops the watermark; accepted and already-queued outcomes both complete an action.

## When does retry stop?

| Work | Limit |
| --- | --- |
| Publication | Three failures |
| Signal evaluation | Three failures and 24 hours. A held signal has no time limit here, because a hold is not a failure |
| Waiver action | 24-hour retry window |
| Lineup action | 20-minute retry window; gateway key lasts 30 minutes |
| Different season/week | Drop prepared action rather than replay |
| Saved IR + add | Recheck `AUTO_PUBLISH_IR_MOVES` at delivery |

| Drop reason | Cause |
| --- | --- |
| `retry_limit_exceeded` | Three exhausted publisher calls. Internal HTTP attempts count as one call |
| `lineup_retry_window_expired` | A lineup action that stayed ambiguous past its window; it is not replayed |
| `waiver_retry_window_expired` | A waiver action past its 24-hour window |
| `decision_week_expired` | A prepared action from a different season or week |

Any invocation that drops work still fails, and its `JOB_NAME` is recorded as failed so other pods of that Job can't report an empty success. Later Jobs proceed. Pending actions are still retried after a Job has failed permanently. Failed-job markers expire after seven days. A signal for a player with a pending prepared waiver is covered by that action and queues no second copy. A new bench-watch signal waits behind any pending lineup action and stays behind the watermark until a later run can evaluate it. Missing ESPN identities are deliberate drops.

Terminal failures retain reasons in execution evidence. Completed checkpoint entries can be pruned below the watermark.

## How do you inspect the outcome?

| Result | Meaning |
| --- | --- |
| Returned claims/swaps | Newly published actions, plus watermark |
| `success` | All work accounted for, including no-op or duplicate outcomes |
| `partial_failure` / `failure` | Unaccounted work, missing identity or publication failure |
| Already queued | Gateway recognized an earlier publication; not proof of ESPN execution |

Inspect signal/action counters and drop reasons in [Activity](../activity-api.md) before attempting recovery.

## Related

- [Lineup rules](lineup-optimization.md)
- [Waiver and IR gates](waivers.md)
- Implementation: [rumor_action_service.py](https://github.com/cvillarr23/fantasy-core-pipeline/blob/main/src/services/rumor_action_service.py), [rumor_action_checkpoint.py](https://github.com/cvillarr23/fantasy-core-pipeline/blob/main/src/services/rumor_action_checkpoint.py)
