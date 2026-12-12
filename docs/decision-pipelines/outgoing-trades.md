---
title: Outgoing offers and evaluation
description: How raw evaluation, staged evidence and human approval produce outgoing trade requests.
sidebar_position: 7
---

Outgoing proposals use deterministic scoring before staging an offer for human approval. Use this page to understand package ranking and the difference between an approved receipt and an ESPN submission.

```mermaid
flowchart LR
    D[Deficit targets] -->|up to three teams| L[LLM packages]
    L -->|at most six packages| V[Validate IDs and ownership]
    V -->|four-week requests| S[Core trade scorer]
    S -->|eligible scores| R[Worker ranking]
    R -->|winning evidence| P[Grounded pitch]
    P -->|offer and evaluation| A[Stage offer and open approval run]
    A -->|approved offer key| Q[trade-submit launcher run]
    Q -->|trade_builder.js --offer-key, execution gates| W[Worker and ESPN]
```

## Which evaluation do you need?

| Evaluation | Inputs | Output |
| --- | --- | --- |
| `POST /v1/trade/evaluate`; MCP `evaluate_proposed_trade` | Internal incoming/outgoing IDs, exact season/week | Raw VORP totals and missing IDs |
| [Trade score](trade-scoring.md) | ESPN IDs, current ownership, horizon and schedules | Optimal starter impact, G*, C* and coverage |

```text
incoming_total = sum(available incoming VORP)
outgoing_total = sum(available outgoing VORP)
delta_vorp = incoming_total − outgoing_total
```

Duplicate IDs and IDs on both sides are rejected. Absent rows contribute nothing and appear in `missing_player_ids`; raw evaluation does not simulate slots, schedules or drops.

## Which generated packages qualify?

The worker targets up to three deficit teams and asks for at most six packages. Our outgoing side must include the target's deficit position.

| Gate | Requirement |
| --- | --- |
| Identity | Distinct, correctly owned ESPN IDs; no side overlap |
| Coverage | At least one scored week; no unmapped traded players |
| Our gain | Raw lineup gain >0 |
| Their gain | Raw lineup change ≥0 |
| Capacity | Neither side exceeds its roster limit |
| Final score/horizon | Positive weighted score and complete horizon are not required |

No eligible package means no staged offer. Unavailable scoring can fail the run rather than stage an unscored claim.

## How does the worker rank packages?

| Priority | Rule |
| --- | --- |
| 1. Score tier | Numeric `final_score` packages precede unweighted `our_lineup_gain` packages |
| 2. Value | Chosen score divided by scored-week count, descending |
| 3. Tie-breaks | More scored weeks, complete horizon, larger counterparty gain, then canonical package key |

Incoming inbox ranking uses total final score instead. The outgoing ranking keeps weighted and unweighted values in separate tiers.

<details>
<summary>Pitch, staged evidence and offer identity</summary>

| Evidence | Contents |
| --- | --- |
| Pitch | Deterministic score facts with cited evidence IDs |
| `proposal-evaluation-v1` | Exact request/response, target (deficit fields only for deficit-sourced targets), ranking basis/value/counts and pitch evidence paths |
| Pitch paths | JSON Pointers into the stored score |
| Invalid/absent evaluation | Unavailable panel; no inference from LLM text |
| `GET /v1/trade/offers` IDs | ESPN IDs even in `incoming_player_ids`/`outgoing_player_ids` |
| `offer_key` | Digest of identity, player sides, exact message and related transaction ID for counters |
| Thread root | Tracing metadata outside the digest |

Editing the message at approval creates a new key over the exact edited text. Core checks configured league/team, player sides and source; conflicting staged copies fail closed.

</details>

## What waits for your approval?

Each offer the scan stages gets an *approval run*: a `run_log` row with executor `approval`
and status `waiting`, which shows as "waiting for you" on the Runs tab and holds no pod or
`espn-session` slot. The worker's `trade_scan.js` writes it directly, in the scan's own run,
because worker pods have no API key for `POST /v1/runs/{run_id}/approvals`.

| Field | Value |
| --- | --- |
| Parent | The scan's run (`counter_offer.scan_run_id`) |
| Dedupe key | `approval@<scan_run_id>#<offer_key>`: re-staging the same offer opens nothing new |
| `trigger` | `key` (the offer key), `title`, `link` (`/trades?offer=<key>`), `then` = `{job: trade-submit, params: {offer_key}}` |
| `expires_at` | The next scheduled `trade-scan` slot or 72h after staging, whichever is sooner |

It ends in one of four ways, and only the Trades page can approve or dismiss it: the
generic `POST /v1/runs/{id}/approve` and `/dismiss` return 409 for an approval whose `then`
is `trade-submit`.

| Event | Approval run | Offer |
| --- | --- | --- |
| Approved on the Trades page | `success` / `approved`; the launcher starts `trade-submit` parented to it | `approved` |
| Dismissed on the Trades page | `skipped` / `dismissed` | `dismissed` |
| The next scan replaces the offer | `skipped` / `superseded` (the worker, with the offer's retirement) | `dismissed` (`replaced_by_scan`) |
| Past `expires_at` | `skipped` / `expired` (the scheduler's sweep) | `dismissed`, `dismissed_by: "expired"`, in the same transaction |

An offer with no approval run (staged by a scan run outside the launcher, which has no
`RUN_ID`) is approved and dismissed without one, and its send is started directly (the
*legacy* rows below).

## What happens when you approve?

```mermaid
stateDiagram-v2
    awaiting_approval --> superseded: Edited approval creates replacement offer
    awaiting_approval --> approval_pending: Lock, approve the approval run, commit claim plus audit
    awaiting_approval --> dismissed: Dismissed, superseded by a scan, or approval expired
    approval_pending --> approved: trade-submit run queued
    approval_pending --> awaiting_approval: Legacy only, run provably not queued
    approved --> approved: Duplicate returns original receipt
    approval_pending --> approved: Approve again resumes the claim
```

| Rule | Behavior |
| --- | --- |
| Route | `POST /v1/trade/offers/{offer_key}/approve` |
| Approver | Nonblank self-reported `approved_by` audit label |
| Optional message | `message`: nonblank after whitespace check; changed text is limited to 1000 characters; exact text is preserved |
| Authentication | No application-layer auth; deployment trust boundary applies |
| Lock | Read all rows for key under PostgreSQL advisory lock |
| Eligible state | `awaiting_approval` |
| Blocking history | A submitting or submitted row prevents a new send; a pending row is resumed |
| Committed before send | Exact payload, approver, time, tracking ID, `approval_run_id`, the approval run's `approved` outcome and `bot_decisions` audit |
| Approval run refused | 409 when the offer's approval run expired or already ended; nothing changes |
| Send | The approval run's `then`: a `trade-submit` launcher run, params `{offer_key}`, `requested_by` the approver, parent the approval run |
| Run dedupe key | `trade-submit@<approval run id>`: one run per approval, however often it is approved |
| Legacy send | No approval run: started directly, parent the staging scan's run, dedupe `trade-submit@<offer_key>` |
| Run queued | 202, `approved`, with the receipt's `run_id` |
| Duplicate approval | 200, original receipt, no new run |

The run is queued through the Jobs API's `publish_run` (a `job_runs` command), in its own
transaction after the claim commits. With an approval run, a failure leaves
`approval_pending` and returns 503: the approval already ended `success`, and the scheduler
starts a `then` run that didn't start. For a legacy offer, a start that provably wrote
nothing (catalog unmounted, job missing from the catalog) puts the claim back to
`awaiting_approval` with a `publish_error`, and anyone may approve again; any other failure
leaves `approval_pending` and returns 503. Approving again resumes that claim, keeping its
approver and tracking ID; the dedupe key returns the run the first attempt queued, if it
did, so a retry can't send twice. A changed message on a pending claim is 409.

The run reads the offer back with `GET /v1/trade/offers?offer_key=<key>`. With `offer_key`
and no `status`, that returns the key's latest row in any status, so the worker can tell
an offer that isn't approved from an unknown key.

An omitted or null `message`, or text exactly equal to the staged message, keeps the
original key and approval behavior. For changed text, core creates a replacement row,
marks all staged copies of the original key `superseded`, and commits the replacement
claim and audit in the same transaction. The approval run's `then.params.offer_key` is
pointed at the new key before it is approved. The approved payload contains the edited
`message` and approval for the new key, and the run is queued for that key; the response's
`offer_key` is that new key.
An existing offer under the edited key returns 409 rather than merging histories.

## How do you list and recover offers?

`GET /v1/trade/offers?status=awaiting_approval` lists staged offers, newest first. It also accepts `league_id`, `season`, `limit` (1–200, default 50) and `offset`. Player names resolve through `players.espn_id`; an unknown player keeps its ESPN id and a null name. The exact manager message is shown, and pod-local screenshots are not served.

Each offer carries `evaluation`, the score evidence the worker stored with a generated proposal. It is `null` for counters, manual offers and offers staged before the worker stored it. It is also `null`, with a logged warning, when the stored version is unknown or the payload is invalid, so one bad row never breaks the list. The evaluation is advisory: it is not part of `offer_key`, is not checked on approval and is never sent to the worker.

| Symptom | Meaning | What to do |
| --- | --- | --- |
| Approval request timed out or failed | The claim may or may not have committed | Read the offer back and compare its tracking id with the `trade-submit` run, the worker's `submitting` and `submitted` rows and, if needed, ESPN's pending trades. Don't republish because a request failed |
| Offer stays `approval_pending` | The claim committed but no run is confirmed | Approve again to resume the claim. The run's dedupe key keeps it to one send |
| Unknown whether the offer was sent | Outcome is not established | Keep it blocked. Only an operator who has shown that nothing was queued or sent may release a claim. No recovery endpoint exists |

## How is an offer resolved?

Core cannot see ESPN, so the worker reports the end state of a sent offer with `POST /v1/trade/offers/{offer_key}/resolution` (`X-API-Key` required):

```json
{"outcome": "declined", "resolved_at": "2026-10-22T03:00:00Z", "espn_transaction_id": "tx-9"}
```

`outcome` is `accepted`, `declined`, `expired`, `withdrawn`, `vetoed` or `cancelled`; `resolved_at` and `espn_transaction_id` are optional. The marker is stored at `outcome_details.resolution` on every sent row for the key and the row's `status` is unchanged. Repeating the same outcome returns the stored marker with `duplicate: true`; a different outcome is 409, as is an offer that was never approved. An unknown key is 404. `GET /v1/trade/offers` returns it as `resolution` (null while pending).

Until resolved, the offer's outgoing players are committed (see [trade context](./trade-context.md#what-are-committed-players)) and are not sent in other trades.

`GET /v1/trade/offers?status=approved` exposes `drafted_message` (the original generated
text, which can be null) and `message_edited: true` on edited rows. Unedited rows return
`drafted_message: null`, `message_edited: false` and `edited_by: null`. Edited rows expose
`edited_by`, the self-reported label of the person who changed the message.
`approval.approved_by` identifies the latest successful approver; after a run that
provably wasn't queued, a different person may re-approve without changing the editor.
`evaluation.pitch` remains the generated, evidence-backed draft. Human edits are not
validated against score evidence and do not change the stored evaluation.

Repeating the same edited approval through either the original or new key returns 200
with `duplicate: true`, the new key and the original receipt. Omitting the message on
either key also returns that receipt. A different message after approval returns 409.
A pending claim resumes on either key. A run that provably wasn't queued can be retried
for the same edited offer through either key; the original draft stays superseded.
Echoing the original draft through the original key also returns the replacement receipt,
even when that draft exceeds 1000 characters. Confirmed duplicate receipts through the
original key do not require the edited-key lock, so a worker claim does not block them.
A busy edited-key lock still returns retryable 409 when a new run is needed.
If a later scan stages the original key again, its live staged row takes precedence over
the historical redirect and can be approved independently.

Core caps an edited message at 1000 characters, a conservative limit it enforces itself.
Blank or oversized text returns 422 before changing any rows.

:::warning[An approved receipt is a queued run, not an ESPN send]
Worker enable, dry-run, approval and execution gates still apply, and the run waits behind other `espn-session` runs. `trade-submit` never retries (`max_attempts: 1`): if its run fails or ESPN's outcome is unknown, check the run on the Runs tab and ESPN's pending trades before sending the offer again.
:::

## Related

- [Trade candidates](trade-candidates.md): precomputed packages that already passed these gates
- [Incoming counters and review](incoming-trades.md)
- [Trade context](trade-context.md)
- Core: [trade_service.py](https://github.com/cvillarr23/fantasy-core-pipeline/blob/main/src/services/trade_service.py), [trade_offer_service.py](https://github.com/cvillarr23/fantasy-core-pipeline/blob/main/src/services/trade_offer_service.py)
- Worker: [proposal generator](https://github.com/cvillarr23/fantasy-browser-worker/blob/main/src/bots/trade_proposal.js), [package ranking](https://github.com/cvillarr23/fantasy-browser-worker/blob/main/src/lib/trade_scoring.js)
