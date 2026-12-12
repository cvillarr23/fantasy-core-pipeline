---
title: Trade scoring
description: How optimal starter changes and fantasy schedules produce G*, C*, the rest-of-season term R and the final score.
sidebar_position: 6
---

The trade score measures how an exchange changes optimal starters, weighted by fantasy opponents. Use it to compare G*, C* and coverage before reviewing an offer.

```mermaid
flowchart LR
    P[Validate proposal and ownership] -->|send and receive IDs| C[Current trade context]
    C -->|exact-week pools| B[Before and after lineup solves]
    B -->|our and their starter deltas| D[Scored weeks]
    C -->|fantasy schedule and strength| W[Weekly weights]
    D -->|our deltas| G[G*]
    D -->|negative counterparty deltas| I[C*]
    W -->|our opponent multiplier| G
    W -->|direct or indirect weight| I
    C -->|weeks after the horizon through the playoffs| R[R]
    G -->|weighted gain| F[Final score]
    I -->|weighted benefit| F
    R -->|rest-of-season value| F
```

## What can you propose?

| Input or rule | Requirement |
| --- | --- |
| REST / MCP | `POST /v1/trade/score` / `score_trade_proposal` |
| Scope | League, season, week, horizon (default 4) |
| Teams | Our team and a different counterparty |
| Players | Nonempty send/receive ESPN IDs; no duplicates or overlap |
| Ownership | Each player belongs to its sending team in the current snapshot; failure is 409 |

For each horizon week, the scorer exchanges players and solves each team's starters before and after. Bench and IR have no standalone value; the scorer uses exact-week VORP without the lineup-only defense multiplier.

## How are G*, C*, R and the final score calculated?

Signs are from our perspective. `ΔL` is after minus before optimal starter VORP for one week.

```text
G = Σ ΔL_us,w
I = Σ ΔL_them,w
m(z) = 1 + 0.25 × clamp(z, −2, 2)
G* = Σ ΔL_us,w × m(our fantasy opponent's z)
C* = Σ −ΔL_them,w × counterparty_weight_w
R = Σ ΔL_us,w × k_w over the rest-of-season weeks
final_score = G* + C* + R
our_schedule_adjustment = G* − G
```

The rest-of-season weeks run from the week after the horizon through the league's last fantasy
playoff week. ESPN's `playoffTeamCount` and `playoffMatchupPeriodLength` give the playoff weeks:
ceil(log2(teams)) rounds right after the regular season, which is weeks 15–17 here. Each week is
scored like a horizon week, from its own exact-week rows, which come from `draft_prep_refresh
--rest-of-season`.

| Rest-of-season week | k | Why |
| --- | --- | --- |
| Fantasy playoff week | 1.0 | A playoff loss ends the season |
| Regular week past the horizon | 0.5 | Far-out projections are noisier, and only seeding is at stake |

R counts only our side, with no opponent multiplier, because those pairings aren't known yet.
The counterparty's rest-of-season change is reported, not scored. `costs_playoff_value` flags a
package whose playoff weeks lose us lineup value. It ranks the package lower and is never a gate.
If rest-of-season weeks exist but none can be scored, R is null (`no_scored_weeks`). It is then
left out of `final_score` instead of withholding it. With no rest-of-season weeks left, R is 0.

| Weight | Rule |
| --- | --- |
| Opponent multiplier `m` | Range 0.5–1.5 |
| Teams face each other | Counterparty weight equals our opponent multiplier |
| Other matchup | Counterparty weight is `0.25 × m(their opponent's z)` |
| Fantasy bye | Weight 0 |
| Unknown pairing/strength | Weight unavailable, not 1 |

| Example: our gain +4 against z=1; their gain +2 | G* | C* | Final |
| --- | --- | --- | --- |
| They face another z=0 team | 5 | −0.5 | 4.5 |
| We face each other; their z=1 | 5 | −2.5 | 2.5 |

:::note[Scoring does not authorize a trade]
There is no built-in acceptance threshold here. Human approval and worker gates apply separately; the [shadow policy](incoming-trades.md#shadow-policy) only records hypothetical verdicts.
:::

## How likely is the counterparty to accept?

`acceptance` estimates whether the other manager would accept, and `score.components.acceptance_likelihood` echoes its likelihood with `in_final_score: false`. It ranks candidates and picks alternatives. It is **not** a term in `final_score` and never a gate. Its constants live in `src/services/trade_acceptance.py`, and `model_version` (`acceptance-v1`) changes when they do.

```text
league_rate  = (accepted_all + 4 × 0.15) / (offers_all + 4)
manager_rate = (accepted + 3 × league_rate) / (offers + 3)
logit(p) = logit(manager_rate) + activity + fairness + market,  p clamped to [0.01, 0.95]
```

| Term | Rule |
| --- | --- |
| History (`base_logit`) | Our resolved outgoing offers to this manager this season, shrunk toward the league rate. `accepted` and `vetoed` count as yes; `declined` and `expired` as no; `withdrawn`/`cancelled` (our doing) don't count. |
| `activity` | `0.35 × clamp(z, −2, 2)`, z being this manager's completed trades this season (ESPN `transactionCounter`) plus the offers they sent us, standardized over every team except ours |
| `fairness` | `1.5 × (I − G) / (\|I\| + \|G\| + 1)`: a trade lopsided in our favor scores lower. G and I are the unweighted horizon lineup changes (ours and theirs), not the rest-of-season value R or `roster_spot` |
| `market` | `1.0 × clamp(Δ / 100, −1, 1)`, Δ being ESPN percent owned of what they receive minus what they send |

A missing input adds 0 and is named in `unavailable_inputs` (`offer_history`, `no_offer_history`, `activity`, `fairness`, `market`), so a likelihood is always present: with nothing known it is the 0.15 prior. Outcome history comes from [offer resolutions](outgoing-trades.md#how-is-an-offer-resolved), so it stays empty until the worker reports them.

## When is a week unscored?

| Condition | Treatment |
| --- | --- |
| Traded player unmapped or unknown position | Unscored week |
| Traded player lacks required exact-week metrics | Unscored week |
| Neither team has usable week metrics | Unscored week |
| Unsupported starter slot or unfillable lineup | Unscored week |
| Traded player's confirmed NFL bye | Legitimate exclusion |
| Injured player not available that week | Legitimate exclusion; see [How do injuries change a week?](#how-do-injuries-change-a-week) |
| Missing metrics and unreadable NFL schedule | Cannot confirm a bye |
| Missing untraded-player metrics/mapping/position | Omit player; record `partial_roster_weeks` if the week still scores |
| Unfillable K/D-ST on either side | Hold slot on both sides to avoid artificial gains |

## How do injuries change a week?

Injuries change each week's lineup inputs, not the score formula. The rules live in `src/injury_timeline.py`. ESPN's live fantasy `injuryStatus` decides a player's status. ESPN's public injuries feed (`sync_injuries`, table `player_injuries`) adds only the expected return date, which maps to the first week whose game for his NFL team falls on or after it, so a bye is skipped.

| Situation | Treatment |
| --- | --- |
| No `player_injuries` row for the player, or the NFL schedule can't be read | Old rule: out only in the as-of week if ESPN says `OUT` or `INJURY_RESERVE` |
| `OUT`, `INJURY_RESERVE`, suspended or in an IR slot, with a return week | Sits the as-of week and every week before the return week |
| `INJURY_RESERVE` with no return date | Sits the whole horizon, but counts in the rest-of-season weeks |
| Plain `OUT` with no return date | Back the next week |
| `QUESTIONABLE` or `DOUBTFUL` | As-of week only: a positive VORP is scaled by 0.75 or 0.25. A negative VORP is never raised |

Each scored week lists its `injury_adjustments`. `injuries` gives every traded player's status, return date, `expected_return_week` and `weeks_out`. Bye outlooks on the roster, chat, MCP and waiver pages ignore injury timelines.

## How should you read incomplete scores?

| Output | Meaning |
| --- | --- |
| Raw G/I | Sum scored weeks; null if none score |
| G* or C* | Null if any required weight in scored weeks is unknown |
| `final_score` | Requires both weighted terms; null for empty or entirely fantasy-bye-weighted scored horizon |
| `complete_horizon` | No unscored horizon weeks; does not certify full roster coverage or known strength |
| `unscored_weeks[].reasons` | Why weeks were withheld |
| `final_score_unavailable_reasons` | Why weighted terms/final score were withheld |

:::warning[Partial means partial]
No prior-week metric fills a gap. A numeric partial-horizon score is not a full-horizon estimate.
:::

<details>
<summary>Roster impact and raw player totals</summary>

| Evidence | Contents |
| --- | --- |
| `roster_impact` | Before/after starter lists, totals, deltas, held slots, exclusions and non-IR roster sizes |
| Roster limit | Sum configured non-IR slots |
| Unequal trade | Report `exceeds_roster_limit`; do not simulate drops or suppress the numeric score |
| `raw_vorp` | Single-week mapped incoming minus outgoing VORP, missing internal IDs and unmapped ESPN IDs |

Raw player totals are separate evidence; they do not calculate G* or rank the incoming inbox.

</details>

## Related

- [Context and strength](trade-context.md)
- [Outgoing evaluation](outgoing-trades.md)
- [Incoming review](incoming-trades.md)
- Implementation: [trade_score_service.py](https://github.com/cvillarr23/fantasy-core-pipeline/blob/main/src/services/trade_score_service.py)
