---
title: Read-only access
description: Connect with the read-only grafana_reader Postgres role to inspect data safely, and fix the common connection errors.
sidebar_position: 4
---

`grafana_reader` is a Postgres role that can read every table and change nothing. Grafana's `FantasyFootballDB` datasource uses it, and you can use it to inspect data without risking a write. Use it instead of `bot_admin` for any query you don't intend to change data with.

## What can the role do?

| Capability | Granted |
|---|---|
| Connect to the `fantasy_football` database | Yes |
| `SELECT` on every table in the `public` schema | Yes, including tables created later |
| `INSERT`, `UPDATE`, `DELETE`, DDL | No |

Core's migrations run as `bot_admin`. A default privilege on that role's new tables grants `SELECT` to `grafana_reader` automatically, so a new table needs no extra step.

:::warning[It reads everything]
The grant is for the whole schema. That includes `activity_actions.payload`, `execution_log.error_message` and `llm_call_metrics`. Secret-looking keys are redacted from stored activity payloads, but treat query output as internal, and don't paste it into public issues.
:::

## Where does the role come from?

Core doesn't create the role. Your deployment provisions it once, as the admin role, and its password lives in your `<secret-store>`. The reference deployment, `fantasy-infra`, does this with a one-off Job that is safe to re-run: each run sets the password to the current secret value.

```mermaid
flowchart LR
    S[(Secret store)] -->|password| J[Role-init Job]
    J -->|CREATE ROLE + GRANT SELECT| PG[(Postgres)]
    S --> G[Grafana datasource]
    G -->|grafana_reader| PG
```

| Item | Value |
|---|---|
| Role | `grafana_reader` |
| Database | `fantasy_football` |
| Password | A key in `<secret-store>`; the path depends on your deployment |
| Consumed by | The Grafana `FantasyFootballDB` datasource |

## How do I connect for debugging?

You need network access to the Postgres service, such as a port-forward into `<namespace>` on `<cluster>`.

1. Read the password from `<secret-store>` into your shell. Don't put it on the command line or in a file:

   ```bash
   export PGPASSWORD="<read-only-password>"
   ```

2. Connect, replacing `<db-host>` with the Postgres host or your forwarded `localhost`:

   ```bash
   psql -h <db-host> -U grafana_reader -d fantasy_football
   ```

3. Verify the role is read-only. A write must fail:

   ```sql
   SELECT current_user;
   CREATE TEMP TABLE probe (id int);
   ```

   `current_user` returns `grafana_reader`. If the second statement succeeds, you're connected as the wrong role, so disconnect.

## What if it doesn't work?

| Symptom | Meaning | Check | Fix |
|---|---|---|---|
| `password authentication failed` | The password doesn't match the one the role was set with | Compare the password in `<secret-store>` with the Job's last run | Re-run the role-init Job so it resets the password to the stored value, then reconnect |
| `permission denied for table <name>` | The table was created before the default privilege existed | `\dp <name>` as an admin shows no `grafana_reader` grant | As the admin role, run `GRANT SELECT ON <name> TO grafana_reader;`, or re-run the Job |
| `role "grafana_reader" does not exist` | The Job never ran against this database | `\du` as an admin | Run the role-init Job |
| Connection times out | No route to the database | `<db-host>` and your port-forward | Restart the forward, then connect again |

## What can I query?

The reference dashboards read from these tables.

| Dashboard | Main tables |
|---|---|
| Execution log | `execution_log` |
| Bot decisions | `bot_decisions` |
| Backtests | `backtest_results` |
| Draft pipeline | `draft_picks`, `draft_slots`, `draft_config`, `execution_log` |

### Example queries

```sql title="Recent worker failures"
SELECT executed_at, transaction_type, bot_name, error_message
FROM execution_log
WHERE status IN ('failure', 'partial_failure')
ORDER BY executed_at DESC
LIMIT 20;
```

```sql title="Why did we make this lineup change?"
SELECT decided_at, action, target_player_id, drop_player_id,
       season, week, inputs
FROM bot_decisions
WHERE tracking_id = '<tracking-id>';
```

```sql title="Top VORP this week"
SELECT p.name, p.position, w.projected_points, w.vorp_score
FROM weekly_stats w
JOIN players p USING (player_id)
WHERE w.season = 2026 AND w.week = 6
ORDER BY w.vorp_score DESC
LIMIT 25;
```

```sql title="Incoming trade offers awaiting a decision"
SELECT id, status, counter_offer->>'espn_transaction_id' AS tx,
       counter_offer->'score'->>'final_score' AS score
FROM execution_log
WHERE transaction_type = 'trade_inbox' AND status = 'open'
ORDER BY executed_at DESC;
```

:::tip
Always filter `weekly_stats` on both `season` and `week`. Join on `player_id` only for Sleeper ids; use `players.espn_id` to match ESPN ids, and never compare the two spaces directly.
:::

## Related

- [Data model](./data-model.md): the tables and their JSONB columns.
- [Migrations](./migrations.md): why new tables become readable on their own.
