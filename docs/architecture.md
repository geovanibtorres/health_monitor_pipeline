# Architecture

## Goal

Detect broken, late, or shrinking data pipelines *before* a stakeholder notices a
stale dashboard — using execution facts that BigQuery already records.

## Data Flow

```mermaid
flowchart TD
    A[INFORMATION_SCHEMA.JOBS_BY_PROJECT] -->|last job per table| B[STEP 2: SQ monitor]
    C[monitor_sla_config] --> B
    C --> D[STEP 2.1: external-producer stubs]
    B --> E[(health_monitor)]
    D --> E
    C --> F[STEP 2b: deep-check MERGE]
    E --> F
    F --> E
    C --> I[STEP 2c: dependency rollup]
    E --> I
    I --> E
    E --> G[STEP 3: views]
    G --> H[Dashboard]
    G --> J[STEP 4: notify queue]
    J --> K[External notifier: email/Teams]
    K --> L[sp_apply_notifications]
    L --> M[(health_monitor_notifications)]
    M --> J
```

## Two Tables

### `health_monitor` — the log
One row per pipeline run (or per NO_DATA detection, or per Prep stub). It mixes
three families of columns:

1. **Execution facts** — `run_started_at`, `duration_seconds`, `slot_seconds`,
   `gb_billed`, `run_status`, `error_message`.
2. **Data-quality deltas** — `row_count`, `total_amount_sum`, plus `*_prev`
   columns to compare against the previous run.
3. **Computed verdict** — `freshness_hours`, `overall_status`, `severity`,
   `root_cause_hint`, `alert_message`.

### `monitor_sla_config` — the catalog
One row per monitored table. Drives everything: which tables to watch, their SLA
thresholds, who produces them, and whether to run a deep-check (and on which
`amount_column` / `updated_column`).

## Why Execution-Centric

Reading `INFORMATION_SCHEMA.JOBS_BY_PROJECT` gives the *real* outcome of each
producer for free — no instrumentation in the pipelines themselves. The monitor
stays decoupled: add a table to `monitor_sla_config` and it is covered on the
next cycle.

## Idempotency

- **SQ runs**: the `already_logged` CTE skips any `execution_id` already written.
- **NO_DATA**: deduplicated by `table + day`, so a missing table logs at most
  once per calendar day instead of every hour.
- **Prep stubs**: the `already_today` CTE inserts at most one stub per table
  per day (applies to Tableau Prep and Alteryx external producers).

This makes the whole job safe to run hourly (or more often).

## Deep-Check via Scripting

STEP 2b uses `FOR ... DO ... END FOR` + `EXECUTE IMMEDIATE` to read each table's
`amount_column` / `updated_column` from the config and run one small aggregate.
This avoids a brittle, hard-coded `UNION ALL` over every table. A missing or
broken table is caught by an `EXCEPTION` handler and surfaced on the dashboard
instead of failing the whole monitor.

## Status & Severity

| Condition | status | severity |
| --- | --- | --- |
| No job in lookback window | `NO_DATA` | P1 |
| Producer run failed | `FAIL` | P1 |
| Staleness > fail threshold | `FAIL` | P1 |
| Staleness > warn threshold | `WARN` | P2 |
| Row count dropped vs previous | `WARN` | P2 |
| Only manual (UI) runs detected | `WARN`/`FAIL` | P2/P1 |
| On time, healthy | `PASS` | P3 |

`alert_message` is `NULL` on PASS, so a notifier can simply
`WHERE alert_message IS NOT NULL`.

## Dependency Rollup (STEP 2c)

Tables built from other monitored tables declare their upstreams in
`monitor_sla_config.depends_on`. After the deep-check, STEP 2c runs a 4-pass
`MERGE`: if any upstream is degraded (`WARN` / `FAIL` / `NO_DATA`) in its latest
check, the downstream row is forced to at least `WARN`, tagged
`status_source = 'INHERITED'`, and `dep_cause` names the culprit(s).

- Inherited problems cap at `WARN` (P2) — only a table's **own** failure is a
  `FAIL`, which keeps the root cause unambiguous.
- A table that is already non-PASS on its own keeps that status but still records
  `dep_cause`.
- The 4 passes let status propagate through multi-level chains
  (sources → `stn_billings` → `stg_costs`).
- When all upstreams recover, the inherited `WARN` reverts to `PASS`
  automatically. `vw_health_monitor_lineage` exposes each downstream–upstream
  edge with both statuses.

## Notification Layer (STEP 4)

The raw `vw_health_monitor_latest` would notify on every non-PASS row, every
run — far too noisy. `sql/04_notifications.sql` adds a stateful, de-duplicated
queue:

- `health_monitor_notifications` — one row per **active** incident.
- `vw_health_monitor_notify_queue` — exactly the rows to send **this** run,
  classified into buckets (`ACTION_*`, `ATTENTION_*`, `RECOVERED`).
- `sp_health_monitor_apply_notifications` — persists state after a successful
  send.

Rules: one alert per table; re-send only when the **status** changes; a single
~12h reminder for persistent `FAIL`/`NO_DATA`; one recovery notice, then the
state row is cleared. An external notifier (Alteryx workflow, Cloud Function,
etc.) reads the queue, sends one grouped message, then calls the procedure — see
[notification_feeder.md](notification_feeder.md).
