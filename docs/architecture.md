# Architecture

## Goal

Detect broken, late, or shrinking data pipelines *before* a stakeholder notices a
stale dashboard — using execution facts that BigQuery already records.

## Data Flow

```mermaid
flowchart TD
    A[INFORMATION_SCHEMA.JOBS_BY_PROJECT] -->|last job per table| B[STEP 2: SQ monitor]
    C[monitor_sla_config] --> B
    C --> D[STEP 2.1: Prep stub]
    B --> E[(health_monitor)]
    D --> E
    C --> F[STEP 2b: deep-check MERGE]
    E --> F
    F --> E
    E --> G[STEP 3: views]
    G --> H[Dashboard / Notifier]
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
  per day.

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
