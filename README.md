# BigQuery Pipeline Health Monitor

An execution-centric observability layer for a BigQuery data platform. It tracks
freshness, SLA breaches, run outcomes, performance, and basic data-quality
deltas across dozens of scheduled pipelines — and surfaces alert-ready messages
for Teams/Email or a BI dashboard.

> This is a sanitized portfolio version. Project, dataset, and table names are
> placeholders. No proprietary identifiers, credentials, or internal data are included.

## Why

Most teams discover a broken pipeline when a stakeholder complains about a stale
dashboard. This monitor flips that around: it reads execution facts directly from
BigQuery's `INFORMATION_SCHEMA.JOBS_BY_PROJECT`, compares them to a per-table SLA
catalog, and writes one row per pipeline run with a computed status, severity and
root-cause hint.

## Core Concepts

| Object | Role |
| --- | --- |
| `health_monitor` | Per-execution log — one row per pipeline run. |
| `monitor_sla_config` | Catalog of monitored tables: SLA, cadence, producer, deep-check flags, upstream dependencies. |
| `vw_health_monitor_latest` | Latest status per table. |
| `vw_health_monitor_alerts` | Active FAIL / WARN / NO_DATA only. |
| `vw_health_monitor_perf` | 30-day performance trend for charts. |
| `vw_health_monitor_lineage` | Downstream ↔ upstream dependency status (traceability). |
| `health_monitor_notifications` | State table: one row per active incident (de-dup). |
| `vw_health_monitor_notify_queue` | Exactly the rows a notifier should send this run. |
| `sp_health_monitor_apply_notifications` | Persists notification state after a send. |

## Status Model

- `PASS` — ran on time, no issues.
- `WARN` — approaching SLA, or row count dropped vs previous run.
- `FAIL` — failed run, or staleness beyond the fail threshold.
- `NO_DATA` — no execution found in the lookback window.

Severity maps to `P1 / P2 / P3` for triage.

A table can also inherit `WARN` from a degraded upstream (dependency rollup,
STEP 2c). Those rows are tagged `status_source = 'INHERITED'` with `dep_cause`
naming the culprit(s), so a healthy-looking table never hides an upstream
regression. An inherited `WARN` reverts to `PASS` automatically once all
upstreams recover.

## Producers Supported

1. **Scheduled queries** — detected automatically via `INFORMATION_SCHEMA`.
2. **Tableau Prep flows** — do not appear in `INFORMATION_SCHEMA`, so they are
   tracked with a daily stub row plus a deep-check on the target table
   (`MAX(updated_column)`), until an external feeder is live (see
   [docs/tableau_prep_feeder.md](docs/tableau_prep_feeder.md)).
3. **Alteryx workflows** — external producers handled the same way as Tableau
   Prep (daily stub + deep-check on the target table).

## Repository Structure

- `sql/01_setup.sql` — one-time DDL + SLA config seed (incl. dependency edges).
- `sql/02_recurring_monitor.sql` — the scheduled-query body (idempotent):
  STEP 2 (SQ monitor) → 2.1 (external-producer stubs) → 2b (deep-check) →
  2c (dependency rollup).
- `sql/03_views.sql` — reporting views (latest, alerts, perf, lineage).
- `sql/04_notifications.sql` — notification layer (state table, notify queue
  view, apply procedure).
- `config/monitor_sla_config.example.csv` — example SLA catalog.
- `docs/` — architecture, Tableau Prep feeder, and notification feeder notes.

## Design Highlights

- **Idempotent**: only writes when there is real movement. Re-running hourly is safe.
- **NO_DATA dedup**: tables without jobs log at most once per calendar day.
- **Deep-check via scripting**: reads `amount_column` / `updated_column` from the
  config table using `EXECUTE IMMEDIATE`, instead of hard-coding a giant `UNION ALL`.
- **Dependency rollup**: a downstream table inherits `WARN` from any degraded
  upstream declared in `depends_on`, with auto-recovery and multi-level
  propagation (4 passes).
- **Low-noise notifications**: one alert per table, re-sent only when the status
  changes; a single ~12h reminder for persistent FAIL/NO_DATA; recovery notices.
- **Failure-tolerant**: a missing table in deep-check is logged, not fatal.

## How To Run

1. Replace placeholders in the SQL:
   - `my-project` → your GCP project id
   - `analytics` → your dataset
2. Run `sql/01_setup.sql` once in the BigQuery UI.
3. Schedule `sql/02_recurring_monitor.sql` as an hourly Scheduled Query.
4. Run `sql/03_views.sql` once to create the reporting views.
5. Run `sql/04_notifications.sql` once to create the notification objects, then
   wire an external notifier to the queue (see
   [docs/notification_feeder.md](docs/notification_feeder.md)).
6. Point a dashboard (Looker Studio / Tableau) at the views.

## Notes

- Cost is negligible: STEP 2 only reads `INFORMATION_SCHEMA`; deep-check is one
  small aggregate per enabled table.
- The recurring job intentionally ignores `producer_type = 'tableau_prep'` so
  externally-fed rows are never overwritten.
- The goal of this repository is to demonstrate a practical data observability pattern for analytics pipelines, not to expose any proprietary pipeline logic or internal infrastructure.
