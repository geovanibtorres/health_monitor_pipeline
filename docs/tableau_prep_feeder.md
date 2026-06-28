# Tableau Prep Feeder

Tableau Prep flows do **not** appear in `INFORMATION_SCHEMA.JOBS_BY_PROJECT`, so
the SQL monitor cannot see their runs directly. There are two layers of coverage.

## Layer 1 — Built-in (no external job)

Even with no feeder, Prep tables are still monitored:

1. **STEP 2.1** inserts one stub row per Prep table per day (`row_count = NULL`).
2. **STEP 2b** deep-checks the target table and derives `last_updated` from
   `MAX(updated_column)`, then computes freshness/status/severity.

This answers "is the Prep output table fresh?" using the data itself, which is
usually what matters for a downstream dashboard.

## Layer 2 — External feeder (run-level detail)

To capture per-run detail (start/end, duration, success/failure), an external
job inserts one row per Prep run into `health_monitor`. Pick one:

- **A) Polling** — Cloud Run / Cloud Function calls the Tableau REST API every
  few minutes:
  `GET /api/3.x/sites/<site>/flows/<flow-id>/runs` → insert new runs.
- **B) Webhook** — Tableau Server `FlowRunCompleted` webhook → Cloud Function →
  insert one row per event.
- **C) Manual fallback** — ops runbook insert when the feeder is down:

```sql
INSERT INTO `my-project.analytics.health_monitor`
  (table_name, pipeline_group, producer_type, execution_id,
   run_started_at, run_ended_at, duration_seconds,
   run_status, freshness_hours, sla_warn_hours, sla_fail_hours,
   overall_status, severity, alert_message, checked_at)
SELECT
  'stg_billings_source_c','billings','tableau_prep','run-2026-05-04',
   TIMESTAMP '2026-05-04 10:50:00', TIMESTAMP '2026-05-04 11:02:00', 720,
   'SUCCESS',
   TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), TIMESTAMP '2026-05-04 11:02:00', HOUR),
   24, 48, 'PASS', 'P3', NULL, CURRENT_TIMESTAMP();
```

## Why feeder rows are safe

STEP 2 (the scheduled-query monitor) intentionally ignores
`producer_type = 'tableau_prep'`, so externally-fed rows are never overwritten.
STEP 2b only fills the *pending* (`row_count IS NULL`) row, so it complements
the feeder rather than clobbering it.
