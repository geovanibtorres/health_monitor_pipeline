# Notification Feeder

The SQL layer (`sql/04_notifications.sql`) does the *thinking* — de-duplication,
status-change detection, reminders and recovery — and exposes it as a queue view
plus a state procedure. A small external **notifier** does the *acting*: it reads
the queue, sends one grouped message per run, then persists state.

Any scheduler works: an **Alteryx** workflow, a Cloud Function, an Airflow task,
or a cron job. The reference implementation is an hourly Alteryx workflow.

## Contract

The notifier must, on every run:

1. **Read** the queue:
   ```sql
   SELECT table_name, notify_kind, overall_status, severity, status_source,
          dep_cause, alert_message, root_cause_hint, error_message,
          freshness_hours, sla_warn_hours, sla_fail_hours, checked_at
   FROM `my-project.analytics.vw_health_monitor_notify_queue`;
   ```
2. **Stop early** if the queue is empty (no message that run).
3. **Group** all rows into a single message (one email per run, not one per row).
4. **Send** the message to the recipients / channel.
5. **Persist state** — only after a successful send:
   ```sql
   CALL `my-project.analytics.sp_health_monitor_apply_notifications`();
   ```

Reading the queue and calling the procedure are decoupled on purpose: if the send
fails, state is **not** advanced, so the same rows are retried next run instead of
being silently lost.

## `notify_kind` buckets

| notify_kind | Meaning | Bucket |
| --- | --- | --- |
| `ACTION_NEW` | New FAIL / NO_DATA | Action |
| `ACTION_CHANGED` | Status changed into/among FAIL / NO_DATA | Action |
| `ACTION_REMINDER` | FAIL / NO_DATA still open ~12h later | Action |
| `ATTENTION_NEW` | New WARN | Attention |
| `ATTENTION_CHANGED` | Status changed into WARN | Attention |
| `RECOVERED` | Back to PASS after an incident | Recovered |

A useful subject line summarizes the counts, e.g.:

```
Pipeline Health | ACTION 2 | ATTENTION 1 | RECOVERED 1
```

`status_source = 'INHERITED'` rows are degraded because of an upstream; use
`dep_cause` to point the reader at the real root cause.

## Reference implementation (Alteryx)

An hourly Alteryx workflow implements the contract:

1. **Input tool** runs the queue query against BigQuery.
2. A **Count Records + Filter** short-circuits the run when the queue is empty.
3. **Formula / Summarize** tools build the grouped HTML body and the subject line
   (counts per bucket).
4. An **Email tool** sends one message to a distribution list.
5. A **Python tool** (via `BlockUntilDone`, so it runs *after* the email) calls
   `sp_health_monitor_apply_notifications()` to persist state.

### Security notes (why nothing sensitive lives in this repo)

- **Credentials**: BigQuery access uses a service account provided to the runtime
  at execution time (never committed). Store the key outside version control and
  reference it from an environment variable or a secrets manager.
- **Recipients / SMTP**: the recipient list and mail-relay settings are
  environment configuration, not code — keep them in the scheduler's config, not
  in the repo.
- **Least privilege**: the notifier only needs `SELECT` on the queue view and
  `EXECUTE`/`CALL` on the procedure. It does not need write access to
  `health_monitor`.

## Manual test (safe)

You can exercise the logic without sending anything: read the queue, inspect the
rows, and only call the procedure once you are happy with what *would* have been
sent.

```sql
-- What would be sent this run?
SELECT * FROM `my-project.analytics.vw_health_monitor_notify_queue`;

-- Persist state (normally done by the notifier AFTER a successful send)
CALL `my-project.analytics.sp_health_monitor_apply_notifications`();
```
