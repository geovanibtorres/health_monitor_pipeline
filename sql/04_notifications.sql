-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline Health Monitor — STEP 4: Notification layer (state + notify queue)
--
-- Turns the raw latest-status view into an actionable, low-noise notification
-- queue with de-duplication and state, consumed by an external notifier
-- (Alteryx workflow, Cloud Function, Airflow task, etc.) that:
--   1) reads  vw_health_monitor_notify_queue,
--   2) emails the rows (one grouped message per run),
--   3) calls sp_health_monitor_apply_notifications() to persist the new state.
-- See docs/notification_feeder.md for the feeder contract.
--
-- Notification rules:
--   • Notify on any status != PASS (WARN, FAIL, NO_DATA).
--   • ONE notification per table_name; RE-NOTIFY only when the STATUS changes
--     (a severity-only change does NOT re-notify). Silent while unchanged.
--   • FAIL / NO_DATA persisting: ONE reminder ~12h after the first notice.
--   • WARN: never re-sent (only re-notifies if the status changes).
--   • NO_DATA: treated as ACTION (same bucket as FAIL).
--   • RECOVERED (back to PASS): notified once, then the state row is cleared.
--
-- Run STEPS 1 & 2 once (manually) to create the objects. STEP 3 is optional.
--
-- Replace placeholders before running:
--   my-project  -> your GCP project id
--   analytics   -> your dataset
-- ─────────────────────────────────────────────────────────────────────────────


-- 1) STATE TABLE — one row per table with an ACTIVE (non-PASS) incident.
--    Rows are removed automatically when the table recovers to PASS.
CREATE TABLE IF NOT EXISTS `my-project.analytics.health_monitor_notifications` (
  table_name             STRING NOT NULL,
  notified_status        STRING,    -- last status emailed (WARN | FAIL | NO_DATA)
  notified_severity      STRING,
  notified_status_source STRING,    -- SELF | INHERITED
  first_notified_at      TIMESTAMP, -- when the current incident was first emailed
  last_notified_at       TIMESTAMP,
  reminder_sent          BOOL,      -- TRUE once the ~12h FAIL/NO_DATA reminder went out
  updated_at             TIMESTAMP
);


-- 2) NOTIFY QUEUE VIEW — the rows the notifier should email THIS run.
--    notify_kind buckets:
--      ACTION_NEW / ACTION_CHANGED / ACTION_REMINDER  → FAIL or NO_DATA
--      ATTENTION_NEW / ATTENTION_CHANGED              → WARN
--      RECOVERED                                      → back to PASS
CREATE OR REPLACE VIEW `my-project.analytics.vw_health_monitor_notify_queue` AS
WITH latest AS (
  SELECT
    table_name, overall_status, severity, status_source, dep_cause,
    alert_message, root_cause_hint, error_message,
    freshness_hours, sla_warn_hours, sla_fail_hours, checked_at
  FROM `my-project.analytics.vw_health_monitor_latest`
),
joined AS (
  SELECT
    l.*,
    s.notified_status,
    s.first_notified_at AS state_first_notified_at,
    s.reminder_sent
  FROM latest l
  LEFT JOIN `my-project.analytics.health_monitor_notifications` s
    USING (table_name)
),
classified AS (
  SELECT
    *,
    CASE
      -- back to PASS after an active incident → announce recovery, then clear
      WHEN overall_status = 'PASS'
           AND notified_status IS NOT NULL AND notified_status != 'PASS'
        THEN 'RECOVERED'
      -- brand-new incident (was PASS/unknown, now non-PASS)
      WHEN overall_status != 'PASS'
           AND (notified_status IS NULL OR notified_status = 'PASS')
        THEN IF(overall_status = 'WARN', 'ATTENTION_NEW', 'ACTION_NEW')
      -- status changed among non-PASS states (e.g. WARN→FAIL, FAIL→NO_DATA)
      WHEN overall_status != 'PASS'
           AND notified_status != 'PASS'
           AND notified_status != overall_status
        THEN IF(overall_status = 'WARN', 'ATTENTION_CHANGED', 'ACTION_CHANGED')
      -- unchanged FAIL/NO_DATA, single reminder ~12h after first notice
      WHEN overall_status IN ('FAIL', 'NO_DATA')
           AND notified_status = overall_status
           AND COALESCE(reminder_sent, FALSE) = FALSE
           AND TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), state_first_notified_at, HOUR) >= 12
        THEN 'ACTION_REMINDER'
      ELSE NULL
    END AS notify_kind
  FROM joined
)
SELECT
  table_name,
  notify_kind,
  overall_status,
  severity,
  status_source,
  dep_cause,
  alert_message,
  root_cause_hint,
  error_message,
  freshness_hours,
  sla_warn_hours,
  sla_fail_hours,
  checked_at,
  state_first_notified_at AS first_notified_at
FROM classified
WHERE notify_kind IS NOT NULL;


-- 3) OPTIONAL — SILENT BASELINE (run ONCE, right after STEPS 1 & 2).
--    Records the tables that are ALREADY non-PASS as "already notified", so the
--    first run does NOT blast an email for pre-existing issues — only NEW
--    changes from that point on will fire. Leave commented if you WANT the
--    first run to report the current backlog.
/*
MERGE `my-project.analytics.health_monitor_notifications` T
USING (
  SELECT table_name, overall_status, severity, status_source
  FROM `my-project.analytics.vw_health_monitor_latest`
  WHERE overall_status != 'PASS'
) S
ON T.table_name = S.table_name
WHEN NOT MATCHED THEN INSERT
  (table_name, notified_status, notified_severity, notified_status_source,
   first_notified_at, last_notified_at, reminder_sent, updated_at)
  VALUES
  (S.table_name, S.overall_status, S.severity, S.status_source,
   CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), FALSE, CURRENT_TIMESTAMP());
*/


-- 4) STATE PROCEDURE — apply the state transitions for the rows currently in the
--    queue. The notifier calls this AFTER sending the email:
--        CALL `my-project.analytics.sp_health_monitor_apply_notifications`();
--    It only touches tables present in vw_health_monitor_notify_queue (i.e. the
--    exact set that was just emailed), so state always matches what was sent.
CREATE OR REPLACE PROCEDURE `my-project.analytics.sp_health_monitor_apply_notifications`()
BEGIN
  MERGE `my-project.analytics.health_monitor_notifications` T
  USING (
    SELECT table_name, notify_kind, overall_status, severity, status_source
    FROM `my-project.analytics.vw_health_monitor_notify_queue`
  ) S
  ON T.table_name = S.table_name
  -- recovered → drop the incident row
  WHEN MATCHED AND S.notify_kind = 'RECOVERED' THEN DELETE
  -- existing incident → refresh; reset reminder/first_notified only on NEW/CHANGED
  WHEN MATCHED THEN UPDATE SET
    notified_status        = S.overall_status,
    notified_severity      = S.severity,
    notified_status_source = S.status_source,
    last_notified_at       = CURRENT_TIMESTAMP(),
    updated_at             = CURRENT_TIMESTAMP(),
    reminder_sent = CASE
      WHEN S.notify_kind = 'ACTION_REMINDER' THEN TRUE
      WHEN S.notify_kind IN ('ACTION_NEW','ATTENTION_NEW','ACTION_CHANGED','ATTENTION_CHANGED') THEN FALSE
      ELSE T.reminder_sent END,
    first_notified_at = CASE
      WHEN S.notify_kind IN ('ACTION_NEW','ATTENTION_NEW','ACTION_CHANGED','ATTENTION_CHANGED') THEN CURRENT_TIMESTAMP()
      ELSE T.first_notified_at END
  -- brand-new incident → insert
  WHEN NOT MATCHED AND S.notify_kind != 'RECOVERED' THEN INSERT
    (table_name, notified_status, notified_severity, notified_status_source,
     first_notified_at, last_notified_at, reminder_sent, updated_at)
    VALUES
    (S.table_name, S.overall_status, S.severity, S.status_source,
     CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), FALSE, CURRENT_TIMESTAMP());
END;
