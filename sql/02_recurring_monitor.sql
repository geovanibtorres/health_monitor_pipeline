-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline Health Monitor — STEP 2: Recurring monitor (the Scheduled Query body)
--
-- Schedule this file HOURLY as a BigQuery Scheduled Query. It runs
-- STEP 2 -> STEP 2.1 -> STEP 2b sequentially. Cost is negligible
-- (STEP 2 only reads INFORMATION_SCHEMA; deep-check is a small aggregate
-- per enabled table).
--
-- Replace placeholders before scheduling:
--   my-project  -> your GCP project id
--   analytics   -> your dataset
-- ─────────────────────────────────────────────────────────────────────────────

-- ╔══════════════════════════════════════════════════════════════════════════╗
-- ║ STEP 2 — SCHEDULED-QUERY MONITOR  (RECURRING, idempotent)                ║
-- ║   For each scheduled_query table in monitor_sla_config:                  ║
-- ║     a) Find the LAST BigQuery job that wrote to that table               ║
-- ║        (INFORMATION_SCHEMA.JOBS_BY_PROJECT, last 30 days).               ║
-- ║     b) If we already logged that execution_id, SKIP (idempotent).        ║
-- ║     c) Compute freshness, status, severity, root-cause hint, alert.      ║
-- ║     d) INSERT one row into health_monitor.                               ║
-- ║   Tableau Prep handled separately (STEP 2.1 + external feeder).          ║
-- ╚══════════════════════════════════════════════════════════════════════════╝

INSERT INTO `my-project.analytics.health_monitor`
(
    table_name, pipeline_group, producer_type, execution_id,
    run_started_at, run_ended_at, duration_seconds,
    slot_seconds, gb_processed, gb_billed,
    cache_hit, total_modified_partitions,
    run_status, error_message,
    row_count, total_amount_sum, last_updated, row_count_prev, amount_prev,
    freshness_hours, sla_warn_hours, sla_fail_hours,
    overall_status, severity, root_cause_hint, alert_message,
    status_source, dep_cause, checked_at
)
WITH
-- Last BigQuery job per destination table in the last 30 days
bq_last_job AS (
    SELECT
        destination_table.table_id                         AS table_name,
        job_id                                             AS execution_id,
        start_time                                         AS run_started_at,
        end_time                                           AS run_ended_at,
        TIMESTAMP_DIFF(end_time, start_time, SECOND)       AS duration_seconds,
        ROUND(total_slot_ms / 1000.0, 2)                   AS slot_seconds,
        ROUND(total_bytes_processed / POW(1024,3), 3)      AS gb_processed,
        ROUND(total_bytes_billed   / POW(1024,3), 3)       AS gb_billed,
        cache_hit                                          AS cache_hit,
        total_modified_partitions                          AS total_modified_partitions,
        CASE WHEN error_result.message IS NULL THEN 'SUCCESS' ELSE 'FAILED' END
                                                           AS run_status,
        error_result.message                               AS error_message
    FROM `my-project`.`region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
    WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
      AND destination_table.dataset_id = 'analytics'
      AND destination_table.project_id = 'my-project'
      AND destination_table.table_id  IS NOT NULL
      AND end_time IS NOT NULL
      -- NOTE: "destination table with overwrite" Scheduled Queries are recorded
      -- by BigQuery as statement_type='SELECT' (not INSERT/MERGE). We therefore
      -- do NOT filter by statement_type, only by destination_table.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY destination_table.table_id
        ORDER BY start_time DESC
    ) = 1
),
-- Already-logged executions to keep this INSERT idempotent
already_logged AS (
    -- Logged SQ runs (by execution_id)
    SELECT DISTINCT execution_id
    FROM `my-project.analytics.health_monitor`
    WHERE producer_type = 'scheduled_query'
      AND execution_id IS NOT NULL
      AND checked_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 35 DAY)
    UNION ALL
    -- NO_DATA rows: deduplicate by table + day so we log at most once per day
    SELECT CONCAT('no_data_', table_name, '_', FORMAT_DATE('%Y%m%d', DATE(checked_at)))
    FROM `my-project.analytics.health_monitor`
    WHERE execution_id IS NULL
      AND checked_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 35 DAY)
),
joined AS (
    SELECT
        c.table_name,
        c.pipeline_group,
        'scheduled_query'                                  AS producer_type,
        j.execution_id,
        j.run_started_at,
        j.run_ended_at,
        j.duration_seconds,
        j.slot_seconds, j.gb_processed, j.gb_billed,
        j.cache_hit, j.total_modified_partitions,
        j.run_status, j.error_message,
        TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), j.run_ended_at, HOUR) AS freshness_hours,
        c.sla_warn_hours, c.sla_fail_hours
    FROM `my-project.analytics.monitor_sla_config` c
    LEFT JOIN bq_last_job j USING (table_name)
    WHERE c.producer_type = 'scheduled_query'
      AND (
        -- New SQ run not yet logged
        (j.execution_id IS NOT NULL
         AND j.execution_id NOT IN (SELECT execution_id FROM already_logged))
        OR
        -- NO_DATA: no job found AND not already logged today
        (j.execution_id IS NULL
         AND CONCAT('no_data_', c.table_name, '_', FORMAT_DATE('%Y%m%d', CURRENT_DATE()))
             NOT IN (SELECT execution_id FROM already_logged))
      )
)
SELECT
    table_name, pipeline_group, producer_type, execution_id,
    run_started_at, run_ended_at, duration_seconds,
    slot_seconds, gb_processed, gb_billed,
    cache_hit, total_modified_partitions,
    run_status, error_message,
    CAST(NULL AS INT64)     AS row_count,
    CAST(NULL AS FLOAT64)   AS total_amount_sum,
    CAST(NULL AS TIMESTAMP) AS last_updated,
    CAST(NULL AS INT64)     AS row_count_prev,
    CAST(NULL AS FLOAT64)   AS amount_prev,
    freshness_hours, sla_warn_hours, sla_fail_hours,
    -- overall_status
    CASE
      WHEN execution_id IS NULL                                          THEN 'NO_DATA'
      WHEN run_status   = 'FAILED'                                       THEN 'FAIL'
      WHEN freshness_hours > sla_fail_hours                              THEN 'FAIL'
      WHEN freshness_hours > sla_warn_hours                              THEN 'WARN'
      ELSE 'PASS'
    END AS overall_status,
    -- severity
    CASE
      WHEN execution_id IS NULL                                          THEN 'P1'
      WHEN run_status = 'FAILED'                                         THEN 'P1'
      WHEN freshness_hours > sla_fail_hours                              THEN 'P1'
      WHEN freshness_hours > sla_warn_hours                              THEN 'P2'
      ELSE 'P3'
    END AS severity,
    -- root_cause_hint
    CASE
      WHEN execution_id IS NULL
        THEN CONCAT('No execution found for ', table_name,
                    ' in the last 30 days. Check the Scheduled Query is enabled.')
      WHEN run_status = 'FAILED'
        THEN CONCAT('Producer FAILED: ', COALESCE(error_message,'(no message)'))
      WHEN STARTS_WITH(execution_id, 'bquxjob_')
        THEN CONCAT('Last run was MANUAL (BigQuery UI), not scheduled. ',
                    'Check if the Scheduled Query is paused or failing silently. ',
                    'Last manual run: ', CAST(freshness_hours AS STRING), 'h ago.')
      WHEN freshness_hours > sla_fail_hours
        THEN CONCAT('Stale: last run ', CAST(freshness_hours AS STRING),
                    'h ago (FAIL >', CAST(sla_fail_hours AS STRING), 'h).')
      WHEN freshness_hours > sla_warn_hours
        THEN CONCAT('Approaching SLA: last run ', CAST(freshness_hours AS STRING),
                    'h ago (WARN >', CAST(sla_warn_hours AS STRING), 'h).')
      ELSE NULL
    END AS root_cause_hint,
    -- alert_message (NULL when PASS so the notifier can WHERE alert_message IS NOT NULL)
    CASE
      WHEN execution_id IS NULL
        THEN CONCAT('[NO_DATA][P1] ', table_name, ' — no execution found in 30d.')
      WHEN run_status = 'FAILED'
        THEN CONCAT('[FAIL][P1] ', table_name, ' — ',
                    COALESCE(error_message,'(no message)'))
      WHEN STARTS_WITH(execution_id, 'bquxjob_')
           AND freshness_hours > sla_fail_hours
        THEN CONCAT('[FAIL][P1] ', table_name, ' — only MANUAL runs detected, ',
                    CAST(freshness_hours AS STRING),'h since last manual run.')
      WHEN STARTS_WITH(execution_id, 'bquxjob_')
        THEN CONCAT('[WARN][P2] ', table_name,
                    ' — last run was MANUAL, not scheduled. Check the SQ.')
      WHEN freshness_hours > sla_fail_hours
        THEN CONCAT('[FAIL][P1] ', table_name, ' stale ',
                    CAST(freshness_hours AS STRING),'h (>', CAST(sla_fail_hours AS STRING),'h).')
      WHEN freshness_hours > sla_warn_hours
        THEN CONCAT('[WARN][P2] ', table_name, ' stale ',
                    CAST(freshness_hours AS STRING),'h (>', CAST(sla_warn_hours AS STRING),'h).')
      ELSE NULL
    END AS alert_message,
    'SELF'                  AS status_source,
    CAST(NULL AS STRING)    AS dep_cause,
    CURRENT_TIMESTAMP() AS checked_at
FROM joined;


-- ╔══════════════════════════════════════════════════════════════════════════╗
-- ║ STEP 2.1 — EXTERNAL-PRODUCER STUB INSERT  (RECURRING — runs with SQ)     ║
-- ║   External producers (Tableau Prep, Alteryx) do NOT appear in           ║
-- ║   INFORMATION_SCHEMA, so we insert one stub row per table per day        ║
-- ║   (row_count = NULL). STEP 2b fills row_count, total_amount_sum,         ║
-- ║   last_updated, freshness_hours, overall_status, severity from the live  ║
-- ║   table via MAX(updated_column). already_today keeps it idempotent.      ║
-- ╚══════════════════════════════════════════════════════════════════════════╝
INSERT INTO `my-project.analytics.health_monitor`
(table_name, pipeline_group, producer_type, execution_id,
 run_started_at, run_ended_at, duration_seconds,
 slot_seconds, gb_processed, gb_billed, cache_hit, total_modified_partitions,
 run_status, error_message,
 row_count, total_amount_sum, last_updated, row_count_prev, amount_prev,
 freshness_hours, sla_warn_hours, sla_fail_hours,
 overall_status, severity, root_cause_hint, alert_message,
 status_source, dep_cause, checked_at)
WITH
prep_tables AS (
  -- External producers (no BigQuery job): Tableau Prep and Alteryx.
  SELECT table_name, pipeline_group, producer_type, sla_warn_hours, sla_fail_hours
  FROM `my-project.analytics.monitor_sla_config`
  WHERE producer_type IN ('tableau_prep', 'alteryx')
),
already_today AS (
  SELECT DISTINCT table_name
  FROM `my-project.analytics.health_monitor`
  WHERE producer_type IN ('tableau_prep', 'alteryx')
    AND DATE(checked_at) = CURRENT_DATE()
)
SELECT
  p.table_name,
  p.pipeline_group,
  p.producer_type                                           AS producer_type,
  CONCAT(p.producer_type, '-stub-', p.table_name, '-',
         FORMAT_DATE('%Y%m%d', CURRENT_DATE()))              AS execution_id,
  CAST(NULL AS TIMESTAMP)                                    AS run_started_at,
  CAST(NULL AS TIMESTAMP)                                    AS run_ended_at,
  CAST(NULL AS INT64)                                        AS duration_seconds,
  CAST(NULL AS FLOAT64)                                      AS slot_seconds,
  CAST(NULL AS FLOAT64)                                      AS gb_processed,
  CAST(NULL AS FLOAT64)                                      AS gb_billed,
  CAST(NULL AS BOOL)                                         AS cache_hit,
  CAST(NULL AS INT64)                                        AS total_modified_partitions,
  'SUCCESS'                                                  AS run_status,
  CAST(NULL AS STRING)                                       AS error_message,
  CAST(NULL AS INT64)                                        AS row_count,        -- STEP 2b fills this
  CAST(NULL AS FLOAT64)                                      AS total_amount_sum, -- STEP 2b fills this
  CAST(NULL AS TIMESTAMP)                                    AS last_updated,     -- STEP 2b fills this
  CAST(NULL AS INT64)                                        AS row_count_prev,
  CAST(NULL AS FLOAT64)                                      AS amount_prev,
  CAST(NULL AS INT64)                                        AS freshness_hours,  -- STEP 2b fills this
  p.sla_warn_hours,
  p.sla_fail_hours,
  'NO_DATA'                                                  AS overall_status,   -- STEP 2b recalculates
  'P1'                                                       AS severity,         -- STEP 2b recalculates
  'External-producer stub — awaiting STEP 2b deep-check to fill status.' AS root_cause_hint,
  CAST(NULL AS STRING)                                       AS alert_message,
  'SELF'                                                     AS status_source,
  CAST(NULL AS STRING)                                       AS dep_cause,
  CURRENT_TIMESTAMP()                                        AS checked_at
FROM prep_tables p
WHERE p.table_name NOT IN (SELECT table_name FROM already_today);


-- ╔══════════════════════════════════════════════════════════════════════════╗
-- ║ STEP 2b — DEEP CHECK  (RECURRING — runs RIGHT AFTER Step 2)              ║
-- ║   For each table WHERE deep_check_enabled = TRUE:                        ║
-- ║     a) Compute COUNT(*), SUM(amount_column), MAX(updated_column).        ║
-- ║     b) Find the previous deep-checked row (for delta comparison).        ║
-- ║     c) MERGE into the latest pending row for that table (the row just    ║
-- ║        INSERTed by STEP 2 or the Prep stub from STEP 2.1).               ║
-- ║   Reads column names from monitor_sla_config via EXECUTE IMMEDIATE, so   ║
-- ║   there is no giant hard-coded UNION ALL. Tables without updated_column  ║
-- ║   fall back to run_ended_at for last_updated.                            ║
-- ║   A missing/failed table is logged, not fatal (EXCEPTION handler).       ║
-- ╚══════════════════════════════════════════════════════════════════════════╝
FOR rec IN (
    SELECT table_name, amount_column, updated_column
    FROM `my-project.analytics.monitor_sla_config`
    WHERE deep_check_enabled = TRUE
)
DO
    BEGIN
    EXECUTE IMMEDIATE FORMAT("""
        MERGE `my-project.analytics.health_monitor` h
        USING (
            WITH stats AS (
                SELECT
                    COUNT(*)                          AS rc,
                    %s                                AS amt,
                    %s                                AS lu
                FROM `my-project.analytics.%s`
            ),
            prev AS (
                SELECT row_count AS rc_prev, total_amount_sum AS amt_prev
                FROM `my-project.analytics.health_monitor`
                WHERE table_name = '%s' AND row_count IS NOT NULL
                ORDER BY checked_at DESC
                LIMIT 1
            ),
            target_row AS (
                -- Latest row pending deep-check for this table. Match on
                -- (table_name, checked_at) so it works for BOTH scheduled_query
                -- rows (execution_id present) and tableau_prep stubs (NULL).
                SELECT table_name, checked_at, producer_type,
                       sla_warn_hours, sla_fail_hours, run_ended_at
                FROM `my-project.analytics.health_monitor`
                WHERE table_name = '%s'
                  AND row_count  IS NULL
                ORDER BY checked_at DESC
                LIMIT 1
            )
            SELECT
                t.table_name, t.checked_at,
                -- Treat Alteryx exactly like Tableau Prep for the branching below.
                IF(t.producer_type IN ('tableau_prep','alteryx'), 'tableau_prep', t.producer_type) AS producer_type,
                t.sla_warn_hours, t.sla_fail_hours, t.run_ended_at,
                s.rc, s.amt, s.lu,
                p.rc_prev, p.amt_prev,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), s.lu, HOUR) AS fresh_h
            FROM target_row t
            CROSS JOIN stats s
            LEFT JOIN prev p ON TRUE
        ) src
        ON h.table_name = src.table_name AND h.checked_at = src.checked_at
        WHEN MATCHED THEN UPDATE SET
            row_count        = src.rc,
            total_amount_sum = src.amt,
            last_updated     = COALESCE(src.lu, src.run_ended_at),
            row_count_prev   = src.rc_prev,
            amount_prev      = src.amt_prev,
            -- Prep rows derive freshness/status from last_updated; SQ rows keep STEP 2 values.
            freshness_hours  = IF(src.producer_type = 'tableau_prep' AND src.lu IS NOT NULL,
                                  src.fresh_h, h.freshness_hours),
            overall_status   = CASE
                                  WHEN src.rc < src.rc_prev THEN 'WARN'
                                  WHEN src.producer_type = 'tableau_prep' AND src.lu IS NOT NULL
                                    THEN CASE
                                      WHEN src.fresh_h > src.sla_fail_hours THEN 'FAIL'
                                      WHEN src.fresh_h > src.sla_warn_hours THEN 'WARN'
                                      ELSE 'PASS'
                                    END
                                  ELSE h.overall_status
                                END,
            severity         = CASE
                                  WHEN src.rc < src.rc_prev THEN 'P2'
                                  WHEN src.producer_type = 'tableau_prep' AND src.lu IS NOT NULL
                                    THEN CASE
                                      WHEN src.fresh_h > src.sla_fail_hours THEN 'P1'
                                      WHEN src.fresh_h > src.sla_warn_hours THEN 'P2'
                                      ELSE 'P3'
                                    END
                                  ELSE h.severity
                                END,
            root_cause_hint  = CASE
                                  WHEN src.rc < src.rc_prev
                                    THEN CONCAT('Row count decreased by ',
                                                CAST(src.rc_prev - src.rc AS STRING),
                                                ' rows (',
                                                CAST(ROUND(100.0 * (src.rc_prev - src.rc) / NULLIF(src.rc_prev, 0), 1) AS STRING),
                                                '%%). Prev: ', CAST(src.rc_prev AS STRING),
                                                ' > Current: ', CAST(src.rc AS STRING), '.')
                                  WHEN src.producer_type = 'tableau_prep' AND src.lu IS NOT NULL
                                    THEN CASE
                                      WHEN src.fresh_h > src.sla_fail_hours
                                        THEN CONCAT('Prep target table stale: last write ',
                                                    CAST(src.fresh_h AS STRING),
                                                    'h ago (FAIL >', CAST(src.sla_fail_hours AS STRING),
                                                    'h). Feeder not configured — derived from last_updated only.')
                                      WHEN src.fresh_h > src.sla_warn_hours
                                        THEN CONCAT('Prep target table approaching SLA: last write ',
                                                    CAST(src.fresh_h AS STRING),
                                                    'h ago (WARN >', CAST(src.sla_warn_hours AS STRING),
                                                    'h). Feeder not configured — derived from last_updated only.')
                                      ELSE CONCAT('Prep target table fresh (last write ',
                                                  CAST(src.fresh_h AS STRING),
                                                  'h ago). Feeder not configured — status derived from last_updated only.')
                                    END
                                  ELSE h.root_cause_hint
                                END,
            alert_message    = CASE
                                  WHEN src.rc < src.rc_prev
                                    THEN CONCAT('[WARN][P2] ', h.table_name, ' — row count decreased by ',
                                                CAST(src.rc_prev - src.rc AS STRING),
                                                ' rows (',
                                                CAST(ROUND(100.0 * (src.rc_prev - src.rc) / NULLIF(src.rc_prev, 0), 1) AS STRING),
                                                '%%). Prev: ', CAST(src.rc_prev AS STRING),
                                                ' > Current: ', CAST(src.rc AS STRING), '.')
                                  WHEN src.producer_type = 'tableau_prep' AND src.lu IS NOT NULL
                                    THEN CASE
                                      WHEN src.fresh_h > src.sla_fail_hours
                                        THEN CONCAT('[FAIL][P1] ', h.table_name, ' (Prep) stale ',
                                                    CAST(src.fresh_h AS STRING),
                                                    'h (>', CAST(src.sla_fail_hours AS STRING),'h).')
                                      WHEN src.fresh_h > src.sla_warn_hours
                                        THEN CONCAT('[WARN][P2] ', h.table_name, ' (Prep) stale ',
                                                    CAST(src.fresh_h AS STRING),
                                                    'h (>', CAST(src.sla_warn_hours AS STRING),'h).')
                                      ELSE NULL
                                    END
                                  ELSE h.alert_message
                                END
    """,
        IF(rec.amount_column IS NULL,
           'CAST(NULL AS FLOAT64)',
           CONCAT('ROUND(SUM(', rec.amount_column, '), 2)')),
        IF(rec.updated_column IS NULL,
           'CAST(NULL AS TIMESTAMP)',
           CONCAT('CAST(MAX(', rec.updated_column, ') AS TIMESTAMP)')),
        rec.table_name,   -- stats FROM clause
        rec.table_name,   -- prev WHERE
        rec.table_name    -- target_row WHERE
    );
    EXCEPTION WHEN ERROR THEN
        -- Table missing / deep-check failed: don't abort the whole monitor.
        -- Mark the pending row so the issue is visible on the dashboard.
        EXECUTE IMMEDIATE FORMAT("""
            UPDATE `my-project.analytics.health_monitor`
            SET root_cause_hint = CONCAT('Deep-check skipped: ', @@error.message),
                checked_at      = CURRENT_TIMESTAMP()
            WHERE table_name = '%s' AND row_count IS NULL
        """, rec.table_name);
    END;
END FOR;


-- ╔══════════════════════════════════════════════════════════════════════════╗
-- ║ STEP 2c — DEPENDENCY ROLLUP  (RECURRING — runs RIGHT AFTER Step 2b)       ║
-- ║   Traceability for tables built from other monitored tables (declared    ║
-- ║   in monitor_sla_config.depends_on). If ANY upstream dependency is        ║
-- ║   degraded (WARN / FAIL / NO_DATA) in its latest check, the downstream    ║
-- ║   table is forced to at least WARN and tagged status_source='INHERITED'   ║
-- ║   with dep_cause naming the culprit(s).                                   ║
-- ║                                                                           ║
-- ║   RULES                                                                    ║
-- ║     • Inherited problems cap at WARN (P2). Only a table's OWN failure is   ║
-- ║       a FAIL — keeps noise down and the root cause clear.                 ║
-- ║     • A table with its OWN non-PASS status keeps it, but still records     ║
-- ║       dep_cause so the dependency issue stays visible.                     ║
-- ║     • Auto-recovers: when all upstreams return to PASS, an INHERITED row   ║
-- ║       reverts to PASS.                                                     ║
-- ║     • 4 passes so status propagates through multi-level chains             ║
-- ║       (sources → stn_billings → stg_costs → ...).                          ║
-- ╚══════════════════════════════════════════════════════════════════════════╝
FOR pass IN (SELECT n FROM UNNEST([1, 2, 3, 4]) AS n) DO
  MERGE `my-project.analytics.health_monitor` h
  USING (
    WITH latest AS (
      SELECT table_name, overall_status, status_source, checked_at
      FROM `my-project.analytics.health_monitor`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY checked_at DESC) = 1
    ),
    -- Comma-separated list of degraded upstreams per downstream table.
    dep_state AS (
      SELECT
        c.table_name AS downstream,
        STRING_AGG(
          IF(lu.overall_status IN ('WARN','FAIL','NO_DATA'), dep, NULL),
          ', ' ORDER BY dep
        ) AS degraded_upstreams
      FROM `my-project.analytics.monitor_sla_config` c,
           UNNEST(c.depends_on) AS dep
      LEFT JOIN latest lu ON lu.table_name = dep
      GROUP BY c.table_name
    )
    SELECT
      ld.table_name,
      ld.checked_at,
      ld.overall_status AS self_status,
      d.degraded_upstreams
    FROM latest ld
    JOIN dep_state d ON d.downstream = ld.table_name
  ) src
  ON h.table_name = src.table_name AND h.checked_at = src.checked_at
  -- Own status is PASS but an upstream is degraded → inherit WARN.
  WHEN MATCHED AND src.degraded_upstreams IS NOT NULL AND src.self_status = 'PASS' THEN UPDATE SET
    overall_status  = 'WARN',
    severity        = 'P2',
    status_source   = 'INHERITED',
    dep_cause       = src.degraded_upstreams,
    root_cause_hint = CONCAT('Inherited WARN — degraded upstream(s): ', src.degraded_upstreams, '.'),
    alert_message   = CONCAT('[WARN][P2] ', h.table_name,
                             ' — degraded upstream(s): ', src.degraded_upstreams, '.')
  -- Own status is already non-PASS → keep it, just record the dependency cause.
  WHEN MATCHED AND src.degraded_upstreams IS NOT NULL AND src.self_status != 'PASS' THEN UPDATE SET
    dep_cause       = src.degraded_upstreams
  -- Upstreams recovered → revert a previously INHERITED WARN back to PASS.
  WHEN MATCHED AND src.degraded_upstreams IS NULL AND h.status_source = 'INHERITED' THEN UPDATE SET
    overall_status  = 'PASS',
    severity        = 'P3',
    status_source   = 'SELF',
    dep_cause       = NULL,
    root_cause_hint = NULL,
    alert_message   = NULL;
END FOR;
