-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline Health Monitor — STEP 3: Reporting views
--
-- Run MANUALLY ONCE (CREATE OR REPLACE is idempotent). Point your dashboard
-- (Looker Studio / Tableau) at these views.
--
-- Replace placeholders before running:
--   my-project  -> your GCP project id
--   analytics   -> your dataset
-- ─────────────────────────────────────────────────────────────────────────────

-- 3.1  Latest health per table (one row per table_name)
CREATE OR REPLACE VIEW `my-project.analytics.vw_health_monitor_latest` AS
SELECT *
FROM `my-project.analytics.health_monitor`
QUALIFY ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY checked_at DESC) = 1;

-- 3.2  Active alerts only (FAIL / WARN / NO_DATA)
CREATE OR REPLACE VIEW `my-project.analytics.vw_health_monitor_alerts` AS
SELECT *
FROM `my-project.analytics.vw_health_monitor_latest`
WHERE overall_status IN ('FAIL','WARN','NO_DATA')
ORDER BY severity, freshness_hours DESC;

-- 3.3  Performance trend (last 30 days — chart source)
CREATE OR REPLACE VIEW `my-project.analytics.vw_health_monitor_perf` AS
SELECT
    table_name, pipeline_group, producer_type,
    run_started_at, duration_seconds, slot_seconds, gb_processed, gb_billed,
    cache_hit, total_modified_partitions,
    run_status
FROM `my-project.analytics.health_monitor`
WHERE run_started_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY);
