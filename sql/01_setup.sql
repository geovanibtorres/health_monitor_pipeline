-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline Health Monitor — STEP 1: One-time setup
--
-- Run MANUALLY in the BigQuery UI ONCE (or whenever the schema changes).
-- Recreates the log table + SLA config, then seeds the config.
--
-- Replace placeholders before running:
--   my-project  -> your GCP project id
--   analytics   -> your dataset
-- ─────────────────────────────────────────────────────────────────────────────

-- 1.1  health_monitor — EXECUTION-centric log (one row per pipeline run)
DROP TABLE IF EXISTS `my-project.analytics.health_monitor`;
CREATE TABLE `my-project.analytics.health_monitor` (
    -- WHO / WHAT
    table_name        STRING,    -- destination table monitored
    pipeline_group    STRING,    -- billings | costs | orders | forecast | ...
    producer_type     STRING,    -- 'scheduled_query' | 'tableau_prep' | 'manual'
    execution_id      STRING,    -- BigQuery job_id OR external flow run id
    -- WHEN / HOW LONG
    run_started_at    TIMESTAMP,
    run_ended_at      TIMESTAMP,
    duration_seconds  INT64,
    -- BIGQUERY PERFORMANCE (NULL for tableau_prep)
    slot_seconds      FLOAT64,
    gb_processed      FLOAT64,
    gb_billed         FLOAT64,
    cache_hit                 BOOL,
    total_modified_partitions INT64,
    -- EXECUTION OUTCOME
    run_status        STRING,    -- 'SUCCESS' | 'FAILED' | 'CANCELED'
    error_message     STRING,
    -- OPTIONAL DEEP CHECK
    row_count         INT64,
    total_amount_sum  FLOAT64,
    last_updated      TIMESTAMP,
    row_count_prev    INT64,
    amount_prev       FLOAT64,
    -- FRESHNESS / SLA
    freshness_hours   INT64,
    sla_warn_hours    INT64,
    sla_fail_hours    INT64,
    -- COMPOSITE STATUS
    overall_status    STRING,    -- PASS | WARN | FAIL | NO_DATA
    severity          STRING,    -- P1 | P2 | P3
    root_cause_hint   STRING,
    alert_message     STRING,    -- notification-ready payload (NULL when PASS)
    checked_at        TIMESTAMP
);

-- 1.2  monitor_sla_config — catalog of monitored tables
DROP TABLE IF EXISTS `my-project.analytics.monitor_sla_config`;
CREATE TABLE `my-project.analytics.monitor_sla_config` (
    table_name         STRING NOT NULL,
    pipeline_group     STRING,
    cadence            STRING,    -- 'daily' | 'weekly' | 'every 8h' | ...
    sla_warn_hours     INT64,
    sla_fail_hours     INT64,
    producer_type      STRING,    -- 'scheduled_query' | 'tableau_prep' | 'manual'
    producer_ref       STRING,    -- SQ name / Prep flow id (informational)
    deep_check_enabled BOOL,      -- enable row_count + amount checksum
    amount_column      STRING,    -- column to SUM for checksum (NULL if N/A)
    updated_column     STRING,    -- column with last update timestamp
    owner_email        STRING,
    notes              STRING
);

-- 1.3  Seed monitor_sla_config (example catalog — replace with your own tables)
INSERT INTO `my-project.analytics.monitor_sla_config`
(table_name, pipeline_group, cadence, sla_warn_hours, sla_fail_hours,
 producer_type, producer_ref, deep_check_enabled, amount_column, updated_column, owner_email, notes)
VALUES
  ('dim_customer',            'dimensions',   'every wed,sun 12:30', 96, 168, 'scheduled_query', 'sq_dim_customer',           TRUE, NULL,           NULL,              NULL, 'freshness from run_ended_at'),
  ('dim_product',             'dimensions',   'every day 08:10',     24,  48, 'scheduled_query', 'sq_dim_product',            TRUE, NULL,           NULL,              NULL, 'freshness from run_ended_at'),
  ('raw_billings_source_a',   'billings',     'every 8 hours',       12,  24, 'scheduled_query', 'sq_raw_billings_source_a',  TRUE, 'total_amount', 'extract_date',    NULL, 'every 8 hours'),
  ('stg_billings_source_a',   'billings',     'every 8 hours',       12,  24, 'scheduled_query', 'sq_stg_billings_source_a',  TRUE, 'total_amount', 'stg_update_date', NULL, 'every 8 hours'),
  ('stg_billings_source_b',   'billings',     'every day 11:30',     24,  48, 'scheduled_query', 'sq_stg_billings_source_b',  TRUE, 'total_amount', 'stg_update_date', NULL, 'every day 11:30'),
  ('stg_billings_source_c',   'billings',     'daily',               24,  48, 'tableau_prep',    'flow_source_c',             TRUE, 'total_amount', 'stg_update_date', NULL, 'Prep daily 10:50'),
  ('stg_costs',               'costs',        'every sat 21:00',    168, 336, 'scheduled_query', 'sq_stg_costs',              TRUE, NULL,           NULL,              NULL, 'freshness from run_ended_at'),
  ('stg_orders',              'orders',       'every day 08:30',     24,  48, 'scheduled_query', 'sq_stg_orders',             TRUE, NULL,           NULL,              NULL, 'freshness from run_ended_at'),
  ('stg_forecast',            'forecast',     'every 24 hours',      24,  48, 'scheduled_query', 'sq_stg_forecast',           TRUE, NULL,           NULL,              NULL, 'freshness from run_ended_at'),
  ('stn_billings',            'normalized',   'every 8 hours',       12,  24, 'scheduled_query', 'sq_stn_billings',           TRUE, 'total_amount', 'stn_update_date', NULL, 'every 8 hours');
