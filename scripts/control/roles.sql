-- S1-03 控制面数据库角色(以迁移/超级用户身份执行一次;生产由 DBA 审核后执行)
-- 角色均为 NOLOGIN,实际连接账号通过 GRANT <role> TO <login> 绑定。
-- 权限边界:Web/CLI 提交与取消;Worker 领取、写私有 staging 与经函数提交;查询角色只读。

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_migrate') THEN
        CREATE ROLE migrator_migrate NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_web') THEN
        CREATE ROLE migrator_web NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_cli') THEN
        CREATE ROLE migrator_cli NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_worker') THEN
        CREATE ROLE migrator_worker NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_relay') THEN
        CREATE ROLE migrator_relay NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_query') THEN
        CREATE ROLE migrator_query NOLOGIN;
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS legacy_mirror;
GRANT USAGE, CREATE ON SCHEMA staging TO migrator_worker;
GRANT USAGE, CREATE ON SCHEMA legacy_mirror TO migrator_worker;

GRANT USAGE ON SCHEMA control TO migrator_web, migrator_cli, migrator_worker, migrator_relay, migrator_query;
GRANT USAGE ON SCHEMA legacy_mirror TO migrator_web, migrator_query;
GRANT USAGE ON SCHEMA public TO migrator_worker, migrator_query;

-- 迁移角色:结构变更
GRANT USAGE, CREATE ON SCHEMA control TO migrator_migrate;
GRANT ALL ON ALL TABLES IN SCHEMA control TO migrator_migrate;
GRANT ALL ON ALL SEQUENCES IN SCHEMA control TO migrator_migrate;

-- 查询角色:只读
GRANT SELECT ON ALL TABLES IN SCHEMA control TO migrator_query;
GRANT SELECT ON ALL TABLES IN SCHEMA legacy_mirror TO migrator_query;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO migrator_query;

-- Web/CLI:提交、取消、查询、审计
GRANT SELECT ON ALL TABLES IN SCHEMA control TO migrator_web;
GRANT INSERT, UPDATE ON control.app_user TO migrator_web;
GRANT INSERT ON control.audit_log TO migrator_web;
GRANT USAGE ON SEQUENCE control.audit_log_audit_id_seq TO migrator_web;
GRANT UPDATE (active_revision_id, enabled, interval_seconds, mode, source_table, note, selected) ON control.job TO migrator_web;
GRANT INSERT ON control.job_revision TO migrator_web;
GRANT INSERT, UPDATE ON control.schedule_pointer TO migrator_web;

DO $$
BEGIN
    IF to_regclass('legacy_mirror.etl_sync_runs') IS NOT NULL THEN
        GRANT SELECT ON legacy_mirror.etl_sync_runs TO migrator_web;
    END IF;
END $$;
GRANT INSERT ON control.request TO migrator_web;
GRANT UPDATE (status, cancel_requested_at, finished_at, last_error) ON control.request TO migrator_web;
GRANT INSERT ON control.resource TO migrator_web;
GRANT INSERT ON control.request_resource TO migrator_web;

-- CLI:查询用 migrator_query；配置、提交和取消用 migrator_cli。
GRANT SELECT ON control.job, control.job_revision, control.schedule_pointer, control.request,
    control.request_resource, control.resource, control.attempt, control.batch_plan, control.batch_commit TO migrator_cli;
GRANT INSERT ON control.job, control.job_revision, control.schedule_pointer, control.request,
    control.resource, control.request_resource, control.audit_log TO migrator_cli;
GRANT UPDATE (selected, active_revision_id, enabled, interval_seconds, mode, source_table, note) ON control.job TO migrator_cli;
GRANT UPDATE ON control.schedule_pointer TO migrator_cli;
GRANT UPDATE (status, cancel_requested_at, finished_at, last_error) ON control.request TO migrator_cli;
GRANT USAGE ON SEQUENCE control.audit_log_audit_id_seq TO migrator_cli;

-- Worker:领取/续租/终态、私有 staging、目标数据写;检查点与批次只能经函数改
GRANT SELECT ON ALL TABLES IN SCHEMA control TO migrator_worker;
GRANT INSERT, UPDATE ON control.attempt TO migrator_worker;
GRANT INSERT, UPDATE ON control.request TO migrator_worker;
GRANT UPDATE ON control.schedule_pointer TO migrator_worker;
GRANT INSERT ON control.request_resource TO migrator_worker;
GRANT INSERT ON control.batch_plan TO migrator_worker;
GRANT INSERT ON control.history_scan TO migrator_worker;
GRANT INSERT ON control.census_input, control.census_input_table, control.census_input_row,
    control.import_publication_step TO migrator_worker;
GRANT DELETE ON control.census_input_row TO migrator_worker;
GRANT INSERT, UPDATE ON control.mirror_cdc_state TO migrator_worker;
GRANT INSERT ON control.mirror_cdc_target, control.mirror_cdc_commit, control.mirror_cdc_bad_row, control.mirror_cdc_window TO migrator_worker;
GRANT INSERT ON control.mirror_snapshot_input, control.mirror_snapshot, control.mirror_snapshot_segment, control.mirror_snapshot_bad_row TO migrator_worker;
GRANT INSERT, UPDATE ON control.resource TO migrator_worker;
GRANT INSERT, UPDATE ON control.worker_instance TO migrator_worker;
GRANT INSERT ON control.audit_log TO migrator_worker;
GRANT INSERT ON control.job_health_incident TO migrator_worker;
GRANT UPDATE (reason, resolved_at, recovery_alert_id) ON control.job_health_incident TO migrator_worker;
REVOKE INSERT, UPDATE, DELETE ON control.checkpoint FROM migrator_worker;
REVOKE INSERT, UPDATE, DELETE ON control.batch_commit FROM migrator_worker;
GRANT EXECUTE ON FUNCTION control.begin_batch(uuid, uuid) TO migrator_worker;
GRANT EXECUTE ON FUNCTION control.finish_batch(uuid, uuid, bigint, bigint, bigint, bigint, bigint, bigint, text) TO migrator_worker;

-- Relay(S2-08/S4-02):心跳、兼容版本校验、阀门派发意图与回执。
GRANT SELECT ON control.schema_migration TO migrator_relay;
GRANT SELECT ON control.worker_instance TO migrator_relay;
GRANT INSERT, UPDATE ON control.worker_instance TO migrator_relay;
GRANT SELECT, INSERT ON control.valve_dispatch_intent TO migrator_relay;
GRANT UPDATE (state, send_token, token_consumed_at, legacy_log_id, sent_at, confirmed_at,
              receipt_seen_at, hold_reason, attempts, last_error, updated_at)
    ON control.valve_dispatch_intent TO migrator_relay;
GRANT USAGE ON SEQUENCE control.valve_dispatch_intent_intent_id_seq TO migrator_relay;
GRANT EXECUTE ON FUNCTION control.claim_valve_send(bigint),
    control.finish_valve_dispatch(bigint, uuid, bigint),
    control.hold_valve_intent(bigint, text),
    control.complete_valve_receipt(bigint, bigint, text, timestamptz),
    control.sweep_valve_timeouts(integer),
    control.valve_relay_stats() TO migrator_relay;
GRANT SELECT ON control.valve_dispatch_intent TO migrator_query, migrator_web, migrator_cli;
-- Relay 需要读写主系统命令表(仅这些列由函数与派发标记使用)
GRANT SELECT, UPDATE ON public.control_logs TO migrator_relay;
GRANT SELECT, UPDATE ON public.control_devices TO migrator_relay;

REVOKE SELECT ON control.app_user FROM migrator_worker, migrator_relay, migrator_query;

-- 目标数据写权限(仅明确列出的表;禁止写 alert/control 之外的主系统表)
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA legacy_mirror TO migrator_worker;
GRANT USAGE ON SEQUENCE legacy_mirror.sensor_conflict_evidence_id_seq, legacy_mirror.mirror_bad_rows_id_seq TO migrator_worker;
GRANT SELECT, INSERT, UPDATE ON sensors, sensor_readings TO migrator_worker;
GRANT INSERT ON alert_events TO migrator_worker;
GRANT SELECT (id, occurred_at), UPDATE (resolved_at) ON alert_events TO migrator_worker;

DO $$
DECLARE
    target text;
    identity_sequence text;
BEGIN
    FOREACH target IN ARRAY ARRAY[
        'bases', 'plots', 'device_classes', 'device_models', 'comm_devices', 'dvrs', 'sensors', 'control_devices', 'cameras',
        'census_plant_categories', 'census_plant_items', 'census_geographies', 'census_entities', 'census_annual_stats',
        'census_industrial_areas', 'census_variety_surveys', 'census_land_proportions', 'census_output_rankings']
    LOOP
        IF to_regclass(format('public.%I', target)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE ON TABLE public.%I TO migrator_worker', target);
            identity_sequence := pg_get_serial_sequence(format('public.%I', target), 'id');
            IF identity_sequence IS NOT NULL THEN
                EXECUTE format('GRANT USAGE ON SEQUENCE %s TO migrator_worker', identity_sequence);
            END IF;
        END IF;
    END LOOP;
END $$;

-- 后续新建表沿用同一口径
ALTER DEFAULT PRIVILEGES IN SCHEMA control GRANT SELECT ON TABLES TO migrator_query;
ALTER DEFAULT PRIVILEGES IN SCHEMA legacy_mirror GRANT SELECT ON TABLES TO migrator_query;
