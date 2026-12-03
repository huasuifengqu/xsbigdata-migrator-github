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
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_worker') THEN
        CREATE ROLE migrator_worker NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_query') THEN
        CREATE ROLE migrator_query NOLOGIN;
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS staging;
GRANT USAGE, CREATE ON SCHEMA staging TO migrator_worker;

GRANT USAGE ON SCHEMA control TO migrator_web, migrator_worker, migrator_query;
GRANT USAGE ON SCHEMA legacy_mirror TO migrator_worker, migrator_query;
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
GRANT INSERT ON control.request TO migrator_web;
GRANT UPDATE (status, cancel_requested_at, finished_at, last_error) ON control.request TO migrator_web;
GRANT INSERT ON control.resource TO migrator_web;
GRANT INSERT ON control.request_resource TO migrator_web;

-- Worker:领取/续租/终态、私有 staging、目标数据写;检查点与批次只能经函数改
GRANT SELECT ON ALL TABLES IN SCHEMA control TO migrator_worker;
GRANT INSERT, UPDATE ON control.attempt TO migrator_worker;
GRANT INSERT, UPDATE ON control.request TO migrator_worker;
GRANT UPDATE ON control.schedule_pointer TO migrator_worker;
GRANT INSERT ON control.request_resource TO migrator_worker;
GRANT INSERT ON control.batch_plan TO migrator_worker;
GRANT INSERT, UPDATE ON control.resource TO migrator_worker;
GRANT INSERT, UPDATE ON control.worker_instance TO migrator_worker;
GRANT INSERT ON control.audit_log TO migrator_worker;
REVOKE INSERT, UPDATE, DELETE ON control.checkpoint FROM migrator_worker;
REVOKE INSERT, UPDATE, DELETE ON control.batch_commit FROM migrator_worker;
GRANT EXECUTE ON FUNCTION control.begin_batch(uuid, uuid) TO migrator_worker;
GRANT EXECUTE ON FUNCTION control.finish_batch(uuid, uuid, bigint, bigint, bigint, bigint, bigint, bigint, text) TO migrator_worker;

-- 目标数据写权限(仅明确列出的表;禁止写 alert/control 之外的主系统表)
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA legacy_mirror TO migrator_worker;
GRANT USAGE ON SEQUENCE legacy_mirror.sensor_conflict_evidence_id_seq TO migrator_worker;
GRANT SELECT, INSERT, UPDATE ON sensors, sensor_readings TO migrator_worker;
GRANT INSERT ON alert_events TO migrator_worker;

-- 后续新建表沿用同一口径
ALTER DEFAULT PRIVILEGES IN SCHEMA control GRANT SELECT ON TABLES TO migrator_query;
ALTER DEFAULT PRIVILEGES IN SCHEMA legacy_mirror GRANT SELECT ON TABLES TO migrator_query;
