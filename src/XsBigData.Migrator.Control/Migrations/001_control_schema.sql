-- S1-03 控制面基础模型(PG 18,同一目标数据库中的独立 control schema)
-- 约定:新控制时间一律 timestamptz(不接受北京墙钟 timestamp);枚举以 CHECK 约束固化。

CREATE SCHEMA IF NOT EXISTS control;

-- 身份与审计 -----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.app_user (
    user_id            uuid PRIMARY KEY,
    username           text NOT NULL UNIQUE,
    display_name       text NOT NULL DEFAULT '',
    password_hash      text NOT NULL,
    role               text NOT NULL CHECK (role IN ('viewer', 'operator')),
    failed_login_count integer NOT NULL DEFAULT 0,
    lockout_until      timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now()
);
-- 与 SQLite 旧库同口径:全库至多一个 operator
CREATE UNIQUE INDEX IF NOT EXISTS ux_app_user_single_operator
    ON control.app_user ((true)) WHERE role = 'operator';

CREATE TABLE IF NOT EXISTS control.audit_log (
    audit_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id         uuid,
    action          text NOT NULL,
    detail          text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- 旧 SQLite 审计主键,用于重复导入去重
    legacy_audit_id uuid UNIQUE
);

-- 作业与不可变版本 -----------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.job (
    job_id             uuid PRIMARY KEY,
    job_key            text NOT NULL UNIQUE,
    kind               text NOT NULL CHECK (kind IN
        ('mirror', 'sensor-pipeline', 'history', 'map', 'seed-catalog', 'replay-quarantine', 'census')),
    enabled            boolean NOT NULL,
    interval_seconds   integer NOT NULL CHECK (interval_seconds > 0),
    mode               text NOT NULL DEFAULT 'auto',
    source_table       text,
    note               text,
    active_revision_id uuid,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS control.job_revision (
    revision_id      uuid PRIMARY KEY,
    job_id           uuid NOT NULL REFERENCES control.job(job_id) ON DELETE CASCADE,
    revision_no      integer NOT NULL CHECK (revision_no > 0),
    source_epoch     integer NOT NULL CHECK (source_epoch > 0),
    enabled          boolean NOT NULL,
    interval_seconds integer NOT NULL CHECK (interval_seconds > 0),
    mode             text NOT NULL,
    source_table     text,
    config           jsonb NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text NOT NULL,
    UNIQUE (job_id, revision_no)
);

CREATE TABLE IF NOT EXISTS control.schedule_pointer (
    job_id            uuid PRIMARY KEY REFERENCES control.job(job_id) ON DELETE CASCADE,
    revision_id       uuid NOT NULL REFERENCES control.job_revision(revision_id),
    next_due_at       timestamptz NOT NULL,
    last_window_start timestamptz,
    last_window_end   timestamptz,
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- 请求 / 尝试 / 资源 ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.request (
    request_id             uuid PRIMARY KEY,
    job_id                 uuid NOT NULL REFERENCES control.job(job_id),
    revision_id            uuid NOT NULL REFERENCES control.job_revision(revision_id),
    trigger_source         text NOT NULL CHECK (trigger_source IN ('web', 'cli', 'api', 'schedule')),
    caller_id              text,
    idempotency_key        text,
    parameter_fingerprint  text NOT NULL,
    params                 jsonb NOT NULL DEFAULT '{}'::jsonb,
    parent_request_id      uuid REFERENCES control.request(request_id),
    status                 text NOT NULL CHECK (status IN
        ('queued', 'running', 'succeeded', 'failed', 'canceled', 'cancel-requested')),
    priority               integer NOT NULL DEFAULT 0,
    scheduled_window_start timestamptz,
    scheduled_window_end   timestamptz,
    next_eligible_at       timestamptz,
    cancel_requested_at    timestamptz,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    started_at             timestamptz,
    finished_at            timestamptz,
    last_error             text,
    CHECK (trigger_source <> 'schedule'
           OR (scheduled_window_start IS NOT NULL AND scheduled_window_end IS NOT NULL)),
    CHECK (trigger_source = 'schedule' OR idempotency_key IS NOT NULL)
);
-- 人工/CLI/API 幂等:同调用方同键只能有一个请求
CREATE UNIQUE INDEX IF NOT EXISTS ux_request_manual_idempotency
    ON control.request (caller_id, idempotency_key) WHERE trigger_source <> 'schedule';
-- 同一作业最多一条待执行的定时请求(新的到期窗口合并进它)
CREATE UNIQUE INDEX IF NOT EXISTS ux_request_scheduled_pending
    ON control.request (job_id) WHERE trigger_source = 'schedule' AND status = 'queued';
CREATE INDEX IF NOT EXISTS ix_request_claim
    ON control.request (priority DESC, created_at, request_id) WHERE status = 'queued';

CREATE TABLE IF NOT EXISTS control.resource (
    resource_key     text PRIMARY KEY,
    display_name     text NOT NULL,
    owner_attempt_id uuid,
    generation       bigint NOT NULL DEFAULT 0,
    lease_until      timestamptz,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS control.request_resource (
    request_id   uuid NOT NULL REFERENCES control.request(request_id) ON DELETE CASCADE,
    resource_key text NOT NULL REFERENCES control.resource(resource_key),
    seq          integer NOT NULL,
    PRIMARY KEY (request_id, resource_key)
);

CREATE TABLE IF NOT EXISTS control.attempt (
    attempt_id       uuid PRIMARY KEY,
    request_id       uuid NOT NULL REFERENCES control.request(request_id) ON DELETE CASCADE,
    attempt_no       integer NOT NULL CHECK (attempt_no > 0),
    worker_instance  text NOT NULL,
    status           text NOT NULL CHECK (status IN
        ('running', 'succeeded', 'failed', 'interrupted', 'canceled', 'legacy-running')),
    started_at       timestamptz NOT NULL DEFAULT now(),
    lease_until      timestamptz,
    heartbeat_at     timestamptz,
    finished_at      timestamptz,
    last_error       text,
    legacy_run_id    bigint UNIQUE,
    UNIQUE (request_id, attempt_no)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_attempt_running
    ON control.attempt (request_id) WHERE status = 'running';

ALTER TABLE control.resource
    DROP CONSTRAINT IF EXISTS fk_resource_owner_attempt;
ALTER TABLE control.resource
    ADD CONSTRAINT fk_resource_owner_attempt
    FOREIGN KEY (owner_attempt_id) REFERENCES control.attempt(attempt_id) ON DELETE SET NULL;

-- 检查点 / 批次 --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.checkpoint (
    checkpoint_key text PRIMARY KEY,
    job_id         uuid NOT NULL REFERENCES control.job(job_id),
    source_epoch   integer NOT NULL,
    segment        text NOT NULL,
    projection     text NOT NULL,
    cursor_value   bigint NOT NULL DEFAULT 0,
    -- 源端观测到的最后时间(导入时保留北京时间换算结果);updated_at 为控制面自身触达时间
    source_updated_at timestamptz,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (job_id, source_epoch, segment, projection)
);

CREATE TABLE IF NOT EXISTS control.batch_plan (
    batch_id             uuid PRIMARY KEY,
    request_id           uuid NOT NULL REFERENCES control.request(request_id),
    attempt_id           uuid NOT NULL REFERENCES control.attempt(attempt_id),
    step_no              integer NOT NULL,
    seq_no               integer NOT NULL,
    source_epoch         integer NOT NULL,
    checkpoint_key       text NOT NULL,
    segment              text NOT NULL DEFAULT 'default',
    projection           text NOT NULL DEFAULT 'default',
    input_from           bigint NOT NULL,
    input_to             bigint NOT NULL,
    conversion_version   text NOT NULL,
    resource_generations jsonb NOT NULL,
    created_at           timestamptz NOT NULL DEFAULT now(),
    UNIQUE (request_id, step_no, seq_no),
    CHECK (input_to >= input_from)
);

CREATE TABLE IF NOT EXISTS control.batch_commit (
    batch_id             uuid PRIMARY KEY REFERENCES control.batch_plan(batch_id),
    attempt_id           uuid NOT NULL REFERENCES control.attempt(attempt_id),
    resource_generations jsonb NOT NULL,
    scanned_rows         bigint NOT NULL,
    inserted_rows        bigint NOT NULL,
    updated_rows         bigint NOT NULL,
    unchanged_rows       bigint NOT NULL,
    quarantined_rows     bigint NOT NULL,
    checkpoint_after     bigint NOT NULL,
    source_max           bigint,
    digest               text,
    committed_at         timestamptz NOT NULL DEFAULT now(),
    -- 逐批分类等式:扫描数 = 新增 + 实际更新 + 重复/无变化 + 隔离
    CHECK (scanned_rows = inserted_rows + updated_rows + unchanged_rows + quarantined_rows)
);

-- 运行观测 -------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.worker_instance (
    instance_id  text PRIMARY KEY,
    kind         text NOT NULL,
    started_at   timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now(),
    metadata     jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS control.legacy_import_conflict (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind       text NOT NULL,
    identity   text NOT NULL,
    detail     jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, identity)
);

-- 不可变记录与 updated_at 维护 ----------------------------------------------
CREATE OR REPLACE FUNCTION control.reject_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable-record:%', TG_TABLE_NAME USING ERRCODE = 'P0001';
END $$;

DROP TRIGGER IF EXISTS trg_job_revision_immutable ON control.job_revision;
CREATE TRIGGER trg_job_revision_immutable
    BEFORE UPDATE OR DELETE ON control.job_revision
    FOR EACH ROW EXECUTE FUNCTION control.reject_mutation();

DROP TRIGGER IF EXISTS trg_batch_plan_immutable ON control.batch_plan;
CREATE TRIGGER trg_batch_plan_immutable
    BEFORE UPDATE OR DELETE ON control.batch_plan
    FOR EACH ROW EXECUTE FUNCTION control.reject_mutation();

DROP TRIGGER IF EXISTS trg_batch_commit_immutable ON control.batch_commit;
CREATE TRIGGER trg_batch_commit_immutable
    BEFORE UPDATE OR DELETE ON control.batch_commit
    FOR EACH ROW EXECUTE FUNCTION control.reject_mutation();

CREATE OR REPLACE FUNCTION control.touch_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_job_touch ON control.job;
CREATE TRIGGER trg_job_touch BEFORE UPDATE ON control.job
    FOR EACH ROW EXECUTE FUNCTION control.touch_updated_at();
DROP TRIGGER IF EXISTS trg_request_touch ON control.request;
CREATE TRIGGER trg_request_touch BEFORE UPDATE ON control.request
    FOR EACH ROW EXECUTE FUNCTION control.touch_updated_at();
DROP TRIGGER IF EXISTS trg_resource_touch ON control.resource;
CREATE TRIGGER trg_resource_touch BEFORE UPDATE ON control.resource
    FOR EACH ROW EXECUTE FUNCTION control.touch_updated_at();
DROP TRIGGER IF EXISTS trg_checkpoint_touch ON control.checkpoint;
CREATE TRIGGER trg_checkpoint_touch BEFORE UPDATE ON control.checkpoint
    FOR EACH ROW EXECUTE FUNCTION control.touch_updated_at();
