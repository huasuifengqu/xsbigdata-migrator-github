-- S1-04 旧运行登记:导入时不冒充新尝试,先登记为 legacy-running,
-- 待确认旧写入方退出后再由 confirm 命令标为 interrupted。

CREATE TABLE IF NOT EXISTS control.legacy_run (
    legacy_run_id      bigint PRIMARY KEY,
    job_id             uuid NOT NULL REFERENCES control.job(job_id),
    job_key            text NOT NULL,
    status             text NOT NULL CHECK (status IN ('legacy-running', 'interrupted', 'succeeded', 'failed')),
    started_at         timestamptz,
    finished_at        timestamptz,
    watermark_before   bigint,
    watermark_after    bigint,
    source_max_id      bigint,
    imported_at        timestamptz NOT NULL DEFAULT now(),
    confirmed_stopped_at timestamptz
);

CREATE INDEX IF NOT EXISTS ix_legacy_run_status ON control.legacy_run (status, started_at);
