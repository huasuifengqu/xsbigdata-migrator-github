ALTER TABLE control.job DROP CONSTRAINT job_kind_check;
ALTER TABLE control.job ADD CONSTRAINT job_kind_check CHECK (kind IN
    ('mirror', 'mirror-cdc', 'sensor-pipeline', 'history', 'map', 'seed-catalog', 'replay-quarantine', 'census'));

CREATE TABLE control.mirror_cdc_state (
    job_id uuid PRIMARY KEY REFERENCES control.job(job_id),
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    policy text NOT NULL CHECK (policy IN ('cdc', 'snapshot-fallback', 'paused')),
    source_uuid text,
    source_database text,
    source_tables jsonb NOT NULL DEFAULT '{}'::jsonb,
    log_file text,
    log_position bigint,
    file_signature text,
    boundary_start bigint,
    boundary_signature text,
    observed_file text,
    observed_position bigint,
    remaining_bytes bigint,
    source_committed_at timestamptz,
    last_applied_at timestamptz,
    reason text,
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((boundary_start IS NULL) = (boundary_signature IS NULL)),
    CHECK (policy <> 'cdc' OR (source_uuid IS NOT NULL AND log_file IS NOT NULL
        AND log_position >= 4 AND file_signature IS NOT NULL))
);

CREATE TABLE control.mirror_cdc_target (
    target_key text PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES control.job(job_id)
);

CREATE TABLE control.mirror_cdc_commit (
    batch_id uuid PRIMARY KEY REFERENCES control.batch_plan(batch_id),
    job_id uuid NOT NULL REFERENCES control.job(job_id),
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    operation text NOT NULL CHECK (operation IN ('baseline', 'transaction', 'boundary', 'snapshot-fallback')),
    source_uuid text,
    log_file text,
    log_position bigint,
    transaction_id text,
    counts jsonb NOT NULL,
    table_results jsonb NOT NULL,
    UNIQUE (job_id, source_epoch, source_uuid, log_file, log_position)
);

CREATE TABLE control.mirror_cdc_bad_row (
    batch_id uuid NOT NULL REFERENCES control.batch_plan(batch_id),
    bad_row_id bigint NOT NULL REFERENCES legacy_mirror.mirror_bad_rows(id),
    observations integer NOT NULL CHECK (observations > 0),
    raw_values jsonb NOT NULL,
    PRIMARY KEY (batch_id, bad_row_id)
);

CREATE TABLE control.mirror_cdc_window (
    request_id uuid PRIMARY KEY REFERENCES control.request(request_id),
    source_uuid text NOT NULL,
    log_file text NOT NULL,
    log_position bigint NOT NULL CHECK (log_position >= 4)
);
