-- Request-wide scan bounds and a checkpoint independent of the page cursor.
ALTER TABLE control.request
    ADD COLUMN scan_start bigint,
    ADD COLUMN scan_upper bigint,
    ADD COLUMN scan_page_size integer CHECK (scan_page_size > 0);

ALTER TABLE control.batch_plan ADD COLUMN checkpoint_before bigint;

CREATE OR REPLACE FUNCTION control.begin_batch(p_batch_id uuid, p_attempt_id uuid)
RETURNS TABLE (
    already_committed    boolean,
    checkpoint_before    bigint,
    input_from           bigint,
    input_to             bigint,
    resource_generations jsonb
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_plan    control.batch_plan%ROWTYPE;
    v_attempt control.attempt%ROWTYPE;
    v_request control.request%ROWTYPE;
    v_cursor  bigint;
    v_key     text;
    v_owner   uuid;
    v_before bigint;
    v_committed boolean;
BEGIN
    SELECT * INTO v_plan FROM control.batch_plan WHERE batch_id = p_batch_id FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'batch-plan-not-found' USING ERRCODE = 'P0002'; END IF;

    SELECT * INTO v_attempt FROM control.attempt WHERE attempt_id = p_attempt_id FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'attempt-not-found' USING ERRCODE = 'P0002'; END IF;
    -- 计划由创建它的尝试登记;接管后的新尝试可复用同一计划(冻结的是边界/世代,不是尝试)
    IF v_plan.request_id <> v_attempt.request_id THEN
        RAISE EXCEPTION 'attempt-plan-mismatch' USING ERRCODE = 'P0001';
    END IF;
    IF v_attempt.status <> 'running' THEN
        RAISE EXCEPTION 'attempt-not-running:%', v_attempt.status USING ERRCODE = 'P0001';
    END IF;
    IF v_attempt.lease_until IS NULL OR v_attempt.lease_until <= now() THEN
        RAISE EXCEPTION 'lease-expired' USING ERRCODE = 'P0001';
    END IF;

    SELECT * INTO v_request FROM control.request WHERE request_id = v_plan.request_id FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'request-not-found' USING ERRCODE = 'P0002'; END IF;
    IF v_request.status <> 'running' THEN
        RAISE EXCEPTION 'request-not-running:%', v_request.status USING ERRCODE = 'P0001';
    END IF;
    IF v_request.cancel_requested_at IS NOT NULL THEN
        RAISE EXCEPTION 'request-cancel-requested' USING ERRCODE = 'P0001';
    END IF;

    -- 固定顺序:按资源键排序加锁,避免多资源任务互相死锁。
    -- 计划中的键集合固定;代次以"当前持有者"为准(接管后新尝试的代次已递增)。
    FOR v_key IN
        SELECT key FROM jsonb_object_keys(v_plan.resource_generations) AS key ORDER BY key
    LOOP
        SELECT owner_attempt_id INTO v_owner
        FROM control.resource WHERE resource_key = v_key FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'resource-missing:%', v_key USING ERRCODE = 'P0002';
        END IF;
        IF v_owner IS DISTINCT FROM p_attempt_id THEN
            RAISE EXCEPTION 'resource-owner-mismatch:%', v_key USING ERRCODE = 'P0001';
        END IF;
    END LOOP;

    v_before := COALESCE(v_plan.checkpoint_before, v_plan.input_from);
    SELECT EXISTS (SELECT FROM control.batch_commit c WHERE c.batch_id = p_batch_id) INTO v_committed;
    SELECT cursor_value INTO v_cursor
    FROM control.checkpoint WHERE checkpoint_key = v_plan.checkpoint_key FOR UPDATE;
    v_cursor := COALESCE(v_cursor, 0);
    IF NOT v_committed AND v_cursor <> v_before THEN
        RAISE EXCEPTION 'checkpoint-mismatch:% expected % actual %',
            v_plan.checkpoint_key, v_before, v_cursor USING ERRCODE = 'P0001';
    END IF;

    RETURN QUERY SELECT v_committed, v_before, v_plan.input_from, v_plan.input_to, v_plan.resource_generations;
END $$;

CREATE OR REPLACE FUNCTION control.finish_batch(
    p_batch_id uuid,
    p_attempt_id uuid,
    p_scanned bigint,
    p_inserted bigint,
    p_updated bigint,
    p_unchanged bigint,
    p_quarantined bigint,
    p_source_max bigint DEFAULT NULL,
    p_digest text DEFAULT NULL)
RETURNS timestamptz
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_plan    control.batch_plan%ROWTYPE;
    v_committed timestamptz;
    v_checkpoint_after bigint;
BEGIN
    PERFORM control.begin_batch(p_batch_id, p_attempt_id);
    SELECT * INTO STRICT v_plan FROM control.batch_plan WHERE batch_id = p_batch_id;
    v_checkpoint_after := GREATEST(COALESCE(v_plan.checkpoint_before, v_plan.input_from), v_plan.input_to);

    IF p_scanned <> p_inserted + p_updated + p_unchanged + p_quarantined THEN
        RAISE EXCEPTION 'classification-mismatch: scanned % vs %+%+%+%',
            p_scanned, p_inserted, p_updated, p_unchanged, p_quarantined USING ERRCODE = 'P0001';
    END IF;

    -- 幂等:同 batch_id 已提交则直接返回原结果(客户端丢响应的恢复路径)
    SELECT committed_at INTO v_committed FROM control.batch_commit WHERE batch_id = p_batch_id;
    IF FOUND THEN
        RETURN v_committed;
    END IF;

    INSERT INTO control.batch_commit (
        batch_id, attempt_id, resource_generations,
        scanned_rows, inserted_rows, updated_rows, unchanged_rows, quarantined_rows,
        checkpoint_after, source_max, digest)
    VALUES (
        p_batch_id, p_attempt_id,
        (SELECT COALESCE(jsonb_object_agg(rr.resource_key, r.generation), '{}'::jsonb)
         FROM control.request_resource rr
         JOIN control.resource r ON r.resource_key = rr.resource_key
         WHERE rr.request_id = v_plan.request_id),
        p_scanned, p_inserted, p_updated, p_unchanged, p_quarantined,
        v_checkpoint_after, p_source_max, p_digest);

    INSERT INTO control.checkpoint (
        checkpoint_key, job_id, source_epoch, segment, projection, cursor_value, updated_at)
    SELECT v_plan.checkpoint_key, r.job_id, v_plan.source_epoch,
           v_plan.segment, v_plan.projection, v_checkpoint_after, now()
    FROM control.request r WHERE r.request_id = v_plan.request_id
    ON CONFLICT (checkpoint_key) DO UPDATE
        SET cursor_value = GREATEST(control.checkpoint.cursor_value, EXCLUDED.cursor_value),
            updated_at = now();

    RETURN now();
END $$;

CREATE SCHEMA IF NOT EXISTS legacy_mirror;
CREATE TABLE IF NOT EXISTS legacy_mirror.legacy_device_map (
    legacy_device_id bigint PRIMARY KEY,
    legacy_code text,
    sensor_id integer NOT NULL,
    source text NOT NULL DEFAULT 'auto',
    mapped_at timestamp NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS legacy_mirror.quarantine_readings (
    legacy_table text NOT NULL,
    legacy_id bigint NOT NULL,
    device_id bigint,
    device_code text,
    report_time timestamp,
    report_value text,
    reason text NOT NULL,
    batch_at timestamp NOT NULL DEFAULT now(),
    PRIMARY KEY (legacy_table, legacy_id)
);
ALTER TABLE legacy_mirror.quarantine_readings
    ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'pending',
    ADD COLUMN IF NOT EXISTS claimed_by text,
    ADD COLUMN IF NOT EXISTS claimed_at timestamp,
    ADD COLUMN IF NOT EXISTS handled_at timestamp,
    ADD COLUMN IF NOT EXISTS handle_note text;

CREATE INDEX IF NOT EXISTS ix_quarantine_status
    ON legacy_mirror.quarantine_readings(status, batch_at);

CREATE TABLE IF NOT EXISTS legacy_mirror.sensor_conflict_evidence (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sensor_id integer NOT NULL,
    recorded_at timestamp NOT NULL,
    existing_value double precision,
    incoming_value double precision,
    source_table text NOT NULL,
    legacy_id bigint NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_sensor_conflict_source
    ON legacy_mirror.sensor_conflict_evidence(sensor_id, recorded_at, source_table, legacy_id);
ALTER TABLE legacy_mirror.sensor_conflict_evidence
    DROP CONSTRAINT IF EXISTS sensor_conflict_evidence_sensor_id_recorded_at_legacy_id_key;
