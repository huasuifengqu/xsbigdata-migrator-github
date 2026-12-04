-- S4-02 阀门派发意图、唯一发送资格与回执恢复(PG 控制库)
-- 设计要点:
--   * 意图在写老库之前持久化,冻结来源映射、命令序号与载荷指纹;
--   * 发送资格一次性:token_consumed_at 一旦置位,任何 Relay 实例都不能再发第二次;
--   * 幂等路径依赖老库唯一收件表 xs_valve_receipt(memo 主键)与旧控制日志同事务;
--   * 保守路径在外部写前消费资格,结果不明时只能转待核对并挂起设备;
--   * 对主系统 control_logs 新列(dispatching_at / dispatch_hold_reason)采用能力检测,
--     新 Relay 可搭配 N-1 主系统运行(S1-01 的三种组合之一)。

CREATE TABLE IF NOT EXISTS control.valve_dispatch_intent (
    intent_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    control_log_id    bigint NOT NULL UNIQUE,
    device_id         integer NOT NULL,
    legacy_device_id  bigint,
    device_name       text,
    command_seq       bigint NOT NULL,
    act_order         text NOT NULL,
    act_param         text,
    act_type          text NOT NULL,
    creator_id        integer,
    payload_hash      text NOT NULL,
    memo              text NOT NULL UNIQUE,
    mode              text NOT NULL CHECK (mode IN ('idempotent', 'conservative')),
    state             text NOT NULL DEFAULT 'intent'
                      CHECK (state IN ('intent', 'sending', 'sent', 'unverified', 'confirmed', 'failed')),
    send_token        uuid,
    token_consumed_at timestamptz,
    legacy_log_id     bigint,
    sent_at           timestamptz,
    confirmed_at      timestamptz,
    receipt_seen_at   timestamptz,
    hold_reason       text,
    attempts          integer NOT NULL DEFAULT 0,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_valve_intent_state ON control.valve_dispatch_intent (state, intent_id);
CREATE INDEX IF NOT EXISTS ix_valve_intent_device ON control.valve_dispatch_intent (device_id, command_seq DESC);

-- 发送资格唯一:同一意图至多一个 token(逻辑上 token 只写一次,索引兜底)
CREATE UNIQUE INDEX IF NOT EXISTS ux_valve_intent_token
    ON control.valve_dispatch_intent (send_token) WHERE send_token IS NOT NULL;

-- 意图一旦存在即不可改冻结字段(载荷/映射/序号/模式)
CREATE OR REPLACE FUNCTION control.valve_intent_freeze()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.control_log_id <> OLD.control_log_id
       OR NEW.device_id <> OLD.device_id
       OR NEW.legacy_device_id IS DISTINCT FROM OLD.legacy_device_id
       OR NEW.command_seq <> OLD.command_seq
       OR NEW.payload_hash <> OLD.payload_hash
       OR NEW.memo <> OLD.memo
       OR NEW.mode <> OLD.mode THEN
        RAISE EXCEPTION 'valve-intent-frozen-field' USING ERRCODE = 'P0001';
    END IF;
    NEW.updated_at := now();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_valve_intent_freeze ON control.valve_dispatch_intent;
CREATE TRIGGER trg_valve_intent_freeze
    BEFORE UPDATE ON control.valve_dispatch_intent
    FOR EACH ROW EXECUTE FUNCTION control.valve_intent_freeze();

-- 主系统新列能力检测(N-1 主系统没有这些列)
CREATE OR REPLACE FUNCTION control.valve_control_logs_has(p_column text)
RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'control_logs' AND column_name = p_column
    );
$$;

-- 领取发送资格(一次性):返回 token;已被消费或状态不符返回 NULL。
CREATE OR REPLACE FUNCTION control.claim_valve_send(p_intent_id bigint)
RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_token uuid;
    v_log   bigint;
BEGIN
    UPDATE control.valve_dispatch_intent
    SET state = 'sending',
        send_token = gen_random_uuid(),
        token_consumed_at = now(),
        attempts = attempts + 1,
        updated_at = now()
    WHERE intent_id = p_intent_id
      AND token_consumed_at IS NULL
      AND state = 'intent'
    RETURNING send_token, control_log_id INTO v_token, v_log;

    IF v_token IS NULL THEN
        RETURN NULL;
    END IF;

    -- 主系统可见的“派发中”标记(仅新主系统有该列)
    IF control.valve_control_logs_has('dispatching_at') THEN
        EXECUTE format(
            'UPDATE public.control_logs SET dispatching_at = (now() AT TIME ZONE ''Asia/Shanghai'') '
            'WHERE id = %s AND executed_at IS NULL', v_log);
    END IF;

    RETURN v_token;
END $$;

-- 老库写成功后的本地回写:仅 token 持有者可落账;同时写 control_logs 的 legacy_log_id/dispatched_at。
CREATE OR REPLACE FUNCTION control.finish_valve_dispatch(
    p_intent_id bigint, p_send_token uuid, p_legacy_log_id bigint)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_intent control.valve_dispatch_intent%ROWTYPE;
BEGIN
    SELECT * INTO v_intent FROM control.valve_dispatch_intent WHERE intent_id = p_intent_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'valve-intent-not-found' USING ERRCODE = 'P0002';
    END IF;
    IF v_intent.send_token IS DISTINCT FROM p_send_token THEN
        RAISE EXCEPTION 'valve-send-token-mismatch' USING ERRCODE = 'P0001';
    END IF;
    IF v_intent.legacy_log_id IS NOT NULL AND v_intent.legacy_log_id <> p_legacy_log_id THEN
        RAISE EXCEPTION 'valve-legacy-log-changed:%', v_intent.legacy_log_id USING ERRCODE = 'P0001';
    END IF;

    UPDATE control.valve_dispatch_intent
    SET state = 'sent',
        legacy_log_id = p_legacy_log_id,
        sent_at = COALESCE(sent_at, now()),
        hold_reason = NULL,
        last_error = NULL,
        updated_at = now()
    WHERE intent_id = p_intent_id;

    EXECUTE format(
        'UPDATE public.control_logs SET legacy_log_id = %s, '
        'dispatched_at = COALESCE(dispatched_at, (now() AT TIME ZONE ''Asia/Shanghai'')) '
        'WHERE id = %s AND executed_at IS NULL',
        p_legacy_log_id, v_intent.control_log_id);

    IF control.valve_control_logs_has('dispatching_at') THEN
        EXECUTE format('UPDATE public.control_logs SET dispatching_at = NULL WHERE id = %s', v_intent.control_log_id);
    END IF;

    RETURN true;
END $$;

-- 待核对:挂起设备并留原因;不改执行结论,不解除活动命令占用。
CREATE OR REPLACE FUNCTION control.hold_valve_intent(p_intent_id bigint, p_reason text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_intent control.valve_dispatch_intent%ROWTYPE;
BEGIN
    SELECT * INTO v_intent FROM control.valve_dispatch_intent WHERE intent_id = p_intent_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF v_intent.state = 'confirmed' THEN
        RETURN false;
    END IF;

    UPDATE control.valve_dispatch_intent
    SET state = 'unverified',
        hold_reason = COALESCE(NULLIF(p_reason, ''), hold_reason, '结果不明，待人工核对'),
        updated_at = now()
    WHERE intent_id = p_intent_id;

    IF control.valve_control_logs_has('dispatch_hold_reason') THEN
        EXECUTE format(
            'UPDATE public.control_logs SET dispatch_hold_reason = %L '
            'WHERE id = %s AND executed_at IS NULL AND dispatch_hold_reason IS NULL',
            COALESCE(NULLIF(p_reason, ''), '结果不明，待人工核对'), v_intent.control_log_id);
    END IF;

    RETURN true;
END $$;

-- 回执落账:执行结果与设备状态同事务条件更新;旧回执不得覆盖较新设备状态。
-- p_result: '1' 成功 / '7' 失败 / '9' 超时未知;只有 '1' 改 on_off。
CREATE OR REPLACE FUNCTION control.complete_valve_receipt(
    p_intent_id bigint, p_legacy_log_id bigint, p_result text, p_executed_at timestamptz)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_intent control.valve_dispatch_intent%ROWTYPE;
    v_executed timestamptz;
    v_executed_wall timestamp;
    v_latest bigint;
BEGIN
    SELECT * INTO v_intent FROM control.valve_dispatch_intent WHERE intent_id = p_intent_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'valve-intent-not-found' USING ERRCODE = 'P0002';
    END IF;
    IF v_intent.legacy_log_id IS NULL OR v_intent.legacy_log_id <> p_legacy_log_id THEN
        RAISE EXCEPTION 'valve-legacy-log-mismatch' USING ERRCODE = 'P0001';
    END IF;
    IF v_intent.state = 'confirmed' THEN
        RETURN 'confirmed';
    END IF;

    v_executed := COALESCE(p_executed_at, now());

    -- control_logs.executed_at 是北京墙钟(timestamp),显式换算,避免会话时区漂移
    v_executed_wall := (v_executed AT TIME ZONE 'Asia/Shanghai');

    EXECUTE format(
        'UPDATE control.valve_dispatch_intent SET state = ''confirmed'', confirmed_at = %L, '
        'receipt_seen_at = COALESCE(receipt_seen_at, now()), hold_reason = NULL, updated_at = now() '
        'WHERE intent_id = %s', v_executed, p_intent_id);

    IF control.valve_control_logs_has('dispatch_hold_reason') THEN
        EXECUTE format(
            'UPDATE public.control_logs SET execute_result = %L, executed_at = COALESCE(executed_at, %L), '
            'dispatch_hold_reason = NULL WHERE id = %s AND legacy_log_id = %s',
            p_result, v_executed_wall, v_intent.control_log_id, p_legacy_log_id);
    ELSE
        EXECUTE format(
            'UPDATE public.control_logs SET execute_result = %L, executed_at = COALESCE(executed_at, %L) '
            'WHERE id = %s AND legacy_log_id = %s',
            p_result, v_executed_wall, v_intent.control_log_id, p_legacy_log_id);
    END IF;

    -- 只有该设备最新一条已确认命令才能改设备开关态(旧回执不回滚新状态)
    SELECT max(control_log_id) INTO v_latest
    FROM control.valve_dispatch_intent
    WHERE device_id = v_intent.device_id AND state = 'confirmed';

    IF p_result = '1' AND v_intent.control_log_id = v_latest THEN
        UPDATE public.control_devices
        SET on_off = CASE
                WHEN v_intent.act_order = 'AC-OPEN' THEN TRUE
                WHEN v_intent.act_order = 'AC-CLOSE' THEN FALSE
                ELSE on_off
            END
        WHERE id = v_intent.device_id;
    END IF;

    RETURN 'confirmed';
END $$;

-- 超时收敛:派发中/已派发超过窗口 → 待核对。
-- 幂等路径的 sending 不在此收敛(可按同一 memo 安全重试),由调用方按尝试次数收敛。
CREATE OR REPLACE FUNCTION control.sweep_valve_timeouts(p_timeout_seconds integer)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = control, public, pg_temp
AS $$
DECLARE
    v_row  control.valve_dispatch_intent%ROWTYPE;
    v_count integer := 0;
    v_reason text;
BEGIN
    FOR v_row IN
        SELECT * FROM control.valve_dispatch_intent
        WHERE state IN ('sending', 'sent')
          AND COALESCE(token_consumed_at, created_at) < now() - make_interval(secs => p_timeout_seconds)
          AND (state = 'sent' OR mode = 'conservative')
        ORDER BY intent_id
        LIMIT 200
        FOR UPDATE SKIP LOCKED
    LOOP
        v_reason := CASE
            WHEN v_row.state = 'sending' THEN '已消费发送资格但未确认落库，需核对老库是否接单'
            ELSE '已派发但超过回执窗口未取到执行结果，需核对老库回执'
        END;

        UPDATE control.valve_dispatch_intent
        SET state = 'unverified', hold_reason = v_reason, updated_at = now()
        WHERE intent_id = v_row.intent_id;

        IF control.valve_control_logs_has('dispatch_hold_reason') THEN
            EXECUTE format(
                'UPDATE public.control_logs SET dispatch_hold_reason = %L '
                'WHERE id = %s AND executed_at IS NULL AND dispatch_hold_reason IS NULL',
                v_reason, v_row.control_log_id);
        END IF;

        v_count := v_count + 1;
    END LOOP;

    RETURN v_count;
END $$;

-- 观测:待核对数、最老命令、回执延迟(Relay 指标每轮拉取)
CREATE OR REPLACE FUNCTION control.valve_relay_stats()
RETURNS TABLE (
    pending_count     bigint,
    unverified_count  bigint,
    confirmed_count   bigint,
    failed_count      bigint,
    oldest_seconds    double precision,
    receipt_latency_avg double precision
)
LANGUAGE sql STABLE
AS $$
    SELECT
        count(*) FILTER (WHERE state IN ('intent', 'sending', 'sent')),
        count(*) FILTER (WHERE state = 'unverified'),
        count(*) FILTER (WHERE state = 'confirmed'),
        count(*) FILTER (WHERE state = 'failed'),
        COALESCE(EXTRACT(EPOCH FROM now() - min(created_at) FILTER (WHERE state <> 'confirmed')), 0)::double precision,
        COALESCE(AVG(EXTRACT(EPOCH FROM confirmed_at - sent_at)) FILTER (WHERE state = 'confirmed' AND sent_at IS NOT NULL), 0)::double precision
    FROM control.valve_dispatch_intent;
$$;
