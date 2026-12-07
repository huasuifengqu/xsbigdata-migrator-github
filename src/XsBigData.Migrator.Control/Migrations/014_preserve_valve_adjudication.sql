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
    v_updated integer;
    v_active_filter text;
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

    v_active_filter := CASE WHEN control.valve_control_logs_has('superseded_at')
        THEN ' AND superseded_at IS NULL' ELSE '' END;
    IF control.valve_control_logs_has('dispatch_hold_reason') THEN
        EXECUTE format(
            'UPDATE public.control_logs SET execute_result = %L, executed_at = %L, '
            'dispatch_hold_reason = NULL WHERE id = %s AND legacy_log_id = %s AND executed_at IS NULL%s',
            p_result, v_executed_wall, v_intent.control_log_id, p_legacy_log_id, v_active_filter);
    ELSE
        EXECUTE format(
            'UPDATE public.control_logs SET execute_result = %L, executed_at = %L '
            'WHERE id = %s AND legacy_log_id = %s AND executed_at IS NULL%s',
            p_result, v_executed_wall, v_intent.control_log_id, p_legacy_log_id, v_active_filter);
    END IF;

    GET DIAGNOSTICS v_updated = ROW_COUNT;
    IF v_updated = 0 THEN
        -- Record that Relay received an outcome; preserve the published command and device state.
        RETURN 'recorded-only';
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
    IF v_intent.legacy_log_id IS NOT NULL THEN
        IF v_intent.legacy_log_id <> p_legacy_log_id THEN
            RAISE EXCEPTION 'valve-legacy-log-changed:%', v_intent.legacy_log_id USING ERRCODE = 'P0001';
        END IF;
        -- The log is already recorded. A repeated dispatch cannot reopen a confirmed intent.
        RETURN false;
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
