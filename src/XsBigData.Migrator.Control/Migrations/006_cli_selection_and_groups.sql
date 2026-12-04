ALTER TABLE control.job ADD COLUMN selected boolean NOT NULL DEFAULT true;
UPDATE control.job SET selected = false WHERE job_key IN ('$history/front', '$history/copy2');

-- A group is a request used for tracking. Only its ordered children are claimable.
ALTER TABLE control.request ADD COLUMN group_position integer;
ALTER TABLE control.request ADD CONSTRAINT ck_request_group_position CHECK (
    group_position IS NULL
    OR (group_position = 0 AND parent_request_id IS NULL)
    OR (group_position > 0 AND parent_request_id IS NOT NULL)
);
CREATE UNIQUE INDEX ux_request_group_position ON control.request (parent_request_id, group_position)
    WHERE group_position > 0;

CREATE FUNCTION control.cancel_later_cli_requests() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF pg_trigger_depth() = 1 THEN
        UPDATE control.request
        SET status = 'canceled', cancel_requested_at = clock_timestamp(), finished_at = clock_timestamp(),
            last_error = '前置作业未成功'
        WHERE parent_request_id = NEW.parent_request_id AND group_position > NEW.group_position AND status = 'queued';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_request_cli_fail_fast
    AFTER UPDATE OF status ON control.request
    FOR EACH ROW WHEN (NEW.group_position > 0 AND OLD.status IS DISTINCT FROM NEW.status
        AND NEW.status IN ('failed', 'canceled'))
    EXECUTE FUNCTION control.cancel_later_cli_requests();
