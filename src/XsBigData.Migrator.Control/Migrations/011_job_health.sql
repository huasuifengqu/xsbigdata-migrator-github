CREATE INDEX ix_request_health_recent ON control.request (job_id, created_at DESC, request_id DESC);
CREATE INDEX ix_request_health_finished ON control.request (job_id, finished_at DESC, request_id DESC)
    WHERE finished_at IS NOT NULL;

CREATE TABLE control.job_health_incident (
    incident_id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES control.job(job_id),
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    opened_at timestamptz NOT NULL,
    opened_reason text NOT NULL,
    reason text NOT NULL,
    alert_id bigint NOT NULL,
    alert_occurred_at timestamp NOT NULL,
    resolved_at timestamptz,
    recovery_alert_id bigint
);

CREATE UNIQUE INDEX ux_job_health_active ON control.job_health_incident (job_id) WHERE resolved_at IS NULL;
