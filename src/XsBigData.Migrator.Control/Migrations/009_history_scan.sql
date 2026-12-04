CREATE TABLE control.history_scan (
    request_id uuid NOT NULL REFERENCES control.request(request_id),
    step_no integer NOT NULL CHECK (step_no IN (2, 3)),
    scan_start bigint NOT NULL,
    scan_upper bigint NOT NULL,
    scan_page_size integer NOT NULL CHECK (scan_page_size > 0),
    PRIMARY KEY (request_id, step_no)
);

CREATE INDEX ix_quarantine_pending_key ON legacy_mirror.quarantine_readings (legacy_table, legacy_id)
    WHERE status = 'pending' AND reason = 'unmapped-device';
