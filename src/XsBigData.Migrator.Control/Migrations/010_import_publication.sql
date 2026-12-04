CREATE TABLE control.census_input (
    request_id uuid PRIMARY KEY REFERENCES control.request(request_id),
    generation_id uuid NOT NULL UNIQUE,
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    source_database text NOT NULL,
    mapping_version text NOT NULL,
    frozen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE control.census_input_table (
    request_id uuid NOT NULL REFERENCES control.census_input(request_id),
    source_table text NOT NULL,
    source_signature jsonb NOT NULL,
    columns jsonb NOT NULL,
    row_count bigint NOT NULL CHECK (row_count >= 0),
    input_digest text NOT NULL CHECK (length(input_digest) = 64),
    PRIMARY KEY (request_id, source_table)
);

CREATE TABLE control.census_input_row (
    request_id uuid NOT NULL,
    source_table text NOT NULL,
    ordinal bigint NOT NULL CHECK (ordinal > 0),
    payload jsonb NOT NULL,
    PRIMARY KEY (request_id, source_table, ordinal),
    FOREIGN KEY (request_id, source_table) REFERENCES control.census_input_table(request_id, source_table)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE control.import_publication_step (
    batch_id uuid NOT NULL REFERENCES control.batch_plan(batch_id),
    ordinal integer NOT NULL CHECK (ordinal > 0),
    step_name text NOT NULL,
    target_table text NOT NULL,
    input_generation uuid NOT NULL,
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    mapping_version text NOT NULL,
    rows bigint NOT NULL CHECK (rows >= 0),
    output_digest text NOT NULL CHECK (length(output_digest) = 64),
    diagnostics jsonb NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (batch_id, ordinal)
);
