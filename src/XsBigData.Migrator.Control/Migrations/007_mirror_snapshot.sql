CREATE TABLE IF NOT EXISTS legacy_mirror.mirror_bad_rows (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_table text NOT NULL, source_pk text, failed_column text,
    reason text NOT NULL, raw_values jsonb, batched_at timestamp NOT NULL DEFAULT now());
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS source_epoch integer NOT NULL DEFAULT 1;
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS bad_row_key text;
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS issue_version text NOT NULL DEFAULT 'mirror-normalize-v1';
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS occurrence_count integer NOT NULL DEFAULT 1;
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS first_seen_at timestamp NOT NULL DEFAULT now();
ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS last_seen_at timestamp NOT NULL DEFAULT now();
CREATE UNIQUE INDEX IF NOT EXISTS ux_mirror_bad_rows_key
    ON legacy_mirror.mirror_bad_rows(bad_row_key) WHERE bad_row_key IS NOT NULL;

CREATE TABLE control.mirror_snapshot_input (
    request_id uuid PRIMARY KEY REFERENCES control.request(request_id),
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    source_database text NOT NULL,
    source_table text NOT NULL,
    source_signature jsonb NOT NULL
);

CREATE TABLE control.mirror_snapshot (
    batch_id uuid PRIMARY KEY REFERENCES control.batch_plan(batch_id),
    job_id uuid NOT NULL REFERENCES control.job(job_id),
    source_epoch integer NOT NULL CHECK (source_epoch > 0),
    operation text NOT NULL CHECK (operation IN ('snapshot', 'reconcile')),
    source_database text NOT NULL,
    source_table text NOT NULL,
    source_signature jsonb NOT NULL,
    target_oid oid NOT NULL,
    target_dependencies jsonb NOT NULL,
    first_id bigint,
    last_id bigint,
    deleted_rows bigint NOT NULL CHECK (deleted_rows >= 0),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((operation = 'snapshot' AND first_id IS NULL AND last_id IS NULL)
        OR (operation = 'reconcile' AND first_id IS NOT NULL AND last_id IS NOT NULL AND first_id <= last_id))
);
CREATE INDEX ix_mirror_snapshot_latest ON control.mirror_snapshot (job_id, published_at DESC, batch_id DESC);

CREATE TABLE control.mirror_snapshot_segment (
    batch_id uuid NOT NULL REFERENCES control.mirror_snapshot(batch_id),
    segment_key text NOT NULL,
    source_rows bigint NOT NULL CHECK (source_rows >= 0),
    source_digest text NOT NULL,
    before_rows bigint NOT NULL CHECK (before_rows >= 0),
    before_digest text NOT NULL,
    after_rows bigint NOT NULL CHECK (after_rows >= 0),
    after_digest text NOT NULL,
    PRIMARY KEY (batch_id, segment_key)
);

CREATE TABLE control.mirror_snapshot_bad_row (
    batch_id uuid NOT NULL REFERENCES control.mirror_snapshot(batch_id),
    bad_row_id bigint NOT NULL REFERENCES legacy_mirror.mirror_bad_rows(id),
    observations integer NOT NULL CHECK (observations > 0),
    raw_values jsonb NOT NULL,
    PRIMARY KEY (batch_id, bad_row_id)
);


CREATE FUNCTION control.mirror_canonical_jsonb(value jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT CASE jsonb_typeof(value)
        WHEN 'number' THEN to_jsonb(trim_scale((value #>> '{}')::numeric))
        WHEN 'object' THEN COALESCE((
            SELECT jsonb_object_agg(key, control.mirror_canonical_jsonb(v)) FROM jsonb_each(value) AS j(key, v)
        ), '{}'::jsonb)
        WHEN 'array' THEN COALESCE((
            SELECT jsonb_agg(control.mirror_canonical_jsonb(v) ORDER BY i)
            FROM jsonb_array_elements(value) WITH ORDINALITY AS j(v, i)
        ), '[]'::jsonb)
        ELSE value
    END
$$;
