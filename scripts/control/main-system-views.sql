-- Apply after the control schema, as a database administrator. A physical legacy
-- table with either name causes CREATE OR REPLACE VIEW to abort the transaction.
BEGIN;
SET LOCAL ROLE migrator_migrate;
CREATE OR REPLACE VIEW legacy_mirror.etl_sync_runs AS
WITH batches AS (
    SELECT a.request_id, sum(c.scanned_rows)::bigint AS scanned,
           sum(c.inserted_rows)::bigint AS inserted, sum(c.unchanged_rows)::bigint AS skipped,
           sum(c.quarantined_rows)::bigint AS quarantined,
           (array_agg(c.checkpoint_after ORDER BY c.committed_at DESC))[1] AS checkpoint_after,
           (array_agg(c.source_max ORDER BY c.committed_at DESC))[1] AS source_max
    FROM control.attempt a JOIN control.batch_commit c USING (attempt_id)
    GROUP BY a.request_id
)
SELECT (hashtextextended(r.request_id::text, 0) & 9007199254740991) AS id,
       j.job_key::text, r.started_at AT TIME ZONE 'Asia/Shanghai' AS started_at,
       r.finished_at AT TIME ZONE 'Asia/Shanghai' AS finished_at,
       CASE WHEN r.status='succeeded' THEN 'success'
            WHEN r.finished_at IS NULL THEN 'running' ELSE 'failed' END AS status,
       r.scan_upper AS source_max_id_before, b.source_max AS source_max_id_after,
       r.scan_start AS watermark_before, b.checkpoint_after AS watermark_after,
       b.scanned AS read_rows, b.inserted AS inserted_rows, b.skipped AS skipped_rows,
       b.quarantined AS quarantined_rows,
       CASE WHEN r.finished_at IS NOT NULL AND r.status<>'succeeded'
            THEN '请在迁移系统查看请求 ' || r.request_id::text END AS error
FROM control.request r JOIN control.job j USING (job_id)
LEFT JOIN batches b USING (request_id)
WHERE r.started_at IS NOT NULL;

CREATE OR REPLACE VIEW legacy_mirror.etl_sync_state AS
WITH ranked AS (
    SELECT s.*, row_number() OVER w AS rn,
           count(*) FILTER (WHERE status='success') OVER w AS successes
    FROM legacy_mirror.etl_sync_runs s
    WINDOW w AS (PARTITION BY job_key ORDER BY started_at DESC,id DESC)
), totals AS (
    SELECT job_key, sum(inserted_rows)::bigint AS inserted,
           max(finished_at) FILTER (WHERE status='success') AS last_success_at,
           count(*) FILTER (WHERE status='failed' AND successes=0)::int AS failures,
           (array_agg(error ORDER BY started_at DESC) FILTER (WHERE status='failed' AND successes=0))[1] AS last_error,
           (array_agg(watermark_after ORDER BY started_at DESC) FILTER (WHERE watermark_after IS NOT NULL))[1] AS cursor_id,
           (array_agg(source_max_id_after ORDER BY started_at DESC) FILTER (WHERE source_max_id_after IS NOT NULL))[1] AS source_id
    FROM ranked GROUP BY job_key
)
SELECT j.job_key::text, coalesce(t.cursor_id,0)::bigint AS last_id, r.started_at AS last_run_at,
       r.finished_at-r.started_at AS last_duration, coalesce(t.inserted,0)::bigint AS total_rows,
       CASE WHEN r.status='running' THEN '运行中' WHEN j.enabled THEN '已启用' ELSE '手动作业' END AS note,
       t.last_success_at, t.last_error, coalesce(t.failures,0) AS consecutive_failures,
       t.source_id AS last_source_max_id,
       CASE WHEN t.source_id>t.cursor_id THEN r.started_at END AS lag_since
FROM control.job j LEFT JOIN ranked r ON r.job_key=j.job_key AND r.rn=1
LEFT JOIN totals t ON t.job_key=j.job_key;
REVOKE ALL ON legacy_mirror.etl_sync_runs, legacy_mirror.etl_sync_state FROM PUBLIC;
GRANT SELECT ON legacy_mirror.etl_sync_runs, legacy_mirror.etl_sync_state TO xsbigdata_app;
RESET ROLE;
SET LOCAL ROLE xsbigdata_app;
SELECT count(*) FROM legacy_mirror.etl_sync_state;
SELECT count(*) FROM legacy_mirror.etl_sync_runs;
COMMIT;
