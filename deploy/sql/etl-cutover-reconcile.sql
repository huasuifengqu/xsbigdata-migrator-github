-- Read-only ledger comparison for one planned job. psql -v job_key='mirror/example' -f etl-cutover-reconcile.sql
\set ON_ERROR_STOP on
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT j.job_key, r.revision_no, r.source_epoch, r.mode, c.segment, c.projection,
       c.cursor_value AS control_watermark, s.last_id AS legacy_watermark
FROM control.job j
JOIN control.job_revision r ON r.revision_id=j.active_revision_id
LEFT JOIN control.checkpoint c ON c.job_id=j.job_id AND c.source_epoch=r.source_epoch
LEFT JOIN legacy_mirror.etl_sync_state s ON s.job_key=j.job_key
WHERE j.job_key=:'job_key'
ORDER BY c.segment,c.projection;

SELECT q.request_id,q.status,q.trigger_source,q.parent_request_id,q.group_position,
       a.attempt_no,a.status AS attempt_status,p.batch_id,c.scanned_rows,c.inserted_rows,c.updated_rows,
       c.unchanged_rows,c.quarantined_rows,c.checkpoint_after
FROM control.request q JOIN control.job j USING(job_id)
LEFT JOIN control.attempt a ON a.request_id=q.request_id
LEFT JOIN control.batch_commit c ON c.attempt_id=a.attempt_id
LEFT JOIN control.batch_plan p ON p.batch_id=c.batch_id
WHERE j.job_key=:'job_key'
ORDER BY q.created_at,q.request_id,a.attempt_no,p.step_no,p.seq_no;

SELECT r.id AS legacy_run_id, r.status, r.watermark_before, r.watermark_after,
       r.inserted_rows,r.quarantined_rows,c.status AS imported_status
FROM legacy_mirror.etl_sync_runs r
LEFT JOIN control.legacy_run c ON c.legacy_run_id=r.id AND c.job_key=r.job_key
WHERE r.job_key=:'job_key' ORDER BY r.id;

SELECT j.job_key,c.source_epoch,c.policy,c.log_file,c.log_position,c.remaining_bytes
FROM control.mirror_cdc_state c JOIN control.job j USING (job_id) WHERE j.job_key=:'job_key';

SELECT j.job_key,s.batch_id,s.operation,s.source_epoch,s.published_at
FROM control.mirror_snapshot s JOIN control.job j USING (job_id) WHERE j.job_key=:'job_key'
ORDER BY s.published_at,s.batch_id;
COMMIT;
