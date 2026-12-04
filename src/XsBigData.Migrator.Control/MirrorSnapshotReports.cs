using Npgsql;

namespace XsBigData.Migrator.Control;

public sealed class MirrorSnapshotReports(ControlDatabase database)
{
    public async Task<string?> GetAsync(Guid batchId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT jsonb_build_object(
                'batchId', s.batch_id, 'requestId', p.request_id, 'sourceEpoch', s.source_epoch,
                'operation', s.operation, 'sourceDatabase', s.source_database, 'sourceTable', s.source_table,
                'sourceSignature', s.source_signature, 'targetOid', s.target_oid, 'targetDependencies', s.target_dependencies,
                'firstId', s.first_id, 'lastId', s.last_id, 'checkpoint', c.checkpoint_after, 'digest', c.digest,
                'scanned', c.scanned_rows, 'inserted', c.inserted_rows, 'updated', c.updated_rows, 'deleted', s.deleted_rows,
                'unchanged', c.unchanged_rows, 'quarantined', c.quarantined_rows, 'publishedAt', s.published_at,
                'segments', COALESCE((SELECT jsonb_agg(jsonb_build_object(
                    'key', t.segment_key, 'sourceRows', t.source_rows, 'sourceDigest', t.source_digest,
                    'beforeRows', t.before_rows, 'beforeDigest', t.before_digest,
                    'afterRows', t.after_rows, 'afterDigest', t.after_digest,
                    'matched', t.source_rows = t.after_rows AND t.source_digest = t.after_digest)
                    ORDER BY t.segment_key COLLATE "C") FROM control.mirror_snapshot_segment t
                    WHERE t.batch_id = s.batch_id), '[]'::jsonb)
            )::text FROM control.mirror_snapshot s
            JOIN control.batch_plan p ON p.batch_id = s.batch_id
            JOIN control.batch_commit c ON c.batch_id = s.batch_id
            WHERE s.batch_id = $1
            """, conn);
        cmd.Parameters.AddWithValue(batchId);
        return await cmd.ExecuteScalarAsync(ct) as string;
    }
}
