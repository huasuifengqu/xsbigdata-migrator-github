using Npgsql;
using NpgsqlTypes;

namespace XsBigData.Migrator.Control;

public sealed class MirrorCdcReports(ControlDatabase database)
{
    public async Task<string> GetAsync(string? jobKey, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT COALESCE(jsonb_agg(jsonb_build_object(
                'jobKey', j.job_key, 'tables', string_to_array(j.source_table, ','),
                'sourceEpoch', s.source_epoch, 'policy', COALESCE(s.policy, 'pending'),
                'enabled', j.enabled, 'intervalSeconds', j.interval_seconds, 'reason', s.reason,
                'sourceUuid', s.source_uuid, 'file', s.log_file, 'position', s.log_position,
                'observedFile', s.observed_file, 'observedPosition', s.observed_position,
                'remainingBytes', s.remaining_bytes, 'sourceCommittedAt', s.source_committed_at,
                'lastAppliedAt', s.last_applied_at, 'checkedAt', s.checked_at,
                'lastAppliedAgeSeconds', trunc(extract(epoch FROM clock_timestamp() - s.last_applied_at))
            ) ORDER BY j.job_key), '[]'::jsonb)::text
            FROM control.job j LEFT JOIN control.mirror_cdc_state s ON s.job_id = j.job_id
            WHERE j.kind = 'mirror-cdc' AND ($1::text IS NULL OR j.job_key = $1)
            """, conn);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)jobKey ?? DBNull.Value);
        return (string)(await cmd.ExecuteScalarAsync(ct))!;
    }
}
