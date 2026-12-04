using System.Text.Json;
using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>作业定义(S1-04 导入或 CLI/Web 修改时写入新 revision)。</summary>
public sealed record JobDefinition(
    string JobKey,
    string Kind,
    bool Enabled,
    int IntervalSeconds,
    string Mode,
    string? SourceTable,
    string? Note,
    DateTimeOffset? NextDueAt = null,
    bool Selected = true);

/// <summary>作业与检查点的读取/种子(S1-03/S1-04 共用)。</summary>
public sealed class ControlStore(ControlDatabase database)
{
    public async Task<JobSnapshot?> GetActiveJobAsync(
        string jobKey, NpgsqlConnection conn, NpgsqlTransaction? tx, CancellationToken ct)
    {
        var cmd = tx is null ? new NpgsqlCommand(null, conn) : new NpgsqlCommand(null, conn, tx);
        await using (cmd)
        {
            cmd.CommandText = """
                SELECT j.job_id, j.job_key, j.kind, j.enabled, j.interval_seconds, j.mode,
                       j.source_table, j.note, r.revision_id, r.source_epoch
                FROM control.job j
                JOIN control.job_revision r ON r.revision_id = j.active_revision_id
                WHERE j.job_key = $1
                """;
            cmd.Parameters.AddWithValue(jobKey);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return null;
            }

            return new JobSnapshot(
                reader.GetGuid(0), reader.GetString(1), reader.GetString(2), reader.GetBoolean(3),
                reader.GetInt32(4), reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.GetGuid(8), reader.GetInt32(9), reader.IsDBNull(7) ? null : reader.GetString(7));
        }
    }

    public async Task<JobSnapshot?> GetActiveJobAsync(string jobKey, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        return await GetActiveJobAsync(jobKey, conn, null, ct);
    }

    /// <summary>幂等建作业:不存在则建 job + revision 1 + 调度指针;返回 job_id。</summary>
    public async Task<Guid> EnsureJobAsync(JobDefinition def, string createdBy, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var jobId = await EnsureJobAsync(def, createdBy, conn, tx, ct);
        await tx.CommitAsync(ct);
        return jobId;
    }

    public async Task<Guid> EnsureJobAsync(
        JobDefinition def, string createdBy, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        Guid jobId;
        await using (var insert = new NpgsqlCommand("""
            INSERT INTO control.job (job_id, job_key, kind, enabled, interval_seconds, mode, source_table, note, selected)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (job_key) DO NOTHING
            """, conn, tx))
        {
            jobId = RequestId.New();
            insert.Parameters.AddWithValue(jobId);
            insert.Parameters.AddWithValue(def.JobKey);
            insert.Parameters.AddWithValue(def.Kind);
            insert.Parameters.AddWithValue(def.Enabled);
            insert.Parameters.AddWithValue(def.IntervalSeconds);
            insert.Parameters.AddWithValue(def.Mode);
            insert.Parameters.AddWithValue((object?)def.SourceTable ?? DBNull.Value);
            insert.Parameters.AddWithValue((object?)def.Note ?? DBNull.Value);
            insert.Parameters.AddWithValue(def.Selected);
            await insert.ExecuteNonQueryAsync(ct);
        }

        Guid? activeRevision = null;
        await using (var read = new NpgsqlCommand(
                         "SELECT job_id, active_revision_id FROM control.job WHERE job_key = $1 FOR UPDATE", conn, tx))
        {
            read.Parameters.AddWithValue(def.JobKey);
            await using var reader = await read.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.Unavailable, $"作业写入后不可见:{def.JobKey}");
            }

            jobId = reader.GetGuid(0);
            activeRevision = reader.IsDBNull(1) ? null : reader.GetGuid(1);
        }

        if (activeRevision is not null)
        {
            return jobId;
        }

        var revisionId = RequestId.New();
        await using (var revision = new NpgsqlCommand("""
            INSERT INTO control.job_revision
                (revision_id, job_id, revision_no, source_epoch, enabled, interval_seconds, mode, source_table, config, created_by)
            VALUES ($1, $2, 1, 1, $3, $4, $5, $6, $7::jsonb, $8)
            """, conn, tx))
        {
            var config = JsonSerializer.Serialize(new
            {
                mode = def.Mode,
                sourceTable = def.SourceTable,
                intervalSeconds = def.IntervalSeconds,
                enabled = def.Enabled,
            }, ControlContract.Json);
            revision.Parameters.AddWithValue(revisionId);
            revision.Parameters.AddWithValue(jobId);
            revision.Parameters.AddWithValue(def.Enabled);
            revision.Parameters.AddWithValue(def.IntervalSeconds);
            revision.Parameters.AddWithValue(def.Mode);
            revision.Parameters.AddWithValue((object?)def.SourceTable ?? DBNull.Value);
            revision.Parameters.AddWithValue(config);
            revision.Parameters.AddWithValue(createdBy);
            await revision.ExecuteNonQueryAsync(ct);
        }

        await using (var pointer = new NpgsqlCommand("""
            INSERT INTO control.schedule_pointer (job_id, revision_id, next_due_at)
            VALUES ($1, $2, $3)
            ON CONFLICT (job_id) DO NOTHING
            """, conn, tx))
        {
            pointer.Parameters.AddWithValue(jobId);
            pointer.Parameters.AddWithValue(revisionId);
            pointer.Parameters.AddWithValue(def.NextDueAt ?? DateTimeOffset.UtcNow);
            await pointer.ExecuteNonQueryAsync(ct);
        }

        await using (var activate = new NpgsqlCommand(
                         "UPDATE control.job SET active_revision_id = $2 WHERE job_id = $1", conn, tx))
        {
            activate.Parameters.AddWithValue(jobId);
            activate.Parameters.AddWithValue(revisionId);
            await activate.ExecuteNonQueryAsync(ct);
        }

        return jobId;
    }

    public async Task<long> GetCheckpointAsync(string checkpointKey, NpgsqlConnection conn, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key = $1", conn);
        cmd.Parameters.AddWithValue(checkpointKey);
        return await cmd.ExecuteScalarAsync(ct) is long value ? value : 0L;
    }

    /// <summary>作业的检查点键/数据段/投影(阶段 1:镜像一表一段;传感器活表一段)。</summary>
    public static (string Key, string Segment, string Projection) CheckpointOf(JobSnapshot job) => job.Kind switch
    {
        "mirror" when job.SourceEpoch > 1 => ($"mirror/{job.JobId:D}/epoch/{job.SourceEpoch}/default", "default", "default"),
        "mirror" => ($"mirror/{job.SourceTable ?? job.JobKey}/default", "default", "default"),
        "sensor-pipeline" => ("$sensorReadings/live/default", "live", "default"),
        "history" => ($"{job.JobKey}/default", "history", "default"),
        _ => ($"{job.JobKey}/default", "default", "default"),
    };
}
