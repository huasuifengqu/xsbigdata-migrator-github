using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Control;

public sealed record ImportReport(
    int UsersInserted,
    int AuditsInserted,
    int JobsCreated,
    int CheckpointsUpserted,
    int LegacyRunsImported,
    int Conflicts);

public sealed record LegacyImportConflict(long Id, string Kind, string Identity, string Detail, DateTimeOffset CreatedAt);

public sealed record ExportReport(
    int Users,
    int Jobs,
    int Checkpoints,
    int PendingRequests,
    string Json);

/// <summary>
/// S1-04 旧身份/配置/历史导入:按稳定 ID 幂等,可重复执行;北京时间墙钟逐字段显式转 timestamptz;
/// 旧版 running 先登记为 legacy-running;导出仅含摘要,不含密码哈希/凭据内容。
/// </summary>
public sealed class LegacyImportService(ControlDatabase database, ControlStore store)
{
    private static readonly TimeZoneInfo Beijing = ResolveBeijing();

    public async Task<IReadOnlyList<LegacyImportConflict>> ListConflictsAsync(
        int limit, long? beforeId = null, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT id, kind, identity, detail::text, created_at
            FROM control.legacy_import_conflict
            WHERE $1::bigint IS NULL OR id < $1
            ORDER BY id DESC LIMIT $2
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Bigint,
            Value = (object?)beforeId ?? DBNull.Value,
        });
        cmd.Parameters.AddWithValue(Math.Clamp(limit, 1, 100));
        var conflicts = new List<LegacyImportConflict>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            conflicts.Add(new LegacyImportConflict(row.GetInt64(0), row.GetString(1), row.GetString(2),
                row.GetString(3), row.GetFieldValue<DateTimeOffset>(4)));
        }

        return conflicts;
    }

    public Task<ImportReport> ImportAsync(
        string sqlitePath,
        IReadOnlyCollection<string>? knownLegacyTables = null,
        CancellationToken ct = default) =>
        ImportAsync(sqlitePath, knownLegacyTables, null, ct);

    public Task<ImportReport> ImportFrozenAsync(string sqlitePath, IReadOnlyCollection<string>? knownLegacyTables,
        CutoverFence fence, CancellationToken ct = default) =>
        ImportAsync(sqlitePath, knownLegacyTables, fence, ct);

    private async Task<ImportReport> ImportAsync(string sqlitePath, IReadOnlyCollection<string>? knownLegacyTables,
        CutoverFence? fence, CancellationToken ct)
    {
        var sqliteConnection = new SqliteConnectionStringBuilder
        {
            DataSource = sqlitePath, Mode = SqliteOpenMode.ReadOnly, Pooling = false,
        };
        var sqliteOptions = new DbContextOptionsBuilder<MigratorDbContext>()
            .UseSqlite(sqliteConnection.ConnectionString)
            .Options;
        await using var sqlite = new MigratorDbContext(sqliteOptions);
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (fence is not null)
        {
            await EtlCutoverService.VerifyFenceAsync(conn, tx, fence, ct);
            await using var check = new NpgsqlCommand("""
                SELECT EXISTS (SELECT FROM control.job) OR EXISTS (SELECT FROM control.app_user) OR
                       EXISTS (SELECT FROM control.audit_log) OR EXISTS (SELECT FROM control.request)
                """, conn, tx);
            if (await check.ExecuteScalarAsync(ct) is true)
            {
                throw new ControlException(XsBigData.Contracts.Control.ControlErrors.Conflict,
                    "冻结终导需要空白控制面；先前影子库与审计记录保留在独立副本");
            }
        }

        var usersInserted = 0;
        foreach (var user in await sqlite.Users.AsNoTracking().ToListAsync(ct))
        {
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO control.app_user
                    (user_id, username, display_name, password_hash, role, failed_login_count, lockout_until, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (user_id) DO NOTHING
                """, conn, tx);
            cmd.Parameters.AddWithValue(user.Id);
            cmd.Parameters.AddWithValue(user.Username);
            cmd.Parameters.AddWithValue(user.DisplayName ?? string.Empty);
            cmd.Parameters.AddWithValue(user.PasswordHash);
            cmd.Parameters.AddWithValue(user.Role);
            cmd.Parameters.AddWithValue(user.FailedLoginCount);
            cmd.Parameters.AddWithValue((object?)ToUtc(user.LockoutUntil) ?? DBNull.Value);
            cmd.Parameters.AddWithValue(ToUtc(user.CreatedAt) ?? DateTimeOffset.UnixEpoch);
            usersInserted += await cmd.ExecuteNonQueryAsync(ct);
        }

        var auditsInserted = 0;
        foreach (var audit in await sqlite.AuditLogs.AsNoTracking().ToListAsync(ct))
        {
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO control.audit_log (user_id, action, detail, created_at, legacy_audit_id)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (legacy_audit_id) DO NOTHING
                """, conn, tx);
            cmd.Parameters.AddWithValue((object?)audit.UserId ?? DBNull.Value);
            cmd.Parameters.AddWithValue(audit.Action);
            cmd.Parameters.AddWithValue((object?)audit.Detail ?? DBNull.Value);
            cmd.Parameters.AddWithValue(ToUtc(audit.CreatedAt) ?? DateTimeOffset.UnixEpoch);
            cmd.Parameters.AddWithValue(audit.Id);
            auditsInserted += await cmd.ExecuteNonQueryAsync(ct);
        }

        var jobsBefore = await CountAsync(conn, tx, "SELECT count(*) FROM control.job", ct);
        foreach (var job in await sqlite.SyncJobs.AsNoTracking().ToListAsync(ct))
        {
            await store.EnsureJobAsync(new JobDefinition(
                job.Key,
                job.Kind,
                job.Enabled,
                Math.Max(1, job.IntervalSeconds),
                job.Kind == "sensor-pipeline" ? "incremental" : string.IsNullOrWhiteSpace(job.Mode) ? "auto" : job.Mode,
                job.SourceTable,
                job.Note ?? "由 SQLite 作业库导入",
                job.UpdatedAt == default ? null : ToUtc(job.UpdatedAt)), "legacy-import", conn, tx, ct);

            if (knownLegacyTables is not null
                && job.Kind == "mirror"
                && job.SourceTable is { } source
                && !knownLegacyTables.Contains(source, StringComparer.OrdinalIgnoreCase))
            {
                await RecordConflictAsync(conn, tx, "missing-source", source,
                    new { jobKey = job.Key, reason = "作业引用的源表在已核对的老库表清单中不存在" }, ct);
            }
        }

        var jobsAfter = await CountAsync(conn, tx, "SELECT count(*) FROM control.job", ct);
        var checkpoints = await ImportCheckpointsAsync(conn, tx, ct);
        var legacyRuns = await ImportLegacyRunsAsync(conn, tx, ct);
        var conflicts = (int)await CountAsync(conn, tx, "SELECT count(*) FROM control.legacy_import_conflict", ct);

        await tx.CommitAsync(ct);
        return new ImportReport(usersInserted, auditsInserted, (int)(jobsAfter - jobsBefore), checkpoints, legacyRuns, conflicts);
    }

    /// <summary>确认旧写入方已退出:将已登记的 legacy-running 全部标为 interrupted。</summary>
    public async Task<int> ConfirmLegacyStoppedAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            UPDATE control.legacy_run
            SET status = 'interrupted', confirmed_stopped_at = now()
            WHERE status = 'legacy-running'
            """, conn);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>反向导出摘要(不含凭据内容),用于切换后新增配置/用户的交接。</summary>
    public async Task<ExportReport> ExportAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        var users = new List<object>();
        await using (var cmd = new NpgsqlCommand(
                         "SELECT user_id, username, display_name, role, lockout_until, created_at FROM control.app_user ORDER BY username", conn))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                users.Add(new
                {
                    userId = reader.GetGuid(0),
                    username = reader.GetString(1),
                    displayName = reader.GetString(2),
                    role = reader.GetString(3),
                    locked = !reader.IsDBNull(4),
                    createdAt = reader.GetFieldValue<DateTimeOffset>(5),
                });
            }
        }

        var jobs = new List<object>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT j.job_key, j.kind, j.enabled, j.interval_seconds, j.mode, j.source_table, r.revision_no, r.source_epoch
            FROM control.job j LEFT JOIN control.job_revision r ON r.revision_id = j.active_revision_id
            ORDER BY j.job_key
            """, conn))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                jobs.Add(new
                {
                    jobKey = reader.GetString(0),
                    kind = reader.GetString(1),
                    enabled = reader.GetBoolean(2),
                    intervalSeconds = reader.GetInt32(3),
                    mode = reader.GetString(4),
                    sourceTable = reader.IsDBNull(5) ? null : reader.GetString(5),
                    revisionNo = reader.IsDBNull(6) ? null : (int?)reader.GetInt32(6),
                    sourceEpoch = reader.IsDBNull(7) ? null : (int?)reader.GetInt32(7),
                });
            }
        }

        var checkpoints = new List<object>();
        await using (var cmd = new NpgsqlCommand(
                         "SELECT checkpoint_key, source_epoch, segment, projection, cursor_value, updated_at FROM control.checkpoint ORDER BY checkpoint_key", conn))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                checkpoints.Add(new
                {
                    checkpointKey = reader.GetString(0),
                    sourceEpoch = reader.GetInt32(1),
                    segment = reader.GetString(2),
                    projection = reader.GetString(3),
                    cursor = reader.GetInt64(4),
                    updatedAt = reader.GetFieldValue<DateTimeOffset>(5),
                });
            }
        }

        var pending = new List<object>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT request_id, job_id, status, trigger_source, caller_id, scheduled_window_start, scheduled_window_end, created_at, parent_request_id, group_position
            FROM control.request WHERE group_position IS DISTINCT FROM 0 AND status IN ('queued', 'running', 'cancel-requested')
            ORDER BY created_at
            """, conn))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                pending.Add(new
                {
                    requestId = reader.GetGuid(0),
                    jobId = reader.GetGuid(1),
                    status = reader.GetString(2),
                    triggerSource = reader.GetString(3),
                    callerId = reader.IsDBNull(4) ? null : reader.GetString(4),
                    windowStart = reader.IsDBNull(5) ? null : (DateTimeOffset?)reader.GetFieldValue<DateTimeOffset>(5),
                    windowEnd = reader.IsDBNull(6) ? null : (DateTimeOffset?)reader.GetFieldValue<DateTimeOffset>(6),
                    createdAt = reader.GetFieldValue<DateTimeOffset>(7),
                    parentRequestId = reader.IsDBNull(8) ? (Guid?)null : reader.GetGuid(8),
                    position = reader.IsDBNull(9) ? (int?)null : reader.GetInt32(9),
                });
            }
        }

        var json = JsonSerializer.Serialize(new { users, jobs, checkpoints, pendingRequests = pending },
            new JsonSerializerOptions(XsBigData.Contracts.Control.ControlContract.Json) { WriteIndented = true });
        return new ExportReport(users.Count, jobs.Count, checkpoints.Count, pending.Count, json);
    }

    private async Task<int> ImportCheckpointsAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        if (!await TableExistsAsync(conn, tx, "legacy_mirror.etl_sync_state", ct))
        {
            return 0;
        }

        var rows = new List<(string JobKey, long LastId, DateTime? LastRunAt)>();
        await using (var read = new NpgsqlCommand(
                         "SELECT job_key, last_id, last_run_at FROM legacy_mirror.etl_sync_state ORDER BY job_key", conn, tx))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetString(0), reader.GetInt64(1),
                    reader.IsDBNull(2) ? null : reader.GetDateTime(2)));
            }
        }

        var upserted = 0;
        foreach (var (jobKey, lastId, lastRunAt) in rows)
        {
            var (job, checkpointKey, segment, projection) = MapLegacyKey(jobKey);
            await store.EnsureJobAsync(job, "legacy-import", conn, tx, ct);
            var jobSnapshot = await store.GetActiveJobAsync(job.JobKey, conn, tx, ct);
            if (jobSnapshot is null)
            {
                continue;
            }

            await using var cmd = new NpgsqlCommand("""
                INSERT INTO control.checkpoint (checkpoint_key, job_id, source_epoch, segment, projection, cursor_value, source_updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (checkpoint_key) DO UPDATE SET
                    cursor_value = GREATEST(control.checkpoint.cursor_value, EXCLUDED.cursor_value),
                    source_updated_at = GREATEST(control.checkpoint.source_updated_at, EXCLUDED.source_updated_at)
                """, conn, tx);
            cmd.Parameters.AddWithValue(checkpointKey);
            cmd.Parameters.AddWithValue(jobSnapshot.JobId);
            cmd.Parameters.AddWithValue(1);
            cmd.Parameters.AddWithValue(segment);
            cmd.Parameters.AddWithValue(projection);
            cmd.Parameters.AddWithValue(lastId);
            cmd.Parameters.AddWithValue(ToUtc(lastRunAt) ?? DateTimeOffset.UnixEpoch);
            await cmd.ExecuteNonQueryAsync(ct);
            upserted++;
        }

        return upserted;
    }

    private async Task<int> ImportLegacyRunsAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        if (!await TableExistsAsync(conn, tx, "legacy_mirror.etl_sync_runs", ct))
        {
            return 0;
        }

        var rows = new List<(long Id, string JobKey, DateTime StartedAt, long? Before, long? After, long? SourceMax)>();
        await using (var read = new NpgsqlCommand("""
            SELECT id, job_key, started_at, watermark_before, watermark_after, source_max_id_after
            FROM legacy_mirror.etl_sync_runs WHERE status = 'running' ORDER BY id
            """, conn, tx))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetInt64(0), reader.GetString(1), reader.GetDateTime(2),
                    reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    reader.IsDBNull(5) ? null : reader.GetInt64(5)));
            }
        }

        var imported = 0;
        foreach (var row in rows)
        {
            var (job, _, _, _) = MapLegacyKey(row.JobKey);
            await store.EnsureJobAsync(job, "legacy-import", conn, tx, ct);
            var jobSnapshot = await store.GetActiveJobAsync(job.JobKey, conn, tx, ct);
            if (jobSnapshot is null)
            {
                continue;
            }

            await using var cmd = new NpgsqlCommand("""
                INSERT INTO control.legacy_run
                    (legacy_run_id, job_id, job_key, status, started_at, watermark_before, watermark_after, source_max_id)
                VALUES ($1, $2, $3, 'legacy-running', $4, $5, $6, $7)
                ON CONFLICT (legacy_run_id) DO NOTHING
                """, conn, tx);
            cmd.Parameters.AddWithValue(row.Id);
            cmd.Parameters.AddWithValue(jobSnapshot.JobId);
            cmd.Parameters.AddWithValue(row.JobKey);
            cmd.Parameters.AddWithValue(ToUtc(row.StartedAt) ?? DateTimeOffset.UnixEpoch);
            cmd.Parameters.AddWithValue((object?)row.Before ?? DBNull.Value);
            cmd.Parameters.AddWithValue((object?)row.After ?? DBNull.Value);
            cmd.Parameters.AddWithValue((object?)row.SourceMax ?? DBNull.Value);
            imported += await cmd.ExecuteNonQueryAsync(ct);
        }

        return imported;
    }

    private static (JobDefinition Job, string CheckpointKey, string Segment, string Projection) MapLegacyKey(string jobKey)
    {
        if (jobKey.StartsWith("mirror/", StringComparison.Ordinal))
        {
            var table = jobKey["mirror/".Length..];
            return (new JobDefinition(jobKey, "mirror", true, 60, "auto", table, "由 legacy_mirror.etl_sync_state 导入"),
                $"{jobKey}/default", "default", "default");
        }

        if (jobKey == "$sensorReadings")
        {
            return (new JobDefinition(jobKey, "sensor-pipeline", true, 60, "incremental", null, "传感器活表增量"),
                "$sensorReadings/live/default", "live", "default");
        }

        if (jobKey.StartsWith("$history/", StringComparison.Ordinal))
        {
            return (new JobDefinition(jobKey, "history", false, 60, "incremental", null, "历史数据段", Selected: false),
                $"{jobKey}/default", "history", "default");
        }

        return (new JobDefinition(jobKey, "mirror", false, 60, "auto", jobKey, "未知旧水位的保守映射"),
            $"{jobKey}/default", "default", "default");
    }

    private static async Task RecordConflictAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string kind, string identity, object detail, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.legacy_import_conflict (kind, identity, detail)
            VALUES ($1, $2, $3::jsonb)
            ON CONFLICT (kind, identity) DO NOTHING
            """, conn, tx);
        cmd.Parameters.AddWithValue(kind);
        cmd.Parameters.AddWithValue(identity);
        cmd.Parameters.AddWithValue(JsonSerializer.Serialize(detail));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<bool> TableExistsAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string qualifiedTable, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", conn, tx);
        cmd.Parameters.AddWithValue(qualifiedTable);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private static async Task<long> CountAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    /// <summary>北京时间墙钟 → timestamptz(显式按字段转换,不依赖宿主时区)。</summary>
    private static DateTimeOffset? ToUtc(DateTime? value)
    {
        if (value is null || value == DateTime.MinValue)
        {
            return null;
        }

        var unspecified = DateTime.SpecifyKind(value.Value, DateTimeKind.Unspecified);
        return new DateTimeOffset(TimeZoneInfo.ConvertTimeToUtc(unspecified, Beijing));
    }

    private static TimeZoneInfo ResolveBeijing()
    {
        foreach (var id in new[] { "Asia/Shanghai", "China Standard Time" })
        {
            try
            {
                return TimeZoneInfo.FindSystemTimeZoneById(id);
            }
            catch (TimeZoneNotFoundException)
            {
            }
        }

        return TimeZoneInfo.CreateCustomTimeZone("Beijing", TimeSpan.FromHours(8), "Beijing", "Beijing");
    }
}
