using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

public sealed record JobConfiguration(
    Guid JobId, string JobKey, string Kind, Guid RevisionId, int Revision, int SourceEpoch,
    bool Enabled, int IntervalSeconds, string Mode, string? SourceTable, string? Note);

public sealed record JobSettings(int Revision, bool Enabled, int IntervalSeconds, string Mode, string? SourceTable, string? Note, bool AdvanceSourceEpoch = false);

public sealed record RequestRevision(int Revision, int SourceEpoch, string Mode, string? SourceTable);

public sealed record LegacyRun(
    long Id, DateTimeOffset? StartedAt, DateTimeOffset? FinishedAt, string Status,
    long? WatermarkBefore, long? WatermarkAfter, long? Scanned, long? Inserted, long? Skipped, long? Quarantined, string? Error);

public sealed class JobConfigurationService(ControlDatabase database, ControlStore store)
{
    private const string ConfigurationSelect = """
        SELECT j.job_id, j.job_key, j.kind, r.revision_id, r.revision_no, r.source_epoch,
               r.enabled, r.interval_seconds, r.mode, r.source_table, j.note
        FROM control.job j JOIN control.job_revision r ON r.revision_id = j.active_revision_id
        """;

    public async Task<IReadOnlyList<JobConfiguration>> ListAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(ConfigurationSelect + "\nWHERE j.selected ORDER BY j.job_key", conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var jobs = new List<JobConfiguration>();
        while (await reader.ReadAsync(ct))
        {
            jobs.Add(Read(reader));
        }

        return jobs;
    }

    public async Task<IReadOnlyList<JobDefinition>> ListDefinitionsAsync(bool includeUnselected, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT j.job_key, j.kind, r.enabled, r.interval_seconds, r.mode, r.source_table, j.note, j.selected
            FROM control.job j JOIN control.job_revision r ON r.revision_id = j.active_revision_id
            WHERE $1 OR j.selected ORDER BY j.job_key
            """, conn);
        cmd.Parameters.AddWithValue(includeUnselected);
        var jobs = new List<JobDefinition>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            jobs.Add(new JobDefinition(row.GetString(0), row.GetString(1), row.GetBoolean(2), row.GetInt32(3),
                row.GetString(4), row.IsDBNull(5) ? null : row.GetString(5), row.IsDBNull(6) ? null : row.GetString(6),
                Selected: row.GetBoolean(7)));
        }

        return jobs;
    }

    public async Task<JobConfiguration?> GetAsync(Guid jobId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        return await ReadAsync(conn, null, jobId, ct);
    }

    public async Task SaveAsync(ActorContext actor, Guid jobId, JobSettings settings, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ControlAccounts.RequireOperatorAsync(conn, tx, actor, ct);
        var current = await ReadAsync(conn, tx, jobId, ct)
            ?? throw new ControlException(ControlErrors.NotFound, "作业不存在");
        if (current.Revision != settings.Revision)
        {
            throw new ControlException(ControlErrors.Conflict, "作业已被修改，请重新打开配置后再保存");
        }

        await SaveRevisionAsync(conn, tx, actor, current, settings, ct);
        await tx.CommitAsync(ct);
    }

    public async Task<bool> SetSelectionAsync(
        ActorContext actor, JobDefinition definition, bool selected, int? interval, bool advanceSourceEpoch = false, bool existingOnly = false, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ControlAccounts.RequireOperatorAsync(conn, tx, actor, ct);
        var existing = await store.GetActiveJobAsync(definition.JobKey, conn, tx, ct);
        if (existing is null && (!selected || existingOnly))
        {
            return false;
        }

        if (!existingOnly)
        {
            ValidateSource(definition.SourceTable, definition.Kind);
        }
        var id = existing?.JobId ?? await store.EnsureJobAsync(definition with { Selected = false }, actor.CallerId, conn, tx, ct);
        var current = await ReadAsync(conn, tx, id, ct)
            ?? throw new ControlException(ControlErrors.NotFound, "作业不存在");
        await using var choice = new NpgsqlCommand("""
            UPDATE control.job SET selected = $2 WHERE job_id = $1 AND selected IS DISTINCT FROM $2
            """, conn, tx);
        choice.Parameters.AddWithValue(id);
        choice.Parameters.AddWithValue(selected);
        var changed = await choice.ExecuteNonQueryAsync(ct) != 0;
        if (!changed && (!selected || existingOnly))
        {
            return false;
        }

        var settings = new JobSettings(current.Revision, selected && (interval is not null || current.Enabled),
            interval ?? current.IntervalSeconds, selected && !existingOnly ? definition.Mode : current.Mode,
            current.SourceTable, current.Note, AdvanceSourceEpoch: selected && existing is not null && advanceSourceEpoch);
        if (settings.AdvanceSourceEpoch || settings.Enabled != current.Enabled || settings.IntervalSeconds != current.IntervalSeconds || settings.Mode != current.Mode)
        {
            await SaveRevisionAsync(conn, tx, actor, current, settings, ct);
        }

        await ControlAccounts.WriteAuditAsync(conn, tx, actor.UserId, selected ? "加入作业清单" : "移出作业清单",
            $"{current.JobKey}，操作人 {actor.CallerId}", ct);
        await tx.CommitAsync(ct);
        return true;
    }

    private static async Task SaveRevisionAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ActorContext actor,
        JobConfiguration current, JobSettings settings, CancellationToken ct)
    {
        var jobId = current.JobId;
        var source = current.Kind == "mirror" ? settings.SourceTable?.Trim() : current.SourceTable;
        var mode = current.Kind == "mirror" ? settings.Mode : current.Mode;
        if (settings.IntervalSeconds < 1 || settings.Note?.Length > 2000
            || (current.Kind == "mirror" && mode is not ("auto" or "full" or "incremental")))
        {
            throw new ControlException(ControlErrors.Invalid, "请检查周期、同步模式、源表名和备注");
        }

        ValidateSource(source, current.Kind);

        var epoch = current.SourceEpoch + (settings.AdvanceSourceEpoch || source != current.SourceTable || mode != current.Mode ? 1 : 0);
        var revisionId = RequestId.New();
        await using var update = new NpgsqlCommand("""
            WITH revision AS (
                INSERT INTO control.job_revision
                    (revision_id, job_id, revision_no, source_epoch, enabled, interval_seconds, mode, source_table, config, created_by)
                VALUES ($2, $1, $3, $4, $5, $6, $7, $8,
                    jsonb_build_object('mode', $7, 'sourceTable', $8, 'intervalSeconds', $6, 'enabled', $5, 'note', $9), $10)
                RETURNING revision_id
            ), activated AS (
                UPDATE control.job
                SET active_revision_id = revision.revision_id, enabled = $5, interval_seconds = $6,
                    mode = $7, source_table = $8, note = $9
                FROM revision WHERE job_id = $1
                RETURNING job_id, active_revision_id
            )
            INSERT INTO control.schedule_pointer (job_id, revision_id, next_due_at)
            SELECT job_id, active_revision_id, now() + make_interval(secs => $6) FROM activated
            ON CONFLICT (job_id) DO UPDATE SET
                revision_id = EXCLUDED.revision_id,
                next_due_at = EXCLUDED.next_due_at,
                last_window_start = NULL, last_window_end = NULL, updated_at = now();
            """, conn, tx);
        update.Parameters.AddWithValue(jobId);
        update.Parameters.AddWithValue(revisionId);
        update.Parameters.AddWithValue(current.Revision + 1);
        update.Parameters.AddWithValue(epoch);
        update.Parameters.AddWithValue(settings.Enabled);
        update.Parameters.AddWithValue(settings.IntervalSeconds);
        update.Parameters.AddWithValue(mode);
        update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)source ?? DBNull.Value });
        update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)settings.Note ?? DBNull.Value });
        update.Parameters.AddWithValue(actor.CallerId);
        await update.ExecuteNonQueryAsync(ct);
        await ControlAccounts.WriteAuditAsync(conn, tx, actor.UserId, "修改作业配置",
            $"{current.JobKey}，修订 {current.Revision + 1}，源世代 {epoch}，操作人 {actor.CallerId}", ct);
    }

    internal static void ValidateSource(string? source, string kind)
    {
        if (kind == "mirror-cdc")
        {
            _ = CdcJob.Tables(source);
            return;
        }

        if (kind != "mirror")
        {
            return;
        }

        if (string.IsNullOrEmpty(source))
        {
            throw new ControlException(ControlErrors.Invalid, "请选择镜像作业的源表");
        }

        try
        {
            _ = MirrorSync.Guard(source);
        }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException)
        {
            throw new ControlException(ControlErrors.Invalid, ex.Message);
        }
    }

    public async Task<RequestRevision?> GetRequestRevisionAsync(Guid requestId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT v.revision_no, v.source_epoch, COALESCE(r.params->>'mode', v.mode), v.source_table
            FROM control.request r JOIN control.job_revision v ON v.revision_id = r.revision_id
            WHERE r.request_id = $1
            """, conn);
        cmd.Parameters.AddWithValue(requestId);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        return await row.ReadAsync(ct)
            ? new RequestRevision(row.GetInt32(0), row.GetInt32(1), row.GetString(2), row.IsDBNull(3) ? null : row.GetString(3))
            : null;
    }

    public async Task<IReadOnlyList<LegacyRun>> ListLegacyRunsAsync(string jobKey, long before, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var exists = new NpgsqlCommand("""
            SELECT CASE WHEN to_regclass('legacy_mirror.etl_sync_runs') IS NULL THEN false
                ELSE has_table_privilege('legacy_mirror.etl_sync_runs', 'SELECT') END
            """, conn);
        var hasLegacyTable = (bool)(await exists.ExecuteScalarAsync(ct))!;
        const string imported = """
            SELECT legacy_run_id AS id, started_at, finished_at, status, watermark_before, watermark_after,
                   NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint, NULL::text
            FROM control.legacy_run WHERE job_key = $1 AND legacy_run_id < $2
            """;
        var sql = hasLegacyTable ? imported + """

            UNION ALL
            SELECT o.id, o.started_at AT TIME ZONE 'Asia/Shanghai', o.finished_at AT TIME ZONE 'Asia/Shanghai',
                   o.status, o.watermark_before, o.watermark_after, o.read_rows, o.inserted_rows, o.skipped_rows,
                   o.quarantined_rows, o.error
            FROM legacy_mirror.etl_sync_runs o
            WHERE o.job_key = $1 AND o.id < $2
              AND NOT EXISTS (SELECT 1 FROM control.legacy_run i WHERE i.legacy_run_id = o.id)
            """ : imported;
        await using var cmd = new NpgsqlCommand(sql + "\nORDER BY id DESC LIMIT 50", conn);
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(before);
        var runs = new List<LegacyRun>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            runs.Add(new LegacyRun(row.GetInt64(0), Nullable<DateTimeOffset>(row, 1), Nullable<DateTimeOffset>(row, 2),
                row.GetString(3), Nullable<long>(row, 4), Nullable<long>(row, 5), Nullable<long>(row, 6), Nullable<long>(row, 7),
                Nullable<long>(row, 8), Nullable<long>(row, 9), row.IsDBNull(10) ? null : row.GetString(10)));
        }

        return runs;
    }

    private static T? Nullable<T>(NpgsqlDataReader row, int index) where T : struct =>
        row.IsDBNull(index) ? null : row.GetFieldValue<T>(index);

    private static async Task<JobConfiguration?> ReadAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, Guid jobId, CancellationToken ct)
    {
        if (tx is not null)
        {
            await using var acquire = new NpgsqlCommand("SELECT job_id FROM control.job WHERE job_id = $1 FOR UPDATE", conn, tx);
            acquire.Parameters.AddWithValue(jobId);
            await acquire.ExecuteScalarAsync(ct);
        }

        await using var cmd = new NpgsqlCommand(ConfigurationSelect + "\nWHERE j.job_id = $1", conn, tx);
        cmd.Parameters.AddWithValue(jobId);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        return await row.ReadAsync(ct) ? Read(row) : null;
    }

    private static JobConfiguration Read(NpgsqlDataReader row) =>
        new(row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetGuid(3), row.GetInt32(4), row.GetInt32(5),
            row.GetBoolean(6), row.GetInt32(7), row.GetString(8), row.IsDBNull(9) ? null : row.GetString(9),
            row.IsDBNull(10) ? null : row.GetString(10));
}
