using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors.Cdc;

internal sealed record LogBoundary(long Start, string Signature);

internal sealed record CdcState(int Epoch, string Policy, string? Uuid, string? Database, LogPosition? Position,
    string? FileSignature, Dictionary<string, MirrorSourceSignature> Tables, string? Reason, LogBoundary? Boundary);
internal sealed record CdcCounts(long Inserted, long Updated, long Deleted);

internal sealed class CdcStore(ControlDatabase database)
{
    public async Task<CdcState?> ReadAsync(Guid request, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT s.source_epoch, s.policy, s.source_uuid, s.source_database, s.log_file, s.log_position,
                   s.file_signature, s.source_tables::text, s.reason, s.boundary_start, s.boundary_signature
            FROM control.mirror_cdc_state s JOIN control.request r ON r.job_id = s.job_id
            WHERE r.request_id = $1
            """, conn);
        cmd.Parameters.AddWithValue(request);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        return !await row.ReadAsync(ct) ? null
            : new CdcState(row.GetInt32(0), row.GetString(1), Text(row, 2), Text(row, 3),
                row.IsDBNull(4) ? null : new LogPosition(row.GetString(4), row.GetInt64(5)), Text(row, 6),
                JsonSerializer.Deserialize<Dictionary<string, MirrorSourceSignature>>(row.GetString(7), ControlContract.Json)!,
                Text(row, 8), row.IsDBNull(9) ? null : new LogBoundary(row.GetInt64(9), row.GetString(10)));
    }

    public async Task<LogPosition> FreezeWindowAsync(ClaimedRequest request, CdcHead head, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using (var cmd = new NpgsqlCommand("""
            INSERT INTO control.mirror_cdc_window (request_id, source_uuid, log_file, log_position)
            SELECT r.request_id, $3, $4, $5 FROM control.request r
            JOIN control.attempt a ON a.request_id = r.request_id
            WHERE r.request_id = $1 AND a.attempt_id = $2 AND a.status = 'running' AND a.lease_until > clock_timestamp()
            ON CONFLICT DO NOTHING
            """, conn))
        {
            cmd.Parameters.AddWithValue(request.RequestId);
            cmd.Parameters.AddWithValue(request.AttemptId);
            cmd.Parameters.AddWithValue(head.Uuid);
            cmd.Parameters.AddWithValue(head.Position.File);
            cmd.Parameters.AddWithValue(head.Position.Offset);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using var read = new NpgsqlCommand("""
            SELECT source_uuid, log_file, log_position FROM control.mirror_cdc_window WHERE request_id = $1
            """, conn);
        read.Parameters.AddWithValue(request.RequestId);
        await using var row = await read.ExecuteReaderAsync(ct);
        if (!await row.ReadAsync(ct) || row.GetString(0) != head.Uuid)
        {
            throw new CdcPauseException("无法确认 CDC 请求的来源和读取上界");
        }

        var upper = new LogPosition(row.GetString(1), row.GetInt64(2));
        _ = head.Remaining(upper);
        return upper;
    }

    public async Task RecordStatusAsync(ClaimedRequest request, CdcHead? head, string? paused, long? remaining, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            UPDATE control.mirror_cdc_state s
            SET policy = CASE WHEN $3::text IS NULL THEN s.policy ELSE 'paused' END,
                reason = COALESCE($3, s.reason), checked_at = clock_timestamp(),
                observed_file = COALESCE($4, s.observed_file), observed_position = COALESCE($5, s.observed_position),
                remaining_bytes = CASE WHEN $3::text IS NULL THEN COALESCE($6, s.remaining_bytes) END
            FROM control.request r JOIN control.attempt a ON a.request_id = r.request_id
            WHERE r.request_id = $1 AND a.attempt_id = $2 AND a.status = 'running' AND a.lease_until > clock_timestamp()
              AND s.job_id = r.job_id AND s.source_epoch = $7
            """, conn);
        cmd.Parameters.AddWithValue(request.RequestId);
        cmd.Parameters.AddWithValue(request.AttemptId);
        AddNullable(cmd, NpgsqlDbType.Text, paused);
        AddNullable(cmd, NpgsqlDbType.Text, head?.Position.File);
        AddNullable(cmd, NpgsqlDbType.Bigint, head?.Position.Offset);
        AddNullable(cmd, NpgsqlDbType.Bigint, remaining);
        cmd.Parameters.AddWithValue(request.SourceEpoch);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public static async Task RegisterTargetsAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        Guid request, IEnumerable<string> tables, CancellationToken ct)
    {
        foreach (var table in tables)
        {
            var key = ResourceKeys.Mirror(table);
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO control.mirror_cdc_target (target_key, job_id)
                SELECT $1, job_id FROM control.request WHERE request_id = $2
                ON CONFLICT DO NOTHING
                """, conn, tx))
            {
                insert.Parameters.AddWithValue(key);
                insert.Parameters.AddWithValue(request);
                await insert.ExecuteNonQueryAsync(ct);
            }

            await using var read = new NpgsqlCommand("""
                SELECT EXISTS (SELECT 1 FROM control.mirror_cdc_target t JOIN control.request r ON r.job_id = t.job_id
                    WHERE t.target_key = $1 AND r.request_id = $2)
                """, conn, tx);
            read.Parameters.AddWithValue(key);
            read.Parameters.AddWithValue(request);
            if (await read.ExecuteScalarAsync(ct) is not true)
            {
                throw new CdcPauseException($"目标表 {table} 已属于另一个 CDC 作业");
            }
        }
    }

    public static async Task RejectOrdinaryWriterAsync(NpgsqlConnection conn, string table, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT j.job_key FROM control.mirror_cdc_target t JOIN control.job j ON j.job_id = t.job_id
            WHERE t.target_key = $1
            """, conn);
        cmd.Parameters.AddWithValue(ResourceKeys.Mirror(table));
        if (await cmd.ExecuteScalarAsync(ct) is string owner)
        {
            throw new ControlException(ControlErrors.Conflict, $"目标表 {table} 已归 CDC 作业 {owner} 管理");
        }
    }

    public static async Task BaselineAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest request, Guid batchId,
        string uuid, string sourceDatabase, string? reason, LogPosition? position, string? fileSignature, CdcHead? observed,
        IReadOnlyList<MirrorSnapshotPublisher.CdcBaselineResult> results, Dictionary<string, MirrorSourceSignature> tables, CancellationToken ct)
    {
        var policy = position is null ? "snapshot-fallback" : "cdc";
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.mirror_cdc_state (job_id, source_epoch, policy, source_uuid, source_database,
                source_tables, log_file, log_position, file_signature, observed_file, observed_position, remaining_bytes,
                last_applied_at, reason)
            SELECT r.job_id, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, clock_timestamp(), $13
            FROM control.request r WHERE r.request_id = $1
            ON CONFLICT (job_id) DO UPDATE SET source_epoch = EXCLUDED.source_epoch, policy = EXCLUDED.policy,
                source_uuid = EXCLUDED.source_uuid, source_database = EXCLUDED.source_database, source_tables = EXCLUDED.source_tables,
                log_file = EXCLUDED.log_file, log_position = EXCLUDED.log_position, file_signature = EXCLUDED.file_signature,
                observed_file = EXCLUDED.observed_file, observed_position = EXCLUDED.observed_position,
                remaining_bytes = EXCLUDED.remaining_bytes, last_applied_at = EXCLUDED.last_applied_at, reason = EXCLUDED.reason,
                source_committed_at = NULL, boundary_start = NULL, boundary_signature = NULL, checked_at = clock_timestamp()
            WHERE control.mirror_cdc_state.source_epoch < EXCLUDED.source_epoch
                OR (control.mirror_cdc_state.source_epoch = EXCLUDED.source_epoch AND control.mirror_cdc_state.policy = 'snapshot-fallback')
            """, conn, tx);
        cmd.Parameters.AddWithValue(request.RequestId);
        cmd.Parameters.AddWithValue(request.SourceEpoch);
        cmd.Parameters.AddWithValue(policy);
        cmd.Parameters.AddWithValue(uuid);
        cmd.Parameters.AddWithValue(sourceDatabase);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(tables, ControlContract.Json));
        AddNullable(cmd, NpgsqlDbType.Text, position?.File);
        AddNullable(cmd, NpgsqlDbType.Bigint, position?.Offset);
        AddNullable(cmd, NpgsqlDbType.Text, fileSignature);
        AddNullable(cmd, NpgsqlDbType.Text, observed?.Position.File);
        AddNullable(cmd, NpgsqlDbType.Bigint, observed?.Position.Offset);
        AddNullable(cmd, NpgsqlDbType.Bigint, position is null || observed is null ? null : observed.Remaining(position));
        AddNullable(cmd, NpgsqlDbType.Text, reason);
        if (await cmd.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new CdcPauseException("CDC 世代或基线已变更，须重新读取当前状态");
        }

        await EvidenceAsync(conn, tx, request, batchId, position is null ? "snapshot-fallback" : "baseline",
            uuid, position, null, new CdcCounts(results.Sum(t => t.Counts.Inserted), results.Sum(t => t.Counts.Updated),
                results.Sum(t => t.Deleted)), results, ct);
    }

    public static async Task AdvanceAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest request, Guid batchId,
        CdcHead observed, LogPosition before, CdcTransaction source, string signature, LogBoundary? boundary, CdcCounts counts, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            UPDATE control.mirror_cdc_state s SET log_file = $6, log_position = $7, file_signature = $8,
                observed_file = $9, observed_position = $10, remaining_bytes = $11,
                source_committed_at = COALESCE($12, s.source_committed_at), boundary_start = $13, boundary_signature = $14,
                last_applied_at = clock_timestamp(), checked_at = clock_timestamp()
            FROM control.request r
            WHERE r.request_id = $1 AND s.job_id = r.job_id AND s.source_epoch = $2 AND s.policy = 'cdc'
                AND s.source_uuid = $3 AND s.log_file = $4 AND s.log_position = $5
            """, conn, tx);
        cmd.Parameters.AddWithValue(request.RequestId);
        cmd.Parameters.AddWithValue(request.SourceEpoch);
        cmd.Parameters.AddWithValue(observed.Uuid);
        cmd.Parameters.AddWithValue(before.File);
        cmd.Parameters.AddWithValue(before.Offset);
        cmd.Parameters.AddWithValue(source.Position.File);
        cmd.Parameters.AddWithValue(source.Position.Offset);
        cmd.Parameters.AddWithValue(signature);
        cmd.Parameters.AddWithValue(observed.Position.File);
        cmd.Parameters.AddWithValue(observed.Position.Offset);
        cmd.Parameters.AddWithValue(observed.Remaining(source.Position));
        AddNullable(cmd, NpgsqlDbType.TimestampTz, source.CommittedAt);
        AddNullable(cmd, NpgsqlDbType.Bigint, boundary?.Start);
        AddNullable(cmd, NpgsqlDbType.Text, boundary?.Signature);
        if (await cmd.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new CdcPauseException("已提交的 CDC 检查点与本次事务起点不一致");
        }

        var tables = source.Changes.GroupBy(change => change.Table.Source.Table, StringComparer.Ordinal)
            .Select(group => new
            {
                Table = group.Key,
                Inserted = group.Count(change => change.Before is null),
                Updated = group.Count(change => change.Before is not null && change.After is not null),
                Deleted = group.Count(change => change.After is null),
            }).ToArray();
        await EvidenceAsync(conn, tx, request, batchId, source.Changes.Count == 0 ? "boundary" : "transaction",
            observed.Uuid, source.Position, source.Id, counts, tables, ct);
    }

    private static async Task EvidenceAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest request,
        Guid batchId, string operation, string uuid, LogPosition? position, string? id, CdcCounts counts, object tables, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.mirror_cdc_commit
                (batch_id, job_id, source_epoch, operation, source_uuid, log_file, log_position, transaction_id, counts, table_results)
            SELECT $2, r.job_id, $3, $4, $5, $6, $7, $8, $9, $10 FROM control.request r WHERE r.request_id = $1
            """, conn, tx);
        cmd.Parameters.AddWithValue(request.RequestId);
        cmd.Parameters.AddWithValue(batchId);
        cmd.Parameters.AddWithValue(request.SourceEpoch);
        cmd.Parameters.AddWithValue(operation);
        cmd.Parameters.AddWithValue(uuid);
        AddNullable(cmd, NpgsqlDbType.Text, position?.File);
        AddNullable(cmd, NpgsqlDbType.Bigint, position?.Offset);
        AddNullable(cmd, NpgsqlDbType.Text, id);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(counts, ControlContract.Json));
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(tables, ControlContract.Json));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<int> CommittedCountAsync(Guid request, int step, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT COALESCE(max(p.seq_no), 0) FROM control.batch_plan p
            JOIN control.batch_commit c ON c.batch_id = p.batch_id
            WHERE p.request_id = $1 AND p.step_no = $2
            """, conn);
        cmd.Parameters.AddWithValue(request);
        cmd.Parameters.AddWithValue(step);
        return (int)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static void AddNullable(NpgsqlCommand cmd, NpgsqlDbType type, object? value) =>
        cmd.Parameters.AddWithValue(type, value ?? DBNull.Value);

    private static string? Text(NpgsqlDataReader row, int index) => row.IsDBNull(index) ? null : row.GetString(index);
}
