using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using NpgsqlTypes;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 受保护批次提交(S1-07):先持久化稳定批次计划,再在同一事务内校验所有权/租约/前置检查点,
/// 写数据、写隔离、记批次、推进检查点;同 batch_id 重试直接读已提交结果。
/// </summary>
public sealed class BatchCoordinator(ControlDatabase database, ILogger<BatchCoordinator>? logger = null)
{
    /// <summary>稳定批次身份:请求 + 步骤 + 序号(跨尝试、跨进程重启可复用)。</summary>
    public static Guid PlanId(Guid requestId, int stepNo, int seqNo)
    {
        var material = Encoding.UTF8.GetBytes($"{requestId:N}|{stepNo}|{seqNo}");
        var hash = SHA256.HashData(material);
        return new Guid(hash.AsSpan(0, 16));
    }

    public sealed record ScanProgress(long Cursor, long Upper, int PageSize, int CompletedPages, long? PendingPageEnd);

    public async Task<ScanProgress> GetScanProgressAsync(
        ClaimedRequest claimed, long overlap, int pageSize, Func<Task<long>> readUpper, CancellationToken ct, int stepNo = 1)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var read = new NpgsqlCommand("""
            SELECT COALESCE(h.scan_start, r.scan_start), COALESCE(h.scan_upper, r.scan_upper),
                   COALESCE(h.scan_page_size, r.scan_page_size), p.seq_no, p.input_from, p.input_to, p.committed
            FROM control.request r
            LEFT JOIN control.history_scan h ON h.request_id = r.request_id AND h.step_no = $2
            LEFT JOIN LATERAL (
                SELECT p.seq_no, p.input_from, p.input_to, c.batch_id IS NOT NULL AS committed
                FROM control.batch_plan p LEFT JOIN control.batch_commit c USING (batch_id)
                WHERE p.request_id = r.request_id AND p.step_no = $2
                ORDER BY p.seq_no DESC LIMIT 1
            ) p ON true
            WHERE r.request_id = $1
            """, conn);
        read.Parameters.AddWithValue(claimed.RequestId);
        read.Parameters.AddWithValue(stepNo);

        long? start;
        long upper;
        int pages;
        long? cursor = null;
        long? pendingEnd = null;
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            await reader.ReadAsync(ct);
            start = reader.IsDBNull(0) ? null : reader.GetInt64(0);
            upper = reader.IsDBNull(1) ? 0 : reader.GetInt64(1);
            pageSize = reader.IsDBNull(2) ? pageSize : reader.GetInt32(2);
            pages = reader.IsDBNull(3) ? 0 : reader.GetInt32(3);
            if (pages > 0)
            {
                var committed = reader.GetBoolean(6);
                cursor = reader.GetInt64(committed ? 5 : 4);
                if (!committed)
                {
                    pendingEnd = reader.GetInt64(5);
                    pages--;
                }
            }
        }

        if (start is null)
        {
            var sourceUpper = Math.Max(await readUpper(), pendingEnd ?? 0);
            var freezeSql = stepNo == 1 ? """
                UPDATE control.request r
                SET scan_start = COALESCE(scan_start, $2),
                    scan_upper = COALESCE(scan_upper, $3),
                    scan_page_size = COALESCE(scan_page_size, $4)
                WHERE r.request_id = $1 AND r.status = 'running'
                  AND EXISTS (SELECT FROM control.attempt a WHERE a.attempt_id = $5
                              AND a.request_id = r.request_id AND a.status = 'running' AND a.lease_until > now())
                RETURNING scan_start, scan_upper, scan_page_size
                """ : """
                INSERT INTO control.history_scan (request_id, step_no, scan_start, scan_upper, scan_page_size)
                SELECT r.request_id, $6, $2, $3, $4 FROM control.request r
                WHERE r.request_id = $1 AND r.status = 'running'
                  AND EXISTS (SELECT FROM control.attempt a WHERE a.attempt_id = $5
                              AND a.request_id = r.request_id AND a.status = 'running' AND a.lease_until > now())
                RETURNING scan_start, scan_upper, scan_page_size
                """;
            await using var freeze = new NpgsqlCommand(freezeSql, conn);
            freeze.Parameters.AddWithValue(claimed.RequestId);
            freeze.Parameters.AddWithValue(Math.Max(0, claimed.Checkpoint - overlap));
            freeze.Parameters.AddWithValue(sourceUpper);
            freeze.Parameters.AddWithValue(pageSize);
            freeze.Parameters.AddWithValue(claimed.AttemptId);
            if (stepNo != 1)
            {
                freeze.Parameters.AddWithValue(stepNo);
            }
            await using var reader = await freeze.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.Conflict, $"请求 {claimed.RequestId} 已失去扫描资格");
            }

            start = reader.GetInt64(0);
            upper = reader.GetInt64(1);
            pageSize = reader.GetInt32(2);
        }

        return new ScanProgress(cursor ?? start.Value, upper, pageSize, pages, pendingEnd);
    }

    public async Task<BatchCounts> GetRequestCountsAsync(Guid requestId, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT COALESCE(sum(c.scanned_rows), 0)::bigint, COALESCE(sum(c.inserted_rows), 0)::bigint,
                   COALESCE(sum(c.updated_rows), 0)::bigint, COALESCE(sum(c.unchanged_rows), 0)::bigint,
                   COALESCE(sum(c.quarantined_rows), 0)::bigint
            FROM control.batch_commit c JOIN control.batch_plan p USING (batch_id)
            WHERE p.request_id = $1
            """, conn);
        cmd.Parameters.AddWithValue(requestId);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        return new BatchCounts(row.GetInt64(0), row.GetInt64(1), row.GetInt64(2), row.GetInt64(3), row.GetInt64(4));
    }

    /// <summary>幂等创建批次计划;已存在时校验冻结字段一致,返回批次编号。</summary>
    public async Task<Guid> EnsurePlanAsync(
        ClaimedRequest claimed,
        int stepNo,
        int seqNo,
        long inputFrom,
        long inputTo,
        string conversionVersion,
        CancellationToken ct = default,
        long? checkpointBefore = null)
    {
        checkpointBefore ??= inputFrom;
        var batchId = PlanId(claimed.RequestId, stepNo, seqNo);
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var resourceJson = JsonSerializer.Serialize(claimed.ResourceGenerations);
        await using (var insert = new NpgsqlCommand("""
            INSERT INTO control.batch_plan
                (batch_id, request_id, attempt_id, step_no, seq_no, source_epoch, checkpoint_key,
                 segment, projection, input_from, input_to, conversion_version, resource_generations, checkpoint_before)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb, $14)
            ON CONFLICT (request_id, step_no, seq_no) DO NOTHING
            """, conn, tx))
        {
            insert.Parameters.AddWithValue(batchId);
            insert.Parameters.AddWithValue(claimed.RequestId);
            insert.Parameters.AddWithValue(claimed.AttemptId);
            insert.Parameters.AddWithValue(stepNo);
            insert.Parameters.AddWithValue(seqNo);
            insert.Parameters.AddWithValue(claimed.SourceEpoch);
            insert.Parameters.AddWithValue(claimed.CheckpointKey);
            insert.Parameters.AddWithValue(claimed.Segment);
            insert.Parameters.AddWithValue(claimed.Projection);
            insert.Parameters.AddWithValue(inputFrom);
            insert.Parameters.AddWithValue(inputTo);
            insert.Parameters.AddWithValue(conversionVersion);
            insert.Parameters.AddWithValue(resourceJson);
            insert.Parameters.AddWithValue(checkpointBefore.Value);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using (var read = new NpgsqlCommand("""
            SELECT batch_id, source_epoch, checkpoint_key, input_from, input_to, conversion_version,
                   COALESCE(checkpoint_before, input_from)
            FROM control.batch_plan WHERE request_id = $1 AND step_no = $2 AND seq_no = $3
            """, conn, tx))
        {
            read.Parameters.AddWithValue(claimed.RequestId);
            read.Parameters.AddWithValue(stepNo);
            read.Parameters.AddWithValue(seqNo);
            await using var reader = await read.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            var existingBatchId = reader.GetGuid(0);
            var existingEpoch = reader.GetInt32(1);
            var existingCheckpoint = reader.GetString(2);
            var existingFrom = reader.GetInt64(3);
            var existingTo = reader.GetInt64(4);
            var existingVersion = reader.GetString(5);
            if (existingEpoch != claimed.SourceEpoch
                || existingCheckpoint != claimed.CheckpointKey
                || existingFrom != inputFrom
                || existingTo != inputTo
                || existingVersion != conversionVersion
                || reader.GetInt64(6) != checkpointBefore)
            {
                throw new ControlException(ControlErrors.NeedsReconciliation,
                    $"批次计划 {batchId} 的冻结字段与本次不一致(源世代/边界/转换版本),需人工对账");
            }

            batchId = existingBatchId;
        }

        await tx.CommitAsync(ct);
        return batchId;
    }

    /// <summary>查询已提交批次;用于"数据库已提交但客户端丢响应"的恢复。</summary>
    public async Task<BatchResult?> TryGetCommittedAsync(Guid batchId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        return await ReadCommittedAsync(conn, batchId, ct);
    }

    /// <summary>
    /// 执行一个受保护批次。write 在同一事务内写业务数据与隔离,返回实际分类计数;
    /// 计数不满足等式时数据库函数会拒绝提交。
    /// </summary>
    public async Task<BatchResult> ExecuteAsync(
        Guid batchId,
        ClaimedRequest claimed,
        long inputTo,
        long? sourceMax,
        string? digest,
        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, Task<BatchCounts>> write,
        CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        return await ExecuteOnConnectionAsync(conn, batchId, claimed, inputTo, sourceMax, digest, write, ct);
    }

    internal async Task<BatchResult> ExecuteOnConnectionAsync(
        NpgsqlConnection conn,
        Guid batchId,
        ClaimedRequest claimed,
        long inputTo,
        long? sourceMax,
        string? digest,
        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, Task<BatchCounts>> write,
        CancellationToken ct)
    {
        if (await ReadCommittedAsync(conn, batchId, ct) is { } already)
        {
            return already;
        }

        await WorkerFaults.TriggerAsync("after-read", ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        bool alreadyCommitted;
        long plannedTo;
        long checkpointBefore;
        await using (var begin = new NpgsqlCommand(
                         "SELECT already_committed, input_to, checkpoint_before FROM control.begin_batch($1, $2)", conn, tx))
        {
            begin.Parameters.AddWithValue(batchId);
            begin.Parameters.AddWithValue(claimed.AttemptId);
            await using var reader = await begin.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            alreadyCommitted = reader.GetBoolean(0);
            plannedTo = reader.GetInt64(1);
            checkpointBefore = reader.GetInt64(2);
        }

        if (alreadyCommitted)
        {
            await tx.CommitAsync(ct);
            return await ReadCommittedAsync(conn, batchId, ct)
                ?? throw new ControlException(ControlErrors.Unavailable, $"批次 {batchId} 已提交但不可读");
        }

        if (plannedTo != inputTo)
        {
            await tx.RollbackAsync(ct);
            throw new ControlException(ControlErrors.NeedsReconciliation,
                $"批次 {batchId} 计划边界 {plannedTo} 与执行边界 {inputTo} 不一致");
        }

        var counts = await write(conn, tx, ct);
        await using (var finish = new NpgsqlCommand("""
            SELECT control.finish_batch($1, $2, $3, $4, $5, $6, $7, $8, $9)
            """, conn, tx))
        {
            finish.Parameters.AddWithValue(batchId);
            finish.Parameters.AddWithValue(claimed.AttemptId);
            finish.Parameters.AddWithValue(counts.Scanned);
            finish.Parameters.AddWithValue(counts.Inserted);
            finish.Parameters.AddWithValue(counts.Updated);
            finish.Parameters.AddWithValue(counts.Unchanged);
            finish.Parameters.AddWithValue(counts.Quarantined);
            finish.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)sourceMax ?? DBNull.Value);
            finish.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)digest ?? DBNull.Value);
            await finish.ExecuteScalarAsync(ct);
        }

        await WorkerFaults.TriggerAsync("before-commit", ct);
        await tx.CommitAsync(ct);
        MigratorMetrics.RecordCommittedBatch(claimed.Kind, counts.Inserted, counts.Quarantined);
        logger?.LogInformation("请求 {RequestId} 批次 {BatchId} 已提交，尝试 {AttemptId}，新增 {Inserted}，更新 {Updated}，隔离 {Quarantined}，检查点 {Checkpoint}",
            claimed.RequestId, batchId, claimed.AttemptId, counts.Inserted, counts.Updated, counts.Quarantined, Math.Max(checkpointBefore, inputTo));
        await WorkerFaults.TriggerAsync("after-commit", ct);
        return new BatchResult(batchId, false, Math.Max(checkpointBefore, inputTo), counts);
    }

    private static async Task<BatchResult?> ReadCommittedAsync(
        NpgsqlConnection conn, Guid batchId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT checkpoint_after, scanned_rows, inserted_rows, updated_rows, unchanged_rows, quarantined_rows
            FROM control.batch_commit WHERE batch_id = $1
            """, conn);
        cmd.Parameters.AddWithValue(batchId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return new BatchResult(batchId, true, reader.GetInt64(0),
            new BatchCounts(reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3),
                reader.GetInt64(4), reader.GetInt64(5)));
    }
}
