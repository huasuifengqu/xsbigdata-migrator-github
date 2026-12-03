using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 受保护批次提交(S1-07):先持久化稳定批次计划,再在同一事务内校验所有权/租约/前置检查点,
/// 写数据、写隔离、记批次、推进检查点;同 batch_id 重试直接读已提交结果。
/// </summary>
public sealed class BatchCoordinator(ControlDatabase database)
{
    /// <summary>稳定批次身份:请求 + 步骤 + 序号(跨尝试、跨进程重启可复用)。</summary>
    public static Guid PlanId(Guid requestId, int stepNo, int seqNo)
    {
        var material = Encoding.UTF8.GetBytes($"{requestId:N}|{stepNo}|{seqNo}");
        var hash = SHA256.HashData(material);
        return new Guid(hash.AsSpan(0, 16));
    }

    /// <summary>幂等创建批次计划;已存在时校验冻结字段一致,返回批次编号。</summary>
    public async Task<Guid> EnsurePlanAsync(
        ClaimedRequest claimed,
        int stepNo,
        int seqNo,
        long inputFrom,
        long inputTo,
        string conversionVersion,
        CancellationToken ct = default)
    {
        var batchId = PlanId(claimed.RequestId, stepNo, seqNo);
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var resourceJson = JsonSerializer.Serialize(claimed.ResourceGenerations);
        await using (var insert = new NpgsqlCommand("""
            INSERT INTO control.batch_plan
                (batch_id, request_id, attempt_id, step_no, seq_no, source_epoch, checkpoint_key,
                 segment, projection, input_from, input_to, conversion_version, resource_generations)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb)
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
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using (var read = new NpgsqlCommand("""
            SELECT batch_id, source_epoch, checkpoint_key, input_from, input_to, conversion_version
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
                || existingVersion != conversionVersion)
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
        if (await ReadCommittedAsync(conn, batchId, ct) is { } already)
        {
            return already;
        }

        await using var tx = await conn.BeginTransactionAsync(ct);
        bool alreadyCommitted;
        long plannedTo;
        await using (var begin = new NpgsqlCommand(
                         "SELECT already_committed, input_to FROM control.begin_batch($1, $2)", conn, tx))
        {
            begin.Parameters.AddWithValue(batchId);
            begin.Parameters.AddWithValue(claimed.AttemptId);
            await using var reader = await begin.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            alreadyCommitted = reader.GetBoolean(0);
            plannedTo = reader.GetInt64(1);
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
            finish.Parameters.AddWithValue((object?)sourceMax ?? DBNull.Value);
            finish.Parameters.AddWithValue((object?)digest ?? DBNull.Value);
            await finish.ExecuteScalarAsync(ct);
        }

        await tx.CommitAsync(ct);
        return new BatchResult(batchId, false, inputTo, counts);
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
