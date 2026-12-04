using Npgsql;
using XsBigData.Contracts;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

public sealed class SensorReplayExecutor(ControlDatabase database, ControlOptions options, BatchCoordinator batches,
    SensorLiveExecutor sensor, WorkerLease lease)
{
    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest request, CancellationToken ct)
    {
        const int step = 1;
        const string conversion = "sensor-replay-v1";
        var (sequence, lastScanned) = await ReadProgressAsync(request.RequestId, ct);
        var total = await batches.GetRequestCountsAsync(request.RequestId, ct);
        var cursor = request.Checkpoint;
        while (lastScanned != 0)
        {
            if (await lease.IsCancelRequestedAsync(request.RequestId, ct))
            {
                return ExecutorOutcome.Canceled(total);
            }

            var next = checked(cursor + 1);
            var batch = await batches.EnsurePlanAsync(request, step, ++sequence, cursor, next, conversion, ct);
            var result = await batches.ExecuteAsync(batch, request, next, null, null, ReplayPageAsync, ct);
            total = total.Add(result.Counts);
            cursor = result.CheckpointAfter;
            lastScanned = result.Counts.Scanned;
        }

        return ExecutorOutcome.Succeeded(total);
    }

    private async Task<(int Sequence, long Scanned)> ReadProgressAsync(Guid request, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT p.seq_no, c.scanned_rows FROM control.batch_plan p JOIN control.batch_commit c USING (batch_id)
            WHERE p.request_id = $1 AND p.step_no = 1 ORDER BY p.seq_no DESC LIMIT 1
            """, conn);
        cmd.Parameters.AddWithValue(request);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        return await row.ReadAsync(ct) ? (row.GetInt32(0), row.GetInt64(1)) : (0, -1);
    }

    private async Task<BatchCounts> ReplayPageAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using (var stage = new NpgsqlCommand(
            QuarantineSql.StageReplay("q.status = 'pending' AND q.reason = 'unmapped-device'", "$1"), conn, tx))
        {
            stage.Parameters.AddWithValue(Math.Clamp(options.BatchSize, 1, 500));
            await stage.ExecuteNonQueryAsync(ct);
        }

        var months = new List<DateTime>();
        await using (var cmd = new NpgsqlCommand(QuarantineSql.ReplayMonths, conn, tx))
        await using (var row = await cmd.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                months.Add(row.GetFieldValue<DateOnly>(0).ToDateTime(TimeOnly.MinValue));
            }
        }

        await sensor.EnsurePartitionsAsync(months, ct);
        await using var count = new NpgsqlCommand(QuarantineSql.CountReplay, conn, tx);
        var scanned = (long)(await count.ExecuteScalarAsync(ct))!;
        await using var insert = new NpgsqlCommand(QuarantineSql.InsertReplayReadings, conn, tx);
        var inserted = await insert.ExecuteNonQueryAsync(ct);
        await using var finish = new NpgsqlCommand(QuarantineSql.FinishReplay, conn, tx);
        var finished = await finish.ExecuteNonQueryAsync(ct);
        if (finished != scanned)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, "隔离重放的实际结果与锁定的行数不一致");
        }

        return new BatchCounts(scanned, inserted, finished - inserted, 0, 0);
    }
}
