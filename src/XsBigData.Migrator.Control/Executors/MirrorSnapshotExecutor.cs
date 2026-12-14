using System.Data;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control.Executors.Cdc;

namespace XsBigData.Migrator.Control.Executors;

public sealed class MirrorSnapshotExecutor(ControlDatabase database, ControlOptions options,
    ControlStore store, BatchCoordinator coordinator, WorkerLease lease, ILogger<MirrorSnapshotExecutor> logger)
{
    private const int PublishStep = 2;
    private const string ConversionVersion = "mirror-snapshot-v1";

    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest claimed, CancellationToken ct = default)
    {
        var range = claimed.Mode == "reconcile" ? ReadRange(claimed.Parameters) : null;
        var operation = range is null ? "snapshot" : "reconcile";
        var batchId = BatchCoordinator.PlanId(claimed.RequestId, PublishStep, 1);
        if (await coordinator.TryGetCommittedAsync(batchId, ct) is { } committed)
        {
            return ExecutorOutcome.Succeeded(committed.Counts);
        }

        if (string.IsNullOrWhiteSpace(options.LegacyMySqlConnectionString))
        {
            throw new ControlException(ControlErrors.Unavailable, "缺少 MySQL 源连接串");
        }

        var sourceOptions = new MySqlConnectionStringBuilder(options.LegacyMySqlConnectionString)
        {
            AllowZeroDateTime = true,
            ConvertZeroDateTime = false,
            CharacterSet = "utf8mb4",
        };
        var table = claimed.SourceTable ?? throw new ControlException(ControlErrors.Invalid, "镜像作业缺少源表");
        _ = MirrorSync.Guard(table);
        if (string.IsNullOrEmpty(sourceOptions.Database))
        {
            throw new ControlException(ControlErrors.Invalid, "MySQL 连接串缺少镜像源库");
        }

        // 关闭连接即回收本尝试的私有装载表，含异常和接管路径。
        var dedicated = new ControlDatabase(new NpgsqlConnectionStringBuilder(database.ConnectionString)
        {
            Pooling = false,
        }.ConnectionString);
        await using var pg = await dedicated.OpenAsync(ct);
        await CdcStore.RejectOrdinaryWriterAsync(pg, table, ct);

        MirrorSnapshotPublisher publisher;
        (long Valid, long Bad, bool Canceled) loaded;
        await using (var mysql = new MySqlConnection(sourceOptions.ConnectionString))
        {
            await mysql.OpenAsync(ct);
            await using var sourceTx = await mysql.BeginTransactionAsync(IsolationLevel.RepeatableRead, isReadOnly: true, ct);
            var source = await MirrorSnapshotSource.ReadAsync(mysql, sourceTx, sourceOptions.Database, table, ct);
            if (range is not null && source.IntegralKey is null)
            {
                throw new ControlException(ControlErrors.Invalid, "定向补读要求源表具有单列整数主键");
            }

            publisher = new MirrorSnapshotPublisher(source, range);
            await publisher.ValidateLineageAsync(pg, null, claimed, null, ct);
            await publisher.FreezeSourceAsync(pg, claimed, ct);
            loaded = await source.LoadAsync(mysql, sourceTx, pg, range, Math.Clamp(options.BatchSize, 1, 2_000),
                () => lease.IsCancelRequestedAsync(claimed.RequestId, ct), ct);
            await sourceTx.CommitAsync(ct);
        }

        if (loaded.Canceled || await lease.IsCancelRequestedAsync(claimed.RequestId, ct))
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }

        var digest = await publisher.DigestSourceAsync(pg, ct);
        if (digest.Segments.Values.Sum(segment => segment.Rows) != loaded.Valid)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"快照私有装载行数与摘要不一致：{table}");
        }

        var checkpointKey = $"{claimed.CheckpointKey}/{operation}";
        var checkpoint = await store.GetCheckpointAsync(checkpointKey, pg, ct);
        var attempt = claimed with { CheckpointKey = checkpointKey, Checkpoint = checkpoint, Segment = operation };
        var next = checked(checkpoint + 1);
        await coordinator.EnsurePlanAsync(attempt, PublishStep, 1, checkpoint, next, ConversionVersion, ct);

        BatchResult published;
        try
        {
            published = await coordinator.ExecuteOnConnectionAsync(pg, batchId, attempt, next, null, digest.Value,
                async (conn, tx, token) =>
                {
                    var counts = await publisher.PublishAsync(conn, tx, attempt, batchId, loaded.Valid, loaded.Bad, digest, token);
                    if (options.SyncDeviceOnlineState && range is null && loaded.Bad == 0
                        && sourceOptions.Database == options.LegacySensorDatabase)
                    {
                        await CatalogSeeder.RefreshOnlineStateAsync(conn, tx, table, token);
                    }
                    return counts;
                }, ct);
        }
        catch (NpgsqlException ex) when (ex.IsTransient)
        {
            // 提交结果不明时先用新连接查已提交证据，再由 Worker 决定是否重试。
            published = await coordinator.TryGetCommittedAsync(batchId, ct) ?? throw new ControlException(
                ControlErrors.Unavailable, $"快照批次 {batchId} 尚无提交证据，等待重建私有快照");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.RaiseException
            && (ex.MessageText == "request-cancel-requested" || ex.MessageText == "request-not-running:cancel-requested"))
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }

        logger.LogInformation("镜像 {Table} {Operation} 已发布，批次 {BatchId}，有效 {Valid}，隔离 {Quarantined}",
            table, operation, batchId, published.Counts.Scanned - published.Counts.Quarantined, published.Counts.Quarantined);
        return ExecutorOutcome.Succeeded(published.Counts);
    }

    private static MirrorSnapshotRange ReadRange(JsonElement parameters)
    {
        if (parameters.ValueKind != JsonValueKind.Object
            || !parameters.TryGetProperty("fromId", out var first) || first.ValueKind != JsonValueKind.Number
            || !parameters.TryGetProperty("toId", out var last) || last.ValueKind != JsonValueKind.Number
            || !first.TryGetInt64(out var fromId) || !last.TryGetInt64(out var toId) || fromId > toId)
        {
            throw new ControlException(ControlErrors.Invalid, "定向补读需要有效的 fromId、toId（包含两端）");
        }

        return new MirrorSnapshotRange(fromId, toId);
    }
}
