using System.Data;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control.Executors.Cdc;

namespace XsBigData.Migrator.Control.Executors;

public sealed class MirrorCdcExecutor(ControlDatabase database, ControlOptions options, ControlStore control,
    BatchCoordinator batches, WorkerLease lease, ILogger<MirrorCdcExecutor> logger)
{
    private const int BaselineStep = 3;
    private const int TransactionStep = 4;

    private sealed record LoadedTable(MirrorSnapshotSource Source, MirrorSnapshotPublisher Publisher,
        long Valid, long Bad, MirrorSnapshotPublisher.Digest Digest);

    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest request, CancellationToken ct)
    {
        var history = new CdcStore(database);
        var tables = CdcJob.Tables(request.SourceTable);
        var checkpointKey = $"{request.CheckpointKey}/cdc";
        request = request with { CheckpointKey = checkpointKey, Segment = "cdc" };
        var state = await history.ReadAsync(request.RequestId, ct);
        if (state?.Epoch > request.SourceEpoch || (state?.Epoch == request.SourceEpoch && state.Policy == "paused"))
        {
            throw new ControlException(ControlErrors.NeedsReconciliation,
                state.Reason ?? "CDC 源世代已变更，请重新确认基线");
        }

        var active = state?.Epoch == request.SourceEpoch && state.Policy == "cdc";
        CdcHead? observed = null;
        try
        {
            await using var metadata = string.IsNullOrWhiteSpace(options.CdcMySqlConnectionString)
                ? null : new MySqlConnection(CdcSource.ConnectionOptions(options.CdcMySqlConnectionString).ConnectionString);
            string? fallback = "未配置专用 CDC 连接，使用周期快照";
            if (metadata is not null)
            {
                try
                {
                    await metadata.OpenAsync(ct);
                    fallback = await CdcSource.CheckCapabilitiesAsync(metadata, tables, ct);
                }
                catch (MySqlException ex) when (!active && ex.Number is 1044 or 1045 or 1142 or 1227)
                {
                    fallback = $"CDC 账号缺少源读取或复制权限（MySQL {ex.Number}）";
                }
            }

            if (active && fallback is not null)
            {
                throw new CdcPauseException(fallback);
            }

            var total = BatchCounts.Empty;
            if (!active)
            {
                var baseline = await BootstrapAsync(request, state, tables, metadata, fallback, ct);
                if (baseline.Status == AttemptStatus.Canceled)
                {
                    return baseline;
                }

                total = baseline.Counts;
                state = await history.ReadAsync(request.RequestId, ct);
                if (state?.Policy != "cdc")
                {
                    return ExecutorOutcome.Succeeded(total);
                }

                active = true;
            }

            observed = await CdcSource.ReadHeadAsync(metadata!, ct);
            var applied = await CatchUpAsync(history, request, state!, tables, metadata!, observed, ct);
            return applied with { Counts = total.Add(applied.Counts) };
        }
        catch (CdcPauseException ex)
        {
            await history.RecordStatusAsync(request, observed, ex.Message, null, ct);
            throw new ControlException(ControlErrors.NeedsReconciliation, ex.Message);
        }
        catch (InvalidOperationException ex) when (observed is not null
            && (ex.Message.StartsWith("Event stream", StringComparison.Ordinal)
                || ex.Message.StartsWith("Unexpected row event", StringComparison.Ordinal)))
        {
            const string reason = "源端中断或拒绝了 binlog 流，无法证实连续性";
            await history.RecordStatusAsync(request, observed, reason, null, ct);
            throw new ControlException(ControlErrors.NeedsReconciliation, reason);
        }
        catch (MySqlException ex) when (active && ex.Number is 1044 or 1045 or 1142 or 1227 or 1373)
        {
            var reason = $"CDC 源权限或日志不可用（MySQL {ex.Number}）";
            await history.RecordStatusAsync(request, observed, reason, null, ct);
            throw new ControlException(ControlErrors.NeedsReconciliation, reason);
        }
        catch (MySqlException ex) when (active && ex.Number is 1049 or 1054 or 1146)
        {
            var reason = $"CDC 源库或源表结构已变化（MySQL {ex.Number}）";
            await history.RecordStatusAsync(request, observed, reason, null, ct);
            throw new ControlException(ControlErrors.NeedsReconciliation, reason);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.RaiseException
            && (ex.MessageText == "request-cancel-requested" || ex.MessageText == "request-not-running:cancel-requested"))
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }
    }

    private async Task<ExecutorOutcome> BootstrapAsync(ClaimedRequest request, CdcState? previous,
        string[] tables, MySqlConnection? metadata, string? fallback, CancellationToken ct)
    {
        var batchId = BatchCoordinator.PlanId(request.RequestId, BaselineStep, 1);
        if (await batches.TryGetCommittedAsync(batchId, ct) is { } recorded)
        {
            return ExecutorOutcome.Succeeded(recorded.Counts);
        }

        var snapshotConnection = fallback is null ? options.CdcMySqlConnectionString : options.LegacyMySqlConnectionString;
        if (string.IsNullOrWhiteSpace(snapshotConnection))
        {
            throw new ControlException(ControlErrors.Unavailable, "缺少快照回退使用的 MySQL 只读连接");
        }

        var dedicated = new ControlDatabase(new NpgsqlConnectionStringBuilder(database.ConnectionString) { Pooling = false }.ConnectionString);
        await using var pg = await dedicated.OpenAsync(ct);
        await using var source = new MySqlConnection(CdcSource.ConnectionOptions(snapshotConnection).ConnectionString);
        await source.OpenAsync(ct);
        CdcHead? anchor = null;
        string? anchorSignature = null;
        MySqlTransaction readView;
        if (fallback is null)
        {
            // 保留原有 SQL 连接持有全局读锁，单独的连接建立 InnoDB 一致性视图。
            await MySqlExecuteAsync(metadata!, "SET SESSION lock_wait_timeout = 5", ct);
            await MySqlExecuteAsync(metadata!, "FLUSH TABLES WITH READ LOCK", ct);
            try
            {
                anchor = await CdcSource.ReadHeadAsync(metadata!, ct);
                anchorSignature = await CdcSource.FileSignatureAsync(metadata!, anchor.Position.File, ct);
                readView = await CdcSource.StartAnchoredSnapshotAsync(source, tables, anchor, ct);
            }
            finally
            {
                await MySqlExecuteAsync(metadata!, "UNLOCK TABLES", CancellationToken.None);
            }
        }
        else
        {
            readView = await source.BeginTransactionAsync(IsolationLevel.RepeatableRead, isReadOnly: true, ct);
        }

        await using var sourceTx = readView;
        var uuid = await CdcSource.UuidAsync(source, sourceTx, ct);
        var loadedTables = new List<LoadedTable>(tables.Length);
        var signatures = new Dictionary<string, MirrorSourceSignature>(StringComparer.Ordinal);
        for (var i = 0; i < tables.Length; i++)
        {
            var descriptor = await MirrorSnapshotSource.ReadAsync(source, sourceTx, source.Database, tables[i], ct);
            descriptor = descriptor with { StageSuffix = $"_cdc{i}" };
            if (previous?.Epoch == request.SourceEpoch && (previous.Uuid != uuid || previous.Database != source.Database
                || !previous.Tables.TryGetValue(descriptor.Table, out var prior) || !prior.Matches(descriptor.Signature)))
            {
                throw new CdcPauseException($"周期快照的源身份已变化：{descriptor.Table}；需要新源世代");
            }

            if (fallback is null && await CdcSource.ReadTableAsync(source, sourceTx, descriptor, ct) is null)
            {
                fallback = $"表 {descriptor.Table} 的主键或列类型尚不支持无损行日志解码";
            }

            signatures.Add(descriptor.Table, descriptor.Signature);
            var publisher = new MirrorSnapshotPublisher(descriptor, null);
            var loaded = await descriptor.LoadAsync(source, sourceTx, pg, null, Math.Clamp(options.BatchSize, 1, 2_000),
                () => lease.IsCancelRequestedAsync(request.RequestId, ct), ct);
            if (loaded.Canceled)
            {
                return ExecutorOutcome.Canceled(BatchCounts.Empty);
            }

            if (loaded.Bad > 0)
            {
                fallback ??= $"表 {descriptor.Table} 的基线包含不能无损转换的行";
            }

            var digest = await publisher.DigestSourceAsync(pg, ct);
            if (digest.Segments.Values.Sum(segment => segment.Rows) != loaded.Valid)
            {
                throw new CdcPauseException($"表 {descriptor.Table} 的快照装载计数与摘要不一致");
            }

            loadedTables.Add(new LoadedTable(descriptor, publisher, loaded.Valid, loaded.Bad, digest));
        }

        await sourceTx.CommitAsync(ct);
        await WorkerFaults.TriggerAsync("cdc-baseline-loaded", ct);
        if (await lease.IsCancelRequestedAsync(request.RequestId, ct))
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }

        // 确认快照装载期间起始日志仍保留。不能接续的基线不会发布为 CDC。
        CdcHead? observed = fallback is null ? await CdcSource.ReadHeadAsync(metadata!, ct) : null;
        var start = fallback is null ? anchor!.Position : null;
        if (observed is not null && start is not null)
        {
            if (anchor!.Uuid != observed.Uuid || observed.Uuid != uuid)
            {
                throw new CdcPauseException("初始快照期间源实例已切换");
            }

            _ = observed.Remaining(start);
            if (anchorSignature != await CdcSource.FileSignatureAsync(metadata!, start.File, ct))
            {
                throw new CdcPauseException($"初始快照期间的日志文件身份已变化：{start.File}");
            }
        }

        var checkpoint = await control.GetCheckpointAsync(request.CheckpointKey, pg, ct);
        await batches.EnsurePlanAsync(request, BaselineStep, 1, checkpoint, checked(checkpoint + 1), "cdc-baseline-v1", ct);
        var result = await batches.ExecuteOnConnectionAsync(pg, batchId, request, checkpoint + 1, null, null,
            async (conn, tx, token) =>
            {
                await SetLockTimeoutAsync(conn, tx, token);
                await CdcStore.RegisterTargetsAsync(conn, tx, request.RequestId, tables, token);
                var results = new List<MirrorSnapshotPublisher.CdcBaselineResult>();
                foreach (var table in loadedTables)
                {
                    results.Add(await table.Publisher.PublishCdcBaselineAsync(conn, tx, request, batchId,
                        table.Valid, table.Bad, table.Digest, token));
                }

                await CdcStore.BaselineAsync(conn, tx, request, batchId, uuid, source.Database, fallback, start,
                    start is null ? null : anchorSignature, observed, results, signatures, token);
                return results.Aggregate(BatchCounts.Empty, (counts, table) => counts.Add(table.Counts));
            }, ct);
        logger.LogInformation("CDC 作业 {Job} 已发布 {Policy}，批次 {BatchId}，原因 {Reason}",
            request.JobKey, fallback is null ? "基线" : "回退快照", batchId, fallback);
        return ExecutorOutcome.Succeeded(result.Counts);
    }

    private async Task<ExecutorOutcome> CatchUpAsync(CdcStore history, ClaimedRequest request, CdcState state,
        string[] tables, MySqlConnection metadata, CdcHead observed, CancellationToken ct)
    {
        var start = state.Position ?? throw new CdcPauseException("CDC 缺少可信的已提交位点");
        if (state.Uuid != observed.Uuid || state.Database != metadata.Database)
        {
            throw new CdcPauseException("CDC 源 UUID 或库名已切换，保留此前的可信位点");
        }

        _ = observed.Remaining(start);
        var signature = await CdcSource.FileSignatureAsync(metadata, start.File, ct);
        if (!string.Equals(state.FileSignature, signature, StringComparison.Ordinal))
        {
            throw new CdcPauseException($"binlog 文件身份已变化：{start.File}");
        }

        if (state.Boundary is { } previous
            && previous.Signature != await CdcSource.CommitSignatureAsync(metadata, start, previous.Start, ct))
        {
            throw new CdcPauseException($"原提交的日志边界已改写：{start.File}:{start.Offset}");
        }

        var upper = await history.FreezeWindowAsync(request, observed, ct);
        var window = observed with { Position = upper };
        _ = window.Remaining(start);
        var mappings = new Dictionary<string, CdcTable>(StringComparer.Ordinal);
        var sourceOptions = CdcSource.ConnectionOptions(options.CdcMySqlConnectionString);
        await using var source = new MySqlConnection(sourceOptions.ConnectionString);
        await source.OpenAsync(ct);
        await using var view = await source.BeginTransactionAsync(IsolationLevel.RepeatableRead, isReadOnly: true, ct);
        foreach (var table in tables)
        {
            MirrorSnapshotSource current;
            try
            {
                current = await MirrorSnapshotSource.ReadAsync(source, view, source.Database, table, ct);
            }
            catch (ControlException ex) when (ex.Code is ControlErrors.NotFound or ControlErrors.NeedsReconciliation)
            {
                throw new CdcPauseException($"CDC 源表结构或物理身份已变化：{table}。{ex.Message}");
            }

            if (!state.Tables.TryGetValue(table, out var prior) || !prior.Matches(current.Signature))
            {
                throw new CdcPauseException($"源表结构或物理身份已变化：{table}");
            }

            mappings.Add(table, await CdcSource.ReadTableAsync(source, view, current, ct)
                ?? throw new CdcPauseException($"表 {table} 已不满足行日志解码条件"));
        }

        await history.RecordStatusAsync(request, observed, null, observed.Remaining(start), ct);
        var seq = await history.CommittedCountAsync(request.RequestId, TransactionStep, ct);
        await using var pg = await database.OpenAsync(ct);
        var checkpoint = await control.GetCheckpointAsync(request.CheckpointKey, pg, ct);
        var cursor = start;
        var total = BatchCounts.Empty;
        await foreach (var transaction in CdcBinlog.ReadAsync(sourceOptions, window, start, mappings,
            Math.Clamp(options.CdcMaxTransactionRows, 1, 100_000), ct))
        {
            if (await lease.IsCancelRequestedAsync(request.RequestId, ct))
            {
                return ExecutorOutcome.Canceled(total);
            }

            if (cursor.File != transaction.Position.File)
            {
                signature = await CdcSource.FileSignatureAsync(metadata, transaction.Position.File, ct);
            }

            var boundary = transaction.CommitStart is { } commitStart
                ? new LogBoundary(commitStart, await CdcSource.CommitSignatureAsync(metadata, transaction.Position, commitStart, ct))
                : null;
            var next = checked(checkpoint + 1);
            var batchId = await batches.EnsurePlanAsync(request, TransactionStep, ++seq, checkpoint, next, "cdc-transaction-v1", ct);
            var result = await batches.ExecuteOnConnectionAsync(pg, batchId, request, next, null, null,
                async (conn, tx, token) =>
                {
                    await SetLockTimeoutAsync(conn, tx, token);
                    var rows = await CdcApply.ApplyAsync(conn, tx, transaction, token);
                    await CdcStore.AdvanceAsync(conn, tx, request, batchId, observed, cursor, transaction, signature, boundary, rows, token);
                    // 控制面沿用五类计数，删除也是目标变更；逐操作明细在 CDC 提交清单中单独保留。
                    return new BatchCounts(rows.Inserted + rows.Updated + rows.Deleted, rows.Inserted,
                        rows.Updated + rows.Deleted, 0, 0);
                }, ct);
            total = total.Add(result.Counts);
            checkpoint = result.CheckpointAfter;
            cursor = transaction.Position;
        }

        await view.CommitAsync(ct);
        return ExecutorOutcome.Succeeded(total);
    }

    private static async Task MySqlExecuteAsync(MySqlConnection conn, string sql, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand(sql, conn) { CommandTimeout = 10 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SetLockTimeoutAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SET LOCAL lock_timeout = '5s'", conn, tx);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
