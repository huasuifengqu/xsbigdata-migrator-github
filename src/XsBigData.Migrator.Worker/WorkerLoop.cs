using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Control.Executors;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Worker;

/// <summary>
/// S1-06/S1-02 Worker 循环:心跳、租约恢复、到期调度、领取与执行;续租与执行解耦。
/// 旧库读取配额由进程内槽位控制(阶段 1 默认每实例 1 槽)。
/// </summary>
public sealed class WorkerLoop(
    ControlOptions options,
    ControlDatabase database,
    SchedulerService scheduler,
    WorkerLease lease,
    MirrorIncrementalExecutor mirror,
    MirrorSnapshotExecutor snapshot,
    MirrorCdcExecutor cdc,
    SensorLiveExecutor sensor,
    SensorMapExecutor map,
    SensorReplayExecutor replay,
    ImportPublicationExecutor importer,
    ILogger<WorkerLoop> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (options.MigrateOnStart)
        {
            await database.MigrateAsync(stoppingToken);
        }
        else
        {
            await database.VerifyVersionAsync(JobHealthService.RequiredSchemaVersion, stoppingToken);
        }

        await lease.HeartbeatAsync("etl", stoppingToken);
        logger.LogInformation("ETL Worker {Instance} 启动:租约 {Lease}s,读取槽 {Slots}",
            options.ResolvedInstanceId, options.LeaseDuration.TotalSeconds, options.LegacyReadSlots);

        using var slots = new SemaphoreSlim(Math.Max(1, options.LegacyReadSlots));
        var lastRecover = DateTimeOffset.MinValue;
        var lastSchedule = DateTimeOffset.MinValue;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var now = DateTimeOffset.UtcNow;
                if ((now - lastRecover).TotalSeconds >= 10)
                {
                    var recovered = await lease.RecoverExpiredAsync(stoppingToken);
                    if (recovered > 0)
                    {
                        logger.LogWarning("接管 {Count} 个租约过期的尝试", recovered);
                    }

                    lastRecover = now;
                }

                if ((now - lastSchedule).TotalSeconds >= 2)
                {
                    await scheduler.ScanDueAsync(now, stoppingToken);
                    lastSchedule = now;
                }

                var claimed = await lease.ClaimAsync(stoppingToken);
                if (claimed is null)
                {
                    await Task.Delay(options.ClaimPollInterval, stoppingToken);
                    continue;
                }

                logger.LogInformation("领取请求 {Request}:作业 {Job},尝试 {Attempt}",
                    claimed.RequestId, claimed.JobKey, claimed.AttemptNo);
                await RunOneAsync(claimed, slots, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogRedactedError(ex, "Worker 本轮异常，退避后继续");
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task RunOneAsync(ClaimedRequest claimed, SemaphoreSlim slots, CancellationToken ct)
    {
        await slots.WaitAsync(ct);
        var started = Stopwatch.GetTimestamp();
        using var renewCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var renewTask = RenewLoopAsync(claimed.AttemptId, renewCts.Token);
        try
        {
            ExecutorOutcome outcome;
            try
            {
                outcome = claimed.Kind switch
                {
                    "mirror" when claimed.Mode is "auto" or "incremental" => await mirror.ExecuteAsync(claimed, ct),
                    "mirror" when claimed.Mode is "full" or "reconcile" => await snapshot.ExecuteAsync(claimed, ct),
                    "mirror" => throw new ControlException(ControlErrors.Invalid, $"镜像模式 {claimed.Mode} 尚未接入执行器"),
                    CdcJob.Kind => await cdc.ExecuteAsync(claimed, ct),
                    "sensor-pipeline" => await sensor.ExecuteAsync(claimed, ct),
                    "history" => await sensor.ExecuteHistoryAsync(claimed, ct),
                    "map" => await map.ExecuteAsync(claimed, ct),
                    "replay-quarantine" => await replay.ExecuteAsync(claimed, ct),
                    "seed-catalog" or "census" => await importer.ExecuteAsync(claimed, ct),
                    _ => throw new ControlException(ControlErrors.Invalid, $"尚未接入执行器的作业类型:{claimed.Kind}"),
                };
            }
            catch (ControlException ex) when (ex.Message.StartsWith("missing-partition:", StringComparison.Ordinal))
            {
                // 原请求保留已提交检查点，延后重新领取。
                logger.LogWarning("请求 {Request} 等待分区:{Message}", claimed.RequestId, ex.Message);
                await FinishObservedAsync(claimed, AttemptStatus.Interrupted, ex.Message, started, ct,
                    retryDelay: TimeSpan.FromSeconds(10));
                return;
            }
            catch (Exception ex) when ((claimed.Kind is CdcJob.Kind or "seed-catalog" or "census"
                    || (claimed.Kind == "mirror" && claimed.Mode is ("full" or "reconcile")))
                && claimed.AttemptNo < 4 && IsSnapshotRetryable(ex))
            {
                logger.LogWarning("请求 {Request} 的装载或发布暂时不可用，将重新领取", claimed.RequestId);
                await FinishObservedAsync(claimed, AttemptStatus.Interrupted, "snapshot-retry", started, ct,
                    retryDelay: TimeSpan.FromSeconds(claimed.AttemptNo * 5));
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                await FinishObservedAsync(claimed, AttemptStatus.Interrupted, "worker stopping", started, CancellationToken.None);
                throw;
            }
            catch (Exception ex)
            {
                var safe = ExceptionRedactor.Redact(ex.Message);
                await FinishObservedAsync(claimed, AttemptStatus.Failed, safe.Length <= 500 ? safe : safe[..500], started, ct);
                logger.LogRedactedError(ex, "请求 {0} 执行失败", claimed.RequestId);
                return;
            }

            await WorkerFaults.TriggerAsync("before-finalize", ct);
            await FinishObservedAsync(claimed, outcome.Status, outcome.Error, started, ct);
        }
        finally
        {
            renewCts.Cancel();
            try
            {
                await renewTask;
            }
            catch (OperationCanceledException)
            {
            }

            slots.Release();
        }
    }

    private async Task FinishObservedAsync(ClaimedRequest claimed, AttemptStatus status, string? error,
        long started, CancellationToken ct, TimeSpan? retryDelay = null)
    {
        if (!await lease.FinishAsync(claimed, status, error, ct, retryDelay: retryDelay))
        {
            logger.LogWarning("请求 {RequestId} 的尝试 {AttemptId} 已失去租约，终态未写入",
                claimed.RequestId, claimed.AttemptId);
            return;
        }

        var duration = Stopwatch.GetElapsedTime(started).TotalSeconds;
        var result = WorkerLease.AttemptText(status);
        MigratorMetrics.RecordAttempt(claimed.Kind, result, duration);
        logger.LogInformation("请求 {RequestId} 尝试 {AttemptId} 结束，状态 {Status}，耗时 {Seconds} 秒",
            claimed.RequestId, claimed.AttemptId, result, duration);
    }

    private static bool IsSnapshotRetryable(Exception error) => error switch
    {
        PostgresException { SqlState: PostgresErrorCodes.LockNotAvailable } => true,
        NpgsqlException ex => ex.IsTransient,
        MySqlException ex => ex.IsTransient,
        ControlException { Code: ControlErrors.Unavailable } => true,
        _ => false,
    };

    private async Task RenewLoopAsync(Guid attemptId, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(options.HeartbeatInterval, ct);
            if (!await lease.RenewAsync(attemptId, ct))
            {
                return;
            }
        }
    }
}
