using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Control.Executors;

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
    SensorLiveExecutor sensor,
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
            await database.VerifyVersionAsync(3, stoppingToken);
        }

        await lease.HeartbeatAsync("etl", stoppingToken);
        logger.LogInformation("ETL Worker {Instance} 启动:租约 {Lease}s,读取槽 {Slots}",
            options.ResolvedInstanceId, options.LeaseDuration.TotalSeconds, options.LegacyReadSlots);

        using var slots = new SemaphoreSlim(Math.Max(1, options.LegacyReadSlots));
        var lastRecover = DateTimeOffset.MinValue;
        var lastSchedule = DateTimeOffset.MinValue;
        var lastHeartbeat = DateTimeOffset.MinValue;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var now = DateTimeOffset.UtcNow;
                if ((now - lastHeartbeat).TotalSeconds >= 10)
                {
                    await lease.HeartbeatAsync("etl", stoppingToken);
                    lastHeartbeat = now;
                }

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
                logger.LogError(ex, "Worker 本轮异常,退避后继续");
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
        using var renewCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var renewTask = RenewLoopAsync(claimed.AttemptId, renewCts.Token);
        try
        {
            await WorkerFaults.TriggerAsync("after-read", ct);
            ExecutorOutcome outcome;
            try
            {
                outcome = claimed.Kind switch
                {
                    "mirror" => await mirror.ExecuteAsync(claimed, ct),
                    "sensor-pipeline" => await sensor.ExecuteAsync(claimed, ct),
                    _ => throw new ControlException(ControlErrors.Invalid, $"阶段 1 未实现的作业类型:{claimed.Kind}"),
                };
            }
            catch (ControlException ex) when (ex.Message.StartsWith("missing-partition:", StringComparison.Ordinal))
            {
                // 缺分区:保留已提交检查点,请求失败等待主系统补建(S1-08 适配器)
                logger.LogWarning("请求 {Request} 等待分区:{Message}", claimed.RequestId, ex.Message);
                await lease.FinishAsync(claimed, AttemptStatus.Failed, ex.Message, ct);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                await lease.FinishAsync(claimed, AttemptStatus.Interrupted, "worker stopping", CancellationToken.None);
                throw;
            }
            catch (Exception ex)
            {
                var brief = ex.Message.Length <= 500 ? ex.Message : ex.Message[..500];
                await lease.FinishAsync(claimed, AttemptStatus.Failed, brief, ct);
                logger.LogError(ex, "请求 {Request} 执行失败", claimed.RequestId);
                return;
            }

            await WorkerFaults.TriggerAsync("after-commit", ct);
            await WorkerFaults.TriggerAsync("before-finalize", ct);
            var finished = await lease.FinishAsync(claimed, outcome.Status, outcome.Error, ct);
            if (!finished)
            {
                logger.LogWarning("请求 {Request} 的尝试 {Attempt} 已失去租约,终态未写入",
                    claimed.RequestId, claimed.AttemptId);
            }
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

/// <summary>外部可触发的 Worker 故障点(测试用;生产未配置时零行为)。</summary>
public static class WorkerFaults
{
    public static async Task TriggerAsync(string point, CancellationToken ct)
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_POINT"), point,
                StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        var directory = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR")
            ?? Path.Combine(Path.GetTempPath(), "xsbigdata-faults");
        Directory.CreateDirectory(directory);
        await File.WriteAllTextAsync(Path.Combine(directory, point + ".ready"), DateTime.UtcNow.ToString("O"), ct);
        if (string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_MODE"), "throw",
                StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"模拟故障:{point}");
        }

        var go = Path.Combine(directory, point + ".go");
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while (!File.Exists(go))
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"故障点 {point} 等待外部放行超时");
            }

            await Task.Delay(100, ct);
        }
    }
}
