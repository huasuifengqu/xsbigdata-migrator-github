using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.Control.Valve;

/// <summary>
/// Relay 阀门派发循环(S4-02):登记意图 → 派发 → 回执 → 超时收敛 → 观测。
/// 双实例可同时运行:互斥只靠“唯一发送资格 + 老库幂等收件表”,不依赖全局锁,
/// 因此接管演练能直接验证竞争行为。
/// 默认关闭(Control:Valve:Enabled=false):切窗前的新 Relay 只上报心跳,
/// 避免与旧 ETL 同时派发;S4-03 演练与 S4-04 切换时显式开启。
/// </summary>
public sealed class ValveCommandRelay(
    ValveCommandRelayStore store,
    ControlOptions options,
    WorkerLease lease,
    ILogger<ValveCommandRelay> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!options.ValveRelayEnabled)
        {
            logger.LogInformation("阀门派发未启用(Control:Valve:Enabled=false)，仅上报 Relay 心跳");
            await HeartbeatOnlyAsync(stoppingToken);
            return;
        }

        logger.LogInformation(
            "阀门派发已启动:模式 {Mode}、轮询 {Seconds}s、回执窗口 {Timeout}s",
            options.ValveRelayMode, options.ValvePollInterval.TotalSeconds, options.ValveReceiptTimeout.TotalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var mode = await store.ResolveModeAsync(stoppingToken);
                await store.CreateIntentsAsync(mode, stoppingToken);
                await store.DispatchAsync(stoppingToken);
                await store.CollectReceiptsAsync(stoppingToken);
                await store.SweepTimeoutsAsync(stoppingToken);
                await store.ReadStatsAsync(stoppingToken);
                await lease.HeartbeatAsync("relay", stoppingToken);
                MigratorMetrics.RecordRelayHeartbeat();
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // 单轮异常不终止 Relay:老库/PG 抖动下一轮重试;保守路径的结果不明已按意图挂起。
                logger.LogError(ex, "阀门派发本轮异常，{Seconds}s 后重试", options.ValvePollInterval.TotalSeconds);
            }

            try
            {
                await Task.Delay(options.ValvePollInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task HeartbeatOnlyAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await lease.HeartbeatAsync("relay", stoppingToken);
                MigratorMetrics.RecordRelayHeartbeat();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Relay 心跳失败，10s 后重试");
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }
}
