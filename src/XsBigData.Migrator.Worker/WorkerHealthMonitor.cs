using XsBigData.Migrator.Control;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Worker;

internal sealed class WorkerHealthMonitor(WorkerLease lease, JobHealthAlerts alerts, ControlOptions options,
    TimeProvider clock, ILogger<WorkerHealthMonitor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var lastScan = DateTimeOffset.MinValue;
        using var ticks = new PeriodicTimer(TimeSpan.FromSeconds(10), clock);
        try
        {
            while (await ticks.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    await lease.HeartbeatAsync("etl", stoppingToken);
                    var now = clock.GetUtcNow();
                    if ((now - lastScan).TotalSeconds >= options.HealthPollSeconds)
                    {
                        lastScan = now;
                        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                        deadline.CancelAfter(TimeSpan.FromSeconds(options.HealthProbeTimeoutSeconds));
                        if (await alerts.ScanAsync(deadline.Token) is { } snapshot)
                        {
                            MigratorMetrics.RecordHealthSnapshot(snapshot.Select(job => (job.Kind, job.State,
                                job.OldestQueuedAt is { } queued ? (double?)Math.Max(0, (now - queued).TotalSeconds) : null)));
                        }
                    }
                }
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    MigratorMetrics.RecordHealthSnapshot([]);
                    logger.LogRedactedError(ex, "作业健康扫描失败");
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }
}
