using Microsoft.Extensions.Hosting;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Infrastructure;

// S1-02 Relay 独立宿主:独立身份/连接池/心跳;阶段 1 只提供可启动的空队列路径,
// 设备派发与回执协议由 S4-02 接入。
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
MigratorMetrics.AddControlMetrics(builder.Services, builder.Configuration, "xsbigdata-migrator-relay");
builder.Services.AddHostedService<RelayLoop>();
await builder.Build().RunAsync();

internal sealed class RelayLoop(ControlOptions options, ControlDatabase database, WorkerLease lease)
    : BackgroundService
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

        while (!stoppingToken.IsCancellationRequested)
        {
            await lease.HeartbeatAsync("relay", stoppingToken);
            MigratorMetrics.RecordRelayHeartbeat();
            await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
        }
    }
}
