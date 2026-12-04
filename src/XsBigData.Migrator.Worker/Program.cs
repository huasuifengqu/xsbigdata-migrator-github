using XsBigData.Migrator.Control;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Worker;

// S1-02 ETL Worker 独立宿主:只装配调度、领取与执行器,不读取 Web 密钥、不启动 Relay。
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
MigratorMetrics.AddControlMetrics(builder.Services, builder.Configuration, "xsbigdata-migrator-worker");
builder.Services.AddHostedService<WorkerLoop>();
builder.Services.AddHostedService<WorkerHealthMonitor>();
await builder.Build().RunAsync();
