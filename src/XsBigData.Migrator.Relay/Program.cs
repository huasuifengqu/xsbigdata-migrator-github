using Microsoft.Extensions.Hosting;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Control.Valve;
using XsBigData.Migrator.Infrastructure;

// S1-02 Relay 独立宿主:独立身份/连接池/心跳;S4-02 接入阀门派发与回执协议。
// 是否真正派发由 Control:Valve:Enabled 决定(默认关闭,切窗前只上报心跳)。
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
MigratorMetrics.AddControlMetrics(builder.Services, builder.Configuration, "xsbigdata-migrator-relay");
builder.Services.AddHostedService<ValveCommandRelay>();
var app = builder.Build();

var options = app.Services.GetRequiredService<ControlOptions>();
var database = app.Services.GetRequiredService<ControlDatabase>();
if (options.MigrateOnStart)
{
    await database.MigrateAsync();
}
else
{
    await database.VerifyVersionAsync(JobHealthService.RequiredSchemaVersion);
}

await app.RunAsync();
