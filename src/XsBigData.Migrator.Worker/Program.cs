using XsBigData.Migrator.Control;
using XsBigData.Migrator.Worker;

// S1-02 ETL Worker 独立宿主:只装配调度、领取与执行器,不读取 Web 密钥、不启动 Relay。
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
builder.Services.AddHostedService<WorkerLoop>();
await builder.Build().RunAsync();
