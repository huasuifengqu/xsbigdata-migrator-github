using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using XsBigData.Migrator.Control.Executors;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 控制面共享装配(S1-02):Web/CLI/Worker/Relay 都只注册应用层,ETL/Relay 消费者由各自宿主装配。
/// </summary>
public static class ControlServiceCollectionExtensions
{
    public static IServiceCollection AddControlCore(this IServiceCollection services, IConfiguration config)
    {
        var options = new ControlOptions
        {
            ConnectionString = config["Control:ConnectionString"] ?? config.GetConnectionString("Default") ?? string.Empty,
            WorkerInstanceId = config["Control:WorkerInstanceId"] ?? string.Empty,
            LeaseDuration = TimeSpan.FromSeconds(config.GetValue("Control:LeaseSeconds", 60)),
            HeartbeatInterval = TimeSpan.FromSeconds(config.GetValue("Control:HeartbeatSeconds", 20)),
            ClaimPollInterval = TimeSpan.FromSeconds(config.GetValue("Control:ClaimPollSeconds", 2)),
            BatchSize = config.GetValue("Control:BatchSize", 5_000),
            OverlapIds = config.GetValue("Control:OverlapIds", 1_000L),
            LegacyReadSlots = config.GetValue("Control:LegacyReadSlots", 1),
            MigrateOnStart = config.GetValue("Control:MigrateOnStart", true),
            LegacyMySqlConnectionString = config["Control:LegacyMySqlConnectionString"]
                ?? config.GetConnectionString("LegacyMySql")
                ?? string.Empty,
            LegacySensorDatabase = config["Control:LegacySensorDatabase"] ?? "kyzhty_new",
            LegacySensorTable = config["Control:LegacySensorTable"] ?? "yw_c_sensordata_tbl",
            PartitionApiBaseUrl = config["Control:PartitionApiBaseUrl"] ?? string.Empty,
            PartitionApiKey = config["Control:PartitionApiKey"] ?? string.Empty,
        };

        services.AddSingleton(options);
        services.AddSingleton(new ControlDatabase(options.ConnectionString));
        services.AddSingleton<ControlStore>();
        services.AddSingleton<RequestService>();
        services.AddSingleton<SchedulerService>();
        services.AddSingleton<WorkerLease>();
        services.AddSingleton<BatchCoordinator>();
        services.AddSingleton<MirrorIncrementalExecutor>();
        services.AddSingleton<SensorLiveExecutor>();
        services.AddSingleton<LegacyImportService>();
        services.AddSingleton<PartitionRequester>();
        return services;
    }
}
