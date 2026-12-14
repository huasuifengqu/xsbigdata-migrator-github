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
        var expectedUpdates = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["$sensorReadings"] = (int)Math.Clamp(60L * config.GetValue("Migrator:StagnationThresholdMinutes", 30), 0, int.MaxValue),
        };
        foreach (var job in config.GetSection("Control:Health:ExpectedUpdateSeconds").GetChildren())
        {
            if (int.TryParse(job.Value, out var seconds))
            {
                expectedUpdates[job.Key] = Math.Max(0, seconds);
            }
        }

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
            CdcMySqlConnectionString = config["Control:Cdc:ConnectionString"] ?? string.Empty,
            CdcMaxTransactionRows = config.GetValue("Control:Cdc:MaxTransactionRows", 20_000),
            LegacyMySqlConnectionString = config["Control:LegacyMySqlConnectionString"]
                ?? config.GetConnectionString("LegacyMySql")
                ?? string.Empty,
            LegacySensorDatabase = config["Control:LegacySensorDatabase"] ?? "kyzhty_new",
            SyncDeviceOnlineState = config.GetValue("Control:SyncDeviceOnlineState", false),
            LegacySensorTable = config["Control:LegacySensorTable"] ?? "yw_c_sensordata_tbl",
            LegacyHistoryFrontDatabase = config["Control:LegacyHistoryFrontDatabase"] ?? "kyzhty",
            PartitionApiBaseUrl = config["Control:PartitionApiBaseUrl"] ?? string.Empty,
            PartitionApiKey = config["Control:PartitionApiKey"] ?? string.Empty,
            HealthProbeTimeoutSeconds = Math.Clamp(config.GetValue("Control:Health:ProbeTimeoutSeconds", 5), 1, 30),
            HealthPollSeconds = Math.Clamp(config.GetValue("Control:Health:PollSeconds", 30), 10, 3600),
            ValveRelayEnabled = config.GetValue("Control:Valve:Enabled", false),
            ValveRelayMode = config["Control:Valve:Mode"] ?? "auto",
            ValvePollInterval = TimeSpan.FromSeconds(Math.Clamp(config.GetValue("Control:Valve:PollSeconds", 5), 1, 300)),
            ValveReceiptTimeout = TimeSpan.FromSeconds(Math.Clamp(config.GetValue("Control:Valve:ReceiptTimeoutSeconds", 120), 5, 86_400)),
            ValveBatchSize = Math.Clamp(config.GetValue("Control:Valve:BatchSize", 20), 1, 200),
            ValveMaxAttempts = Math.Clamp(config.GetValue("Control:Valve:MaxAttempts", 5), 1, 50),
            ExpectedUpdateSeconds = expectedUpdates,
        };

        services.AddSingleton(options);
        services.AddSingleton(new ControlDatabase(options.ConnectionString));
        services.AddSingleton<ControlStore>();
        services.AddSingleton<ControlAccounts>();
        services.AddSingleton<JobConfigurationService>();
        services.AddSingleton<RequestService>();
        services.AddSingleton<SchedulerService>();
        services.AddSingleton<WorkerLease>();
        services.AddSingleton<BatchCoordinator>();
        services.AddSingleton<MirrorIncrementalExecutor>();
        services.AddSingleton<MirrorSnapshotExecutor>();
        services.AddSingleton<MirrorCdcExecutor>();
        services.AddSingleton<SensorLiveExecutor>();
        services.AddSingleton<SensorMapExecutor>();
        services.AddSingleton<SensorReplayExecutor>();
        services.AddSingleton<ImportPublicationExecutor>();
        services.AddSingleton<LegacyImportService>();
        services.AddSingleton<PartitionRequester>();
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton<JobHealthService>();
        services.AddSingleton<JobHealthAlerts>();
        services.AddSingleton<Valve.ValveCommandRelayStore>();
        return services;
    }
}
