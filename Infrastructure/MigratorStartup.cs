using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Services;

namespace XsBigData.Migrator.Infrastructure;

/// <summary>
/// 服务模式与 CLI 模式共用的装配单源(审查 N-12:CLI 原先手工 new ServiceCollection 重复装配
/// "SQLite 工厂 + JobStore",与 Web 侧注册必然漂移)。两入口都走 AddMigratorCore:
/// 服务模式再叠加 Razor/认证/转发头等 Web 专属注册;CLI 以 ValidateOnBuild 构建校验。
/// MigratorOptions 走 Bind + ValidateDataAnnotations(配错启动即失败,审查 N-5)。
/// </summary>
public static class MigratorStartup
{
    public static IServiceCollection AddMigratorCore(this IServiceCollection services, IConfiguration config)
    {
        services.AddOptions<MigratorOptions>()
            .Bind(config.GetSection(MigratorOptions.SectionName))
            .ValidateDataAnnotations();

        // SQLite(Migrator 私有:users/audit_log/sync_jobs)—— EnsureCreated,无迁移。
        // C-P1-9:库文件固定放部署目录(AppContext.BaseDirectory)
        services.AddDbContextFactory<MigratorDbContext>(o =>
            o.UseSqlite($"Data Source={Path.Combine(AppContext.BaseDirectory, "migrator.db")}"));

        // P-8:种子导入路径与 CLI 动词共用同一 Migrator:JobsPath 解析结果
        services.AddSingleton(sp => new JobStore(
            sp.GetRequiredService<IDbContextFactory<MigratorDbContext>>(),
            config["Migrator:JobsPath"] ?? SyncJobConfig.DefaultPath));

        // 技术债清单 3.5(A-16 剩余):时间源接口化——时间敏感判定经注入的 TimeProvider 取北京墙钟
        services.AddSingleton<TimeProvider>(BeijingTimeProvider.Instance);

        // 同步引擎与导入器(原静态类,N-5/N-10:实例化以注入 Options 与 ILogger)
        services.AddSingleton<MirrorSync>();
        services.AddSingleton<SensorReadingPipeline>();
        services.AddSingleton<CensusImporter>();
        services.AddSingleton<CatalogSeeder>();

        // daemon 注册为单例供 ManualRunner 注入,再挂成 HostedService(服务模式 Program 负责 AddHostedService)
        services.AddSingleton<SyncDaemonService>();

        // 审查 N-28:最小 OTel 指标——Meter "XsBigData.Migrator"(导入行数/隔离行数/作业耗时/连败)
        // + .NET 运行时计数;OTLP 外发仅在配置 Migrator:OtlpEndpoint 后激活,默认零网络行为
        var otlpEndpoint = config["Migrator:OtlpEndpoint"];
        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService("xsbigdata-migrator"))
            .WithMetrics(m =>
            {
                m.AddMeter(MigratorMetrics.MeterName);
                m.AddRuntimeInstrumentation();
                if (!string.IsNullOrWhiteSpace(otlpEndpoint))
                {
                    m.AddOtlpExporter(o => o.Endpoint = new Uri(otlpEndpoint));
                }
            });

        return services;
    }

    /// <summary>跨进程契约的启动期接线(QuarantineSql 过滤上界 = 分区视野 + 1 个月安全带,审查 B-4)。
    /// 原 SensorReadingPipeline 静态属性搬运随 N-5 实例化移除,由容器解析后的 options 驱动。</summary>
    public static void WireCrossProcessContracts(IServiceProvider services)
    {
        var options = services.GetRequiredService<IOptions<MigratorOptions>>().Value;
        Contracts.QuarantineSql.UpperBoundAheadMonths = options.CreateAheadMonths + 1;
    }
}
