using System.ComponentModel.DataAnnotations;

namespace XsBigData.Migrator.Infrastructure;

/// <summary>
/// 运行参数单一真源(审查 N-5:原 MirrorSync/SensorReadingPipeline 各持一份静态可变配置,
/// 启动时二次搬运,改配置不生效、单测需全局复位;ServiceCollection 装配缺失也无从 fail-fast)。
/// Bind + ValidateDataAnnotations + ValidateOnStart:配错直接启动失败,不带病运行。
/// </summary>
public sealed record MigratorOptions
{
    public const string SectionName = "Migrator";

    /// <summary>增量单批拉取行数(镜像与传感器管道共用)。</summary>
    [Range(1, 1_000_000)]
    public int BatchSize { get; init; } = 50_000;

    /// <summary>auto 模式下,估计行数不超过该值的表选全量刷,否则优先增量。</summary>
    [Range(1, 1_000_000_000)]
    public long FullRefreshRowLimit { get; init; } = 50_000;

    /// <summary>分区预建提前量(月),与 Api 侧 Partitioning:CreateAheadMonths 对齐。</summary>
    [Range(0, 120)]
    public int CreateAheadMonths { get; init; } = 3;

    /// <summary>daemon 调度巡检间隔(秒)。</summary>
    [Range(1, 86_400)]
    public int DaemonTickSeconds { get; init; } = 30;

    /// <summary>作业种子导入路径(sync-jobs.json,仅首播用;技术债清单 3.1/B-9 后真源在 SQLite 作业表)。</summary>
    public string JobsPath { get; init; } = SyncJobConfig.DefaultPath;

    /// <summary>停滞判定阈值(分钟):源端 MAX(ID)/时间超过该时长无推进 → 告警。</summary>
    [Range(1, 100_000)]
    public int StagnationThresholdMinutes { get; init; } = 30;

    /// <summary>告警静默窗口(分钟):同指纹告警的去重间隔。</summary>
    [Range(1, 100_000)]
    public int StagnationAlertCooldownMinutes { get; init; } = 60;

    /// <summary>
    /// 健康检查数据新鲜度阈值(分钟,审查 N-15):全部作业的 last_data_at 超过该时长未推进
    /// → /health 报 Degraded;0 = 关闭新鲜度判定(数据天然低频的部署可关闭)。
    /// </summary>
    [Range(0, 100_000)]
    public int HealthFreshnessMinutes { get; init; } = 1440;

    /// <summary>
    /// OTLP 指标外发端点(审查 N-28;如 http://collector:4317)。空 = 只注册 Meter 不外发,
    /// 接入 Prometheus/Collector 等后端时配置即可,代码零改动。
    /// </summary>
    public string? OtlpEndpoint { get; init; }
}
