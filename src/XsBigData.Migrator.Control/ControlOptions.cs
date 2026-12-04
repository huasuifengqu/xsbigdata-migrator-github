namespace XsBigData.Migrator.Control;

/// <summary>
/// 控制面运行参数(单一真源)。默认值面向本地/单机部署,生产按宿主分别配置。
/// </summary>
public sealed record ControlOptions
{
    public const string SectionName = "Control";

    /// <summary>控制库连接串(PG;与目标数据同库,不同 schema/角色)。</summary>
    public string ConnectionString { get; init; } = string.Empty;

    /// <summary>Worker 实例标识;空 = 主机名 + 进程号。</summary>
    public string WorkerInstanceId { get; init; } = string.Empty;

    /// <summary>租约时长(PG 时钟)。</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>续租间隔。</summary>
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>领取轮询间隔。</summary>
    public TimeSpan ClaimPollInterval { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>单页行数。</summary>
    public int BatchSize { get; init; } = 5_000;

    /// <summary>增量重叠回读窗口(源键段)。</summary>
    public long OverlapIds { get; init; } = 1_000;

    /// <summary>旧库读取配额:每实例并发槽(阶段 1 固定 1)。</summary>
    public int LegacyReadSlots { get; init; } = 1;

    /// <summary>启动时自动执行迁移(仅迁移角色/开发环境);生产建议 false 并单独执行。</summary>
    public bool MigrateOnStart { get; init; } = true;

    /// <summary>主系统内部分区补建入口基址(空 = 不请求,缺分区即等待)。</summary>
    public string PartitionApiBaseUrl { get; init; } = string.Empty;

    /// <summary>分区补建内部密钥(与主系统 Etl:PartitionApiKey 一致)。</summary>
    public string PartitionApiKey { get; init; } = string.Empty;

    /// <summary>老库连接串(Worker 专用只读身份)。</summary>
    public string CdcMySqlConnectionString { get; init; } = string.Empty;

    public int CdcMaxTransactionRows { get; init; } = 20_000;

    public string LegacyMySqlConnectionString { get; init; } = string.Empty;

    /// <summary>传感器活表所在库(默认老库现役库)。</summary>
    public string LegacySensorDatabase { get; init; } = "kyzhty_new";

    /// <summary>传感器活表表名。</summary>
    public string LegacySensorTable { get; init; } = "yw_c_sensordata_tbl";

    public string LegacyHistoryFrontDatabase { get; init; } = "kyzhty";

    public int HealthProbeTimeoutSeconds { get; init; } = 5;

    public int HealthPollSeconds { get; init; } = 30;

    public IReadOnlyDictionary<string, int> ExpectedUpdateSeconds { get; init; } =
        new Dictionary<string, int>(StringComparer.Ordinal) { ["$sensorReadings"] = 1800 };

    public string ResolvedInstanceId => string.IsNullOrWhiteSpace(WorkerInstanceId)
        ? $"{Environment.MachineName}:{Environment.ProcessId}"
        : WorkerInstanceId;
}
