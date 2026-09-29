namespace XsBigData.Contracts;

/// <summary>
/// ETL 落地表 schema 契约(M-1 单一真源):隔离表列清单、处置状态流转值、隔离原因枚举。
/// migrator 供建表 DDL 与 API 侧启动校验清单此前各自硬编码,列漂移会导致 API 拒绝启动——
/// 现在两侧编译同一份定义。表本体(含外键/主键)仍由 migrator 建表;API 只补处置状态列并校验。
/// </summary>
public static class EtlSchema
{
    /// <summary>隔离读数表全名(legacy_mirror schema)。</summary>
    public const string QuarantineTable = "legacy_mirror.quarantine_readings";

    /// <summary>传感器读数分区主表(public schema):重放目标与月分区命名主体。</summary>
    public const string SensorReadingsTable = "sensor_readings";

    // ---- 处置状态流转值(阶段 6.3:禁止删除代替状态流转;pending → claimed → replayed / ignored) ----
    public const string StatusPending = "pending";
    public const string StatusClaimed = "claimed";
    public const string StatusReplayed = "replayed";
    public const string StatusIgnored = "ignored";

    // ---- 隔离原因值(导入管道写入、重放过滤与治理页统计口径共用) ----
    /// <summary>设备未映射(补映射后可重放)。</summary>
    public const string ReasonUnmappedDevice = "unmapped-device";
    /// <summary>数值解析失败(不可重放,人工处置)。</summary>
    public const string ReasonBadValue = "bad-value";
    /// <summary>上报时间越界(分区视野外/零值日期,不可重放,人工处置)。</summary>
    public const string ReasonTimeOutOfRange = "time-out-of-range";

    /// <summary>
    /// quarantine_readings 基础列(有序):列名 → PG 类型 + 非空约束 + 默认值 SQL。
    /// migrator 建表 DDL 由此拼出(BaseColumnDdl),API 启动校验(D-1)以 Name+PgType 为期望清单——改列只动这里。
    /// </summary>
    public static readonly (string Name, string PgType, bool NotNull, string? DefaultSql)[] QuarantineBaseColumns =
    [
        ("legacy_table", "text", true, null),
        ("legacy_id", "bigint", true, null),
        ("device_id", "bigint", false, null),
        ("device_code", "text", false, null),
        ("report_time", "timestamp without time zone", false, null),
        ("report_value", "text", false, null),
        ("reason", "text", true, null),
        ("batch_at", "timestamp without time zone", true, "now()"),
    ];

    /// <summary>基础列的建表片段(主键等表级约束由建表方追加)。</summary>
    public static string BaseColumnDdl((string Name, string PgType, bool NotNull, string? DefaultSql) column) =>
        $"{column.Name} {column.PgType}{(column.NotNull ? " NOT NULL" : "")}{(column.DefaultSql is { } d ? $" DEFAULT {d}" : "")}";

    /// <summary>
    /// API 侧负责补挂的处置状态列(有序):列名 → PG 类型 + NOT NULL 默认值(null = 可空)。
    /// migrator 建表后的幂等 ALTER 与 API 启动补列均由 StatusColumnDdl 生成,天然一致。
    /// </summary>
    public static readonly (string Name, string PgType, string? NotNullDefault)[] QuarantineStatusColumns =
    [
        ("status", "text", "'pending'"),
        ("claimed_by", "text", null),
        ("claimed_at", "timestamp without time zone", null),
        ("handled_at", "timestamp without time zone", null),
        ("handle_note", "text", null),
    ];

    /// <summary>处置状态列的幂等 ADD COLUMN 片段(两侧 DDL 由此生成,与清单严格一致)。</summary>
    public static string StatusColumnDdl((string Name, string PgType, string? NotNullDefault) column) =>
        $"ADD COLUMN IF NOT EXISTS {column.Name} {column.PgType}" +
        (column.NotNullDefault is { } d ? $" NOT NULL DEFAULT {d}" : "");
}
