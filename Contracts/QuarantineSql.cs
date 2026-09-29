namespace XsBigData.Contracts;

/// <summary>
/// 隔离读数重放 SQL 的单一生成函数(M-1 单一真源):migrator CLI 重放与 API 治理端点重放共用同一份模板,
/// 此前两处各维护一份"同构 SQL",靠注释约定同步。状态过滤片段由调用方注入(两侧占位符风格不同:
/// migrator 走原生 $1,API 走 FormattableString 的 {n} 编号),过滤规则/handle_note 短语/数值正则/
/// 时间边界全部由本函数独占——改这里,两侧同时生效。
/// 语义:先条件 UPDATE 标记终态(handle_note 区分"已转入 sensor_readings"/"同键读数已存在"),
/// 再把可转入行合并进 sensor_readings(批内 DISTINCT ON + 库内 NOT EXISTS 双重去重)。
/// 审查 M-1:INSERT 追加 ON CONFLICT DO NOTHING——(sensor_id, recorded_at) 现为数据库唯一索引,
/// 两个并发重放事务同时通过 NOT EXISTS 判定时,后提交者不再以 23505 中断整批,重复行静默跳过。
/// </summary>
public static class QuarantineSql
{
    /// <summary>
    /// 合法数据时间下界单一来源(审查 2026-09-08 B-3):早于该时间的读数视为源端坏数据转入隔离。
    /// 此前本值(2000-01-01)与分区预建下界(SensorReadingPipeline 的 2015-01-01)失配——
    /// [2000,2015) 的行以"好行"INSERT 进无分区的时段,整批事务回滚、水位永久不前进。
    /// 现以 MinDataTime 单一来源同时生成好行过滤下界与分区预建下界。
    /// </summary>
    public static readonly DateTime MinDataTime = new(2015, 1, 1);

    public static string MinReportTimeSql => $"timestamp '{MinDataTime:yyyy-MM-dd}'";

    /// <summary>
    /// 过滤/重放时间上界提前量(月):分区预建视野(CreateAheadMonths)+ 1 个月安全带。
    /// 审查 2026-09-08 B-4:由装配处从 CreateAheadMonths 派生(Program.cs),不再硬编码 4——
    /// 视野被调小后上界随之收缩,好行不再落入未建分区的未来时段。
    /// </summary>
    public static int UpperBoundAheadMonths { get; set; } = 4;

    public static string UpperBoundSql => $"date_trunc('month', now()) + make_interval(months => {UpperBoundAheadMonths})";

    /// <summary>
    /// 生成重放 SQL。statusFilter 为 WHERE 首段条件(含调用方占位符),例如:
    /// migrator 全量待处置:"q.status = 'pending' AND true = $1";
    /// API 本人认领:"q.status = 'claimed' AND q.claimed_by = {0}"(可再拼键集过滤子句)。
    /// </summary>
    public static string Replay(string statusFilter) => $"""
        WITH moved AS (
            UPDATE legacy_mirror.quarantine_readings q
            SET status = 'replayed', handled_at = now(),
                handle_note = CASE WHEN r.sensor_id IS NULL THEN '已转入 sensor_readings' ELSE '同键读数已存在' END
            FROM legacy_mirror.legacy_device_map m
            LEFT JOIN sensor_readings r
                ON r.sensor_id = m.sensor_id AND r.recorded_at = q.report_time
            WHERE {statusFilter}
              AND q.reason = 'unmapped-device'
              AND m.legacy_device_id = q.device_id
              AND q.report_value ~ '{SensorValue.PgRegex}'
              AND q.report_time >= {MinReportTimeSql}
              AND q.report_time < {UpperBoundSql}
            RETURNING m.sensor_id, q.report_time AS recorded_at, q.report_value, q.legacy_id,
                      (r.sensor_id IS NULL) AS is_new)
        INSERT INTO sensor_readings (sensor_id, recorded_at, value)
        SELECT DISTINCT ON (sensor_id, recorded_at) sensor_id, recorded_at, report_value::double precision
        FROM moved m
        WHERE m.is_new
          AND NOT EXISTS (
            SELECT 1 FROM sensor_readings r
            WHERE r.sensor_id = m.sensor_id AND r.recorded_at = m.recorded_at)
        ORDER BY sensor_id, recorded_at, legacy_id
        ON CONFLICT (sensor_id, recorded_at) DO NOTHING
        """;
}
