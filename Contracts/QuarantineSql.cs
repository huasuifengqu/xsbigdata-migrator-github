namespace XsBigData.Contracts;

/// <summary>
/// 隔离重放的筛选、合并和审计 SQL。调用方在同一个 READ COMMITTED 事务内依次锁行、合并、写证据及状态。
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

    public static string UpperBoundSql =>
        $"date_trunc('month', now() AT TIME ZONE 'Asia/Shanghai') + make_interval(months => {UpperBoundAheadMonths})";

    /// <summary>候选以隔离表完整主键排序并加行锁。filter 和 limitSql 可包含调用方绑定的占位符。</summary>
    public static string StageReplay(string filter, string limitSql) => $"""
        CREATE TEMP TABLE quarantine_replay_page ON COMMIT DROP AS
        WITH picked AS MATERIALIZED (
            SELECT q.legacy_table, q.legacy_id, q.report_time, q.report_value, q.reason, m.sensor_id
            FROM legacy_mirror.quarantine_readings q
            LEFT JOIN legacy_mirror.legacy_device_map m ON m.legacy_device_id = q.device_id
            WHERE {filter} AND (q.reason <> 'unmapped-device' OR m.sensor_id IS NOT NULL)
            ORDER BY q.legacy_table, q.legacy_id
            LIMIT {limitSql} FOR UPDATE OF q
        ), parsed AS (
            SELECT p.*,
                CASE WHEN report_value ~ '{SensorValue.PgRegex}'
                          AND pg_input_is_valid(report_value, 'double precision')
                    THEN report_value::double precision END AS value
            FROM picked p
        )
        SELECT legacy_table, legacy_id, sensor_id, report_time AS recorded_at, value, false AS inserted,
            CASE WHEN reason <> 'unmapped-device' THEN reason
                 WHEN value IS NULL THEN 'bad-value'
                 WHEN report_time IS NULL OR report_time < {MinReportTimeSql} OR report_time >= {UpperBoundSql}
                    THEN 'time-out-of-range' END AS invalid_reason
        FROM parsed
        """;

    /// <summary>只标记确实插入的规范候选。其他候选由下一条语句读取唯一键裁决结果。</summary>
    public const string InsertReplayReadings = """
        WITH winners AS MATERIALIZED (
            SELECT DISTINCT ON (sensor_id, recorded_at) sensor_id, recorded_at, value, legacy_table, legacy_id
            FROM pg_temp.quarantine_replay_page WHERE invalid_reason IS NULL
            ORDER BY sensor_id, recorded_at, legacy_table, legacy_id
        ), inserted AS (
            INSERT INTO sensor_readings (sensor_id, recorded_at, value)
            SELECT sensor_id, recorded_at, value FROM winners ORDER BY sensor_id, recorded_at
            ON CONFLICT (sensor_id, recorded_at) DO NOTHING
            RETURNING sensor_id, recorded_at
        )
        UPDATE pg_temp.quarantine_replay_page p SET inserted = true
        FROM winners w JOIN inserted i USING (sensor_id, recorded_at)
        WHERE p.legacy_table = w.legacy_table AND p.legacy_id = w.legacy_id
        """;

    /// <summary>READ COMMITTED 的下一条语句可读取并发插入的胜者，原值与处置状态同事务保存。</summary>
    public const string FinishReplay = """
        WITH decisions AS MATERIALIZED (
            SELECT p.*, r.sensor_id IS NOT NULL AS present, r.value AS existing_value
            FROM pg_temp.quarantine_replay_page p
            LEFT JOIN sensor_readings r USING (sensor_id, recorded_at)
        ), evidence AS (
            INSERT INTO legacy_mirror.sensor_conflict_evidence
                (sensor_id, recorded_at, existing_value, incoming_value, source_table, legacy_id)
            SELECT sensor_id, recorded_at, existing_value, value, legacy_table, legacy_id
            FROM decisions WHERE invalid_reason IS NULL AND present AND existing_value IS DISTINCT FROM value
            ON CONFLICT (sensor_id, recorded_at, source_table, legacy_id) DO NOTHING
        )
        UPDATE legacy_mirror.quarantine_readings q
        SET status = CASE WHEN d.invalid_reason IS NULL THEN 'replayed' ELSE 'pending' END,
            reason = COALESCE(d.invalid_reason, q.reason), handled_at = now(),
            handle_note = CASE WHEN d.invalid_reason = 'bad-value' THEN '坏值不可重放'
                               WHEN d.invalid_reason = 'time-out-of-range' THEN '时间越界不可重放'
                               WHEN d.inserted THEN '已转入 sensor_readings'
                               WHEN d.existing_value IS DISTINCT FROM d.value THEN '同键异值，保留已存在读数'
                               ELSE '同键读数已存在' END
        FROM decisions d
        WHERE q.legacy_table = d.legacy_table AND q.legacy_id = d.legacy_id
          AND (d.invalid_reason IS NOT NULL OR d.present)
        """;

    public const string ReplayMonths = """
        SELECT DISTINCT date_trunc('month', recorded_at)::date AS "Value"
        FROM pg_temp.quarantine_replay_page WHERE invalid_reason IS NULL ORDER BY 1
        """;

    public const string CountReplay = """SELECT count(*) AS "Value" FROM pg_temp.quarantine_replay_page""";

    /// <summary>
    /// 生成重放 SQL。statusFilter 为 WHERE 首段条件(含调用方占位符),例如:
    /// migrator 全量待处置:"q.status = 'pending' AND true = $1";
    /// API 本人认领:"q.status = 'claimed' AND q.claimed_by = {0}"(可再拼键集过滤子句)。
    /// </summary>
    public static string Replay(string statusFilter) => $"""
        WITH moved AS (
            UPDATE legacy_mirror.quarantine_readings q
            SET status = 'replayed', handled_at = now(),
                handle_note = CASE WHEN EXISTS (
                    SELECT 1 FROM sensor_readings r WHERE r.sensor_id = m.sensor_id AND r.recorded_at = q.report_time
                ) THEN '同键读数已存在' ELSE '已转入 sensor_readings' END
            FROM legacy_mirror.legacy_device_map m
            WHERE {statusFilter}
              AND q.reason = 'unmapped-device'
              AND m.legacy_device_id = q.device_id
              AND q.report_value ~ '{SensorValue.PgRegex}' AND pg_input_is_valid(q.report_value, 'double precision')
              AND q.report_time >= {MinReportTimeSql}
              AND q.report_time < {UpperBoundSql}
            RETURNING m.sensor_id, q.report_time AS recorded_at, q.report_value, q.legacy_id,
                      true AS is_new)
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
