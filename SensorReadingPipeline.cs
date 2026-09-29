using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;

namespace XsBigData.Migrator;

/// <summary>
/// 传感器读数专用管道(不走通用镜像,直灌新模型 sensor_readings):
/// map = 老设备编号 × 新 sensors.code 自动映射;history = 一次性导入两段历史(前置 9 天 + copy2 主档);
/// live = 活表增量(daemon 的 $sensorReadings 作业)。
/// 去重键 (sensor_id, recorded_at) 应对 2026-08 双表切换重叠;未映射设备/坏值/远期时钟漂移行进隔离表,绝不静默丢。
/// </summary>
public sealed class SensorReadingPipeline(IOptions<Infrastructure.MigratorOptions> options, ILogger<SensorReadingPipeline> logger)
{
    // ---- 老库数据段常量(C-P2-3):库名/表名/水位键集中命名,三个数据段组合而成 ----

    /// <summary>老库前置段库名(切换前的旧活库,仅含 9 天前置历史)。</summary>
    private const string FrontDb = "kyzhty";

    /// <summary>老库活表所在库名(切换后的现役库)。</summary>
    private const string LiveDb = "kyzhty_new";

    /// <summary>老库活表表名(前置段与活表同名,不同库)。</summary>
    private const string LiveTable = "yw_c_sensordata_tbl";

    /// <summary>老库历史主档表名(copy2 全量副本)。</summary>
    private const string ArchiveTable = "yw_c_sensordata_tbl_copy2";

    /// <summary>老库三个数据段(库, 表, 水位键)。front 与 copy2 属 history;live 属增量管道。</summary>
    public static readonly (string Db, string Table, string StateKey) Front =
        (FrontDb, LiveTable, "$history/front");

    public static readonly (string Db, string Table, string StateKey) Archive =
        (LiveDb, ArchiveTable, "$history/copy2");

    public static readonly (string Db, string Table, string StateKey) Live =
        (LiveDb, LiveTable, "$sensorReadings");

    /// <summary>合法上报时间下界的 SQL 字面量(审查 B-3:由 Contracts.QuarantineSql.MinDataTime 动态生成,与分区预建下界同源)。</summary>
    private static string MinReportTimeSql => Contracts.QuarantineSql.MinReportTimeSql;

    /// <summary>分区预建下界(C-P2-10):与数据下界 MinDataTime 同源(审查 B-3),避免远古时间补建海量空分区。</summary>
    private static DateTime MinPartitionStart => Contracts.QuarantineSql.MinDataTime;

    // 审查 N-5:静态可变配置改 IOptions<MigratorOptions>;审查 N-10:输出经 ILogger 结构化
    /// <summary>分区预建提前量(月),与 Api 侧 Partitioning:CreateAheadMonths 对齐。</summary>
    private int CreateAheadMonths => options.Value.CreateAheadMonths;

    /// <summary>增量单批行数。</summary>
    private int BatchSize => options.Value.BatchSize;

    /// <summary>
    /// 审查 MIG-01:满批收敛判定——本批读满 batchLimit 且批内最大 ID 未超过进入本批时的水位,
    /// 说明源端窗口无法前进(同类"回写遗漏"缺陷的防御),必须立即结束而非原地死循环。
    /// </summary>
    internal static bool ShouldStopAfterBatch(int batchCount, int batchLimit, long batchMaxId, long watermark)
        => batchCount >= batchLimit && batchMaxId <= watermark;

    /// <summary>
    /// 审查 MIG-01:汇报时间合并——DateTime &gt; DateTime? 在 C# 中恒为 false,
    /// 必须显式判空;MinValue 是"本批无有效时间"哨兵,不得参与推进。
    /// </summary>
    internal static DateTime? MergeMaxReportTime(DateTime? current, DateTime batchMax)
        => batchMax != DateTime.MinValue && (current is null || batchMax > current) ? batchMax : current;

    public async Task EnsureInfrastructureAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await EtlStateStore.EnsureSchemaAsync(pg, ct);

        // 隔离表 DDL 由 Contracts.EtlSchema 清单生成(M-1):与 API 侧启动补列/列校验编译同一份定义,
        // 不再靠注释约定两处手工同步
        var baseCols = string.Join(",\n                ",
            Contracts.EtlSchema.QuarantineBaseColumns.Select(Contracts.EtlSchema.BaseColumnDdl));
        var statusCols = string.Join("\n            ",
            Contracts.EtlSchema.QuarantineStatusColumns.Select(c =>
                $"ALTER TABLE {Contracts.EtlSchema.QuarantineTable} {Contracts.EtlSchema.StatusColumnDdl(c)};"));
        await using var quarantine = pg.CreateCommand();
        quarantine.CommandText = $"""
            CREATE TABLE IF NOT EXISTS {Contracts.EtlSchema.QuarantineTable} (
                {baseCols},
                PRIMARY KEY (legacy_table, legacy_id)
            );

            -- 处置状态列(阶段 6.3:禁止删除代替状态流转,重放/忽略均为状态更新)
            -- API 侧等价幂等 DDL:XsBigData.Api/Infrastructure/Data/LegacyMirrorEnsure.cs(同一契约生成)
            {statusCols}
            CREATE INDEX IF NOT EXISTS ix_quarantine_status
                ON {Contracts.EtlSchema.QuarantineTable}(status, batch_at);
            """;
        await quarantine.ExecuteNonQueryAsync(ct);

        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;

            -- 映射:老 Device_ID ↔ 新 sensors.id(人工认领的 manual 行不被 auto 覆盖)
            -- 老 ID 允许多对一(编号复用/停用重录行,读数同源);sensor_id 仅普通索引
            CREATE TABLE IF NOT EXISTS legacy_mirror.legacy_device_map (
                legacy_device_id bigint PRIMARY KEY,
                legacy_code      text,
                sensor_id        integer NOT NULL REFERENCES sensors(id) ON DELETE CASCADE,
                source           text NOT NULL DEFAULT 'auto',
                mapped_at        timestamp NOT NULL DEFAULT now()
            );

            -- 早期版本 sensor_id 带 UNIQUE(与编号复用场景冲突),幂等降级为普通索引
            ALTER TABLE legacy_mirror.legacy_device_map
                DROP CONSTRAINT IF EXISTS legacy_device_map_sensor_id_key;
            CREATE INDEX IF NOT EXISTS ix_legacy_device_map_sensor_id
                ON legacy_mirror.legacy_device_map(sensor_id);

            -- 批次中转站:UNLOGGED 免 WAL 放大,COPY 落地后一条 SQL 合并
            CREATE UNLOGGED TABLE IF NOT EXISTS legacy_mirror.stg_sensordata (
                legacy_id    bigint PRIMARY KEY,
                device_id    bigint NOT NULL,
                device_code  text,
                report_time  timestamp NOT NULL,
                report_value text
            )
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>老传感器台账 × 新设备台账按编号自动映射;输出双向未匹配清单辅助人工认领。</summary>
    public async Task MapDevicesAsync(MySqlConnection mySql, NpgsqlConnection pg, CancellationToken ct)
    {
        var legacy = new Dictionary<long, string>();
        await using (var cmd = mySql.CreateCommand())
        {
            // 传感器台账固定在 kyzhty_new(活库);设备编号 Code 即映射键
            cmd.CommandText = "SELECT ID, Code FROM kyzhty_new.yw_d_sensor_tbl WHERE Code IS NOT NULL AND Code <> ''";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                legacy[reader.GetInt64(0)] = reader.GetString(1).Trim();
            }
        }

        var modern = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = pg.CreateCommand())
        {
            // 不限启用状态:禁用设备的历史读数同样入流(停用=不再上报,存量数据仍可查)
            cmd.CommandText = "SELECT id, code FROM sensors";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                modern[reader.GetString(1).Trim()] = reader.GetInt32(0);
            }
        }

        await using var tx = await pg.BeginTransactionAsync(ct);
        var matched = 0;
        var legacyUnmatched = new List<string>();
        await using (var upsert = new NpgsqlCommand("""
            INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id, legacy_code, sensor_id, source, mapped_at)
            VALUES ($1, $2, $3, 'auto', now())
            ON CONFLICT (legacy_device_id) DO UPDATE SET
                legacy_code = EXCLUDED.legacy_code, sensor_id = EXCLUDED.sensor_id,
                source = 'auto', mapped_at = now()
            WHERE legacy_device_map.source <> 'manual'
            """, pg, tx))
        {
            foreach (var (id, code) in legacy)
            {
                if (!modern.TryGetValue(code, out var sensorId))
                {
                    legacyUnmatched.Add($"{id}:{code}");
                    continue;
                }

                upsert.Parameters.Clear();
                upsert.Parameters.AddWithValue(id);
                upsert.Parameters.AddWithValue(code);
                upsert.Parameters.AddWithValue(sensorId);
                matched += await upsert.ExecuteNonQueryAsync(ct);
            }
        }

        await tx.CommitAsync(ct);
        var legacyCodes = new HashSet<string>(legacy.Values, StringComparer.OrdinalIgnoreCase);
        var modernUnmatched = modern.Keys.Where(c => !legacyCodes.Contains(c)).ToList();
        logger.LogInformation("自动映射 {Matched}/{Total} 个老传感器", matched, legacy.Count);
        logger.LogInformation("老库未匹配 {Count} 个:{Samples}", legacyUnmatched.Count, string.Join(", ", legacyUnmatched.Take(15)));
        logger.LogInformation("新台账无老对应 {Count} 个:{Samples}", modernUnmatched.Count, string.Join(", ", modernUnmatched.Take(15)));
        logger.LogInformation("未匹配设备的读数将进隔离表;人工认领可向 legacy_device_map 插 source='manual' 行(不被自动映射覆盖)");
    }

    /// <summary>一次性历史导入:前置段 + copy2 主档(按时间先后),--limit 限总量用于试跑。</summary>
    public async Task ImportHistoryAsync(MySqlConnection mySql, NpgsqlConnection pg, long? limit, CancellationToken ct)
    {
        // 审查 MIG-NET-05:跨数据段维护剩余额度,--limit 是严格总上限
        long? remaining = limit;
        foreach (var source in new[] { Front, Archive })
        {
            var (done, _) = await ImportSourceAsync(mySql, pg, source.Db, source.Table, source.StateKey, remaining, ct);
            logger.LogInformation("段 {Db}.{Table}:导入 {Inserted} 行,隔离 {Quarantined} 行,跳过(重复) {Skipped} 行", source.Db, source.Table, done.Inserted, done.Quarantined, done.Skipped);
            if (remaining.HasValue)
            {
                remaining -= done.Inserted + done.Quarantined;
                if (remaining <= 0)
                {
                    logger.LogInformation("已达 --limit 上限,停止后续段(剩余可重跑续传)");
                    break;
                }
            }
        }
    }

    /// <summary>活表增量(daemon 周期调用):追平当前活表水位,返回结构化统计供健康判定。</summary>
    public async Task<LiveSyncStats> SyncLiveAsync(MySqlConnection mySql, NpgsqlConnection pg, CancellationToken ct)
    {
        var (done, maxReportTime) = await ImportSourceAsync(mySql, pg, Live.Db, Live.Table, Live.StateKey, null, ct);
        logger.LogInformation("活表增量:导入 {Inserted} 行,隔离 {Quarantined} 行,跳过(重复) {Skipped} 行", done.Inserted, done.Quarantined, done.Skipped);
        return new LiveSyncStats(done.Inserted, done.Quarantined, done.Skipped, maxReportTime);
    }

    /// <summary>一轮活表增量的结构化结果(时钟异常判定依据 = 本轮见到的最大上报时间)。</summary>
    public sealed record LiveSyncStats(long Inserted, long Quarantined, long Skipped, DateTime? MaxReportTime);

    /// <summary>
    /// 隔离表重放:设备映射补齐后,把"因设备未映射而隔离"的读数重新合并进 sensor_readings。
    /// 阶段 6.3 改造:禁止删除代替状态流转——转入成功的行不再 DELETE,而是置 status='replayed';
    /// 仅处理 status='pending' 的行(条件更新天然与 API 侧人工处置互斥);
    /// 同键读数已存在的行置 'replayed' 并注明,不重复插入。坏值/越界行保持隔离待人工处置。可重复执行。
    /// SQL 模板单一生成于 Contracts.QuarantineSql.Replay(M-1),与 API 侧重放端点共用同一份。
    /// </summary>
    public async Task ReplayQuarantineAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await EnsureHistoryPartitionsAsync(pg, ct);
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = BuildReplaySql(claimedOnly: false);
        cmd.Parameters.AddWithValue(false); // 状态过滤占位(migrator 全量 pending)
        cmd.CommandTimeout = 600;
        var affected = await cmd.ExecuteNonQueryAsync(ct);

        long remaining;
        await using (var count = new NpgsqlCommand(
            "SELECT count(*) FROM legacy_mirror.quarantine_readings WHERE status <> 'replayed'", pg))
        {
            remaining = (long)(await count.ExecuteScalarAsync(ct))!;
        }

        logger.LogInformation("隔离重放:标记 {Affected} 行(转入/同键已存在),剩余待处置 {Remaining} 行(未映射/坏值/越界)", affected, remaining);
    }

    /// <summary>
    /// 构造隔离重放 SQL(薄包装):模板单一生成于 Contracts.QuarantineSql.Replay(M-1),
    /// 与 API 侧重放端点共用同一份;migrator 全量处置传 pending 过滤,API 侧人工认领传 claimed 过滤。
    /// claimed_by 一律经参数传入(调用方绑 $1),不做字符串拼接。
    /// </summary>
    public static string BuildReplaySql(bool claimedOnly) =>
        Contracts.QuarantineSql.Replay(claimedOnly
            ? "q.status = 'claimed' AND q.claimed_by = $1"
            : "q.status = 'pending' AND true = $1");

    /// <summary>
    /// 按隔离表最早读数补建历史月分区(旧保留策略曾 DETACH 过 2022-09 起的分区;
    /// 现配置 RetainMonths=-1 不归档,补建的分区可安全常驻)。
    /// 安全审查 MP5(2026-09-12):残表探测收敛为单条系统表查询、补建 DDL 合并为单条
    /// 批处理命令——原实现逐月 EXISTS + CREATE(可能 130+ 次往返),replay 每次全量重跑。
    /// </summary>
    private async Task EnsureHistoryPartitionsAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        DateTime min;
        await using (var cmd = new NpgsqlCommand("SELECT min(report_time) FROM legacy_mirror.quarantine_readings", pg))
        {
            min = await cmd.ExecuteScalarAsync(ct) is DateTime d ? d : Infrastructure.BeijingClock.Today;
        }

        // C-P2-10:下界钳制——min(report_time) 若为异常远古值(零值日期等),按 MinPartitionStart 截断,
        // 避免逐月补建 2015 年之前的海量空分区
        if (min < MinPartitionStart)
        {
            min = MinPartitionStart;
        }

        var cursor = new DateTime(min.Year, min.Month, 1);
        var end = new DateTime(Infrastructure.BeijingClock.Today.Year, Infrastructure.BeijingClock.Today.Month, 1).AddMonths(CreateAheadMonths);

        // 残表探测单查询:同名但已脱离父表的分区(旧 DETACH CONCURRENTLY 残留),通常为空集
        var detached = new List<string>();
        await using (var check = new NpgsqlCommand($"""
            SELECT c.relname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
            WHERE n.nspname = 'public' AND i.inhrelid IS NULL
              AND c.relname LIKE '{Contracts.EtlSchema.SensorReadingsTable}_%'
            """, pg))
        {
            await using var reader = await check.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                detached.Add(reader.GetString(0));
            }
        }

        // 残表处置逐条执行(通常 0 条):非空抛错交人工,空表删除让位重建分区
        foreach (var name in detached)
        {
            var boundary = ParseDetachedUpperMonth(name, cursor, end);
            if (boundary is null)
            {
                continue; // 不在本次补建视野内(如更早月份的残留),保持原样
            }

            await DropDetachedIfEmptyAsync(pg, name, ct);
        }

        // 补建 DDL 合并为单条批处理(一条网络往返完成整段循环)
        var statements = new List<string>();
        for (var month = cursor; month <= end; month = month.AddMonths(1))
        {
            var next = month.AddMonths(1);
            statements.Add($"""
                CREATE TABLE IF NOT EXISTS {Contracts.PartitionNaming.Month(Contracts.EtlSchema.SensorReadingsTable, month)} PARTITION OF {Contracts.EtlSchema.SensorReadingsTable}
                FOR VALUES FROM ({MonthBound(month)}) TO ({MonthBound(next)})
                """);
        }

        if (statements.Count > 0)
        {
            await using var create = new NpgsqlCommand(string.Join(";\n", statements), pg);
            await create.ExecuteNonQueryAsync(ct);
        }

        // MP5:补建完成后推进进程内水位,后续 live 增量的 EnsurePartitionsAsync 直接短路
        if (ensuredPartitionUpperMonth is null || ensuredPartitionUpperMonth < end)
        {
            ensuredPartitionUpperMonth = end;
        }
    }

    /// <summary>MP5:脱离父表的残表名 → 所属月(仅处置本次补建区间内的残表;不在区间返回 null)。</summary>
    private static DateTime? ParseDetachedUpperMonth(string partitionName, DateTime fromMonth, DateTime toMonth)
    {
        var suffix = partitionName.Length > Contracts.EtlSchema.SensorReadingsTable.Length + 1
            ? partitionName[(Contracts.EtlSchema.SensorReadingsTable.Length + 1)..]
            : string.Empty;
        if (!DateTime.TryParseExact(suffix, Contracts.PartitionNaming.MonthSuffixFormat,
                System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out var month))
        {
            return null;
        }

        return month >= fromMonth && month <= toMonth ? month : null;
    }

    /// <summary>
    /// 清理"同名但已脱离父表"的分区残留(MP5:由 EnsureHistoryPartitionsAsync 的单查询驱动):
    /// 空表删除让位于重建分区;非空表抛错交人工处置(可能含未归档数据,绝不静默丢)。
    /// </summary>
    private static async Task DropDetachedIfEmptyAsync(NpgsqlConnection pg, string partitionName, CancellationToken ct)
    {
        long rows;
        await using (var count = new NpgsqlCommand($"SELECT count(*) FROM {partitionName}", pg))
        {
            rows = (long)(await count.ExecuteScalarAsync(ct))!;
        }

        if (rows > 0)
        {
            throw new InvalidOperationException(
                $"{partitionName} 为脱离父表的非空残留({rows} 行),请人工确认数据归属后处理");
        }

        await using (var drop = new NpgsqlCommand($"DROP TABLE {partitionName}", pg))
        {
            await drop.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>单个数据段的导入核心:MySQL 按 ID 水位分批 → COPY 进 staging → 一条 SQL 合并/隔离 → 水位同事务推进。附带本轮见到的最大上报时间。</summary>
    private async Task<((long Inserted, long Quarantined, long Skipped) Totals, DateTime? MaxReportTime)> ImportSourceAsync(
        MySqlConnection mySql, NpgsqlConnection pg, string db, string table, string stateKey, long? limit, CancellationToken ct)
    {
        await EnsurePartitionsAsync(pg, ct);
        var (totalInserted, totalQuarantined, totalSkipped) = (0L, 0L, 0L);
        DateTime? maxReportTime = null;
        // 审查 MIG-NET-01:本轮首块做重叠回读(块间边界由下一轮的重叠再覆盖)
        var firstChunk = true;

        // 安全审查 MP4(2026-09-12):安全窗口上界每轮只取一次——原实现 while 循环内每批重查
        // SELECT MAX(ID)(两千多万行源表,批数 × 全表扫描);上界固定语义不变,本轮窗口外的
        // 迟交行由下一轮 tick 的重叠回读覆盖
        long sourceMax;
        await using (var maxCmd = mySql.CreateCommand())
        {
            maxCmd.CommandText = $"SELECT COALESCE(MAX(ID), 0) FROM {MirrorSync.MySqlIdent(db)}.{MirrorSync.MySqlIdent(table)}";
            maxCmd.CommandTimeout = 120;
            sourceMax = Convert.ToInt64(await maxCmd.ExecuteScalarAsync(ct));
        }

        while (true)
        {
            if (limit.HasValue && totalInserted + totalQuarantined >= limit.Value)
            {
                break;
            }

            var watermark = await EtlStateStore.GetLastIdAsync(pg, stateKey, ct);

            // 审查 MIG-NET-01:窗口 = (水位−重叠, MAX(ID)],首块重叠回读覆盖迟交事务(替代旧固定扣留口径)
            var fromId = firstChunk ? Math.Max(0, watermark - MirrorSync.OverlapIds) : watermark;
            if (sourceMax <= fromId)
            {
                break;
            }

            var badTimeCount = 0;
            // 审查 N-23(2026-09-09):maxId/maxTime 在装载循环内顺带求出,替代批后两次全量 Max
            // 审查 MIG-01:初始化为当前水位——本批一行未读到时也不让 GREATEST 回退
            var batchMaxId = watermark;
            var batchMaxTime = DateTime.MinValue;

            // 审查 MIG-NET-05:每批只取"剩余额度"与批大小的较小者,试跑不会一次冲进一个完整大批次
            var batchLimit = limit.HasValue
                ? (int)Math.Min(BatchSize, limit.Value - totalInserted - totalQuarantined)
                : BatchSize;
            var batch = new List<(long Id, long DeviceId, string? Code, DateTime Time, string? Value)>(batchLimit);
            await using (var source = mySql.CreateCommand())
            {
                firstChunk = false;
                source.CommandText = $"SELECT ID, Device_ID, Device_Code, ReportTime, ReportValue FROM {MirrorSync.MySqlIdent(db)}.{MirrorSync.MySqlIdent(table)} WHERE ID > @w AND ID <= @u ORDER BY ID LIMIT @n";
                source.Parameters.AddWithValue("@w", fromId);
                source.Parameters.AddWithValue("@u", sourceMax);
                source.Parameters.AddWithValue("@n", batchLimit);
                source.CommandTimeout = 300;
                await using var reader = await source.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var time = reader.GetDateTime(3);
                    // C-P1-5:MySQL 零值日期(0000-00-00)在 ConvertZeroDateTime 下读作 DateTime.MinValue;
                    // 不跳过(跳过会卡水位),照常入批,合并阶段会按 time-out-of-range 隔离,数据不丢
                    if (time < new DateTime(2000, 1, 1))
                    {
                        badTimeCount++;
                    }

                    var id = reader.GetInt64(0);
                    // 审查 MIG-01:本批最大 ID / 最大上报时间必须在此回写,否则水位恒不推进、
                    // 满批时 while 不退出导致 daemon 卡死,HealthEvaluator 时钟漂移判定失效
                    if (id > batchMaxId) { batchMaxId = id; }
                    if (time > batchMaxTime) { batchMaxTime = time; }
                    batch.Add((
                        id,
                        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2),
                        time,
                        reader.IsDBNull(4) ? null : reader.GetString(4)));
                }
            }

            if (batch.Count == 0)
            {
                break;
            }

            // P-4:坏时间行只按批计数汇总,不再逐行刷屏(明细可去隔离处置页按 time-out-of-range 查看)
            if (badTimeCount > 0)
            {
                logger.LogWarning("{Db}.{Table} 本批 {Count} 行中 {Bad} 行上报时间异常(< 2000-01-01),将进隔离表", db, table, batch.Count, badTimeCount);
            }

            var (inserted, quarantined) = await MergeBatchAsync(pg, db, table, stateKey, batch, batchMaxId, batchMaxTime, ct);
            totalInserted += inserted;
            totalQuarantined += quarantined;
            totalSkipped += batch.Count - inserted - quarantined;
            maxReportTime = MergeMaxReportTime(maxReportTime, batchMaxTime);

            // 审查 MIG-01:满批但批内最大 ID 未超过本批起始水位 = 窗口无法前进,立即结束而非原地死循环
            if (ShouldStopAfterBatch(batch.Count, batchLimit, batchMaxId, watermark))
            {
                logger.LogWarning(
                    "{Db}.{Table} 批内最大 ID {MaxId} 未超过水位 {Watermark},提前结束本轮导入",
                    db, table, batchMaxId, watermark);
                break;
            }

            if (batch.Count < batchLimit)
            {
                break;
            }
        }

        return ((totalInserted, totalQuarantined, totalSkipped), maxReportTime);
    }

    /// <summary>批次合并:staging 落 COPY 后,好行去重插入 sensor_readings,坏行按原因进隔离表;与水位同事务。</summary>
    private async Task<(long Inserted, long Quarantined)> MergeBatchAsync(
        NpgsqlConnection pg, string db, string table, string stateKey,
        List<(long Id, long DeviceId, string? Code, DateTime Time, string? Value)> batch,
        long batchMaxId, DateTime batchMaxTime, CancellationToken ct)
    {
        await using var tx = await pg.BeginTransactionAsync(ct);

        // staging 是单进程独占的中转区,事务内先清后 COPY
        await using (var clear = new NpgsqlCommand("TRUNCATE legacy_mirror.stg_sensordata", pg, tx))
        {
            await clear.ExecuteNonQueryAsync(ct);
        }

        await using (var writer = await pg.BeginBinaryImportAsync("COPY legacy_mirror.stg_sensordata (legacy_id, device_id, device_code, report_time, report_value) FROM STDIN (FORMAT BINARY)", ct))
        {
            foreach (var row in batch)
            {
                await writer.StartRowAsync(ct);
                await writer.WriteAsync(row.Id, NpgsqlDbType.Bigint, ct);
                await writer.WriteAsync(row.DeviceId, NpgsqlDbType.Bigint, ct);
                if (row.Code is null)
                {
                    await writer.WriteNullAsync(ct);
                }
                else
                {
                    await writer.WriteAsync(row.Code, NpgsqlDbType.Text, ct);
                }

                await writer.WriteAsync(row.Time, NpgsqlDbType.Timestamp, ct);
                if (row.Value is null)
                {
                    await writer.WriteNullAsync(ct);
                }
                else
                {
                    await writer.WriteAsync(row.Value, NpgsqlDbType.Text, ct);
                }
            }

            await writer.CompleteAsync(ct);
        }

        // 好行:已映射 + 数值合法 + 时间在分区视野内;批内(DISTINCT ON)与库内(NOT EXISTS)双重去重
        long inserted;
        await using (var good = new NpgsqlCommand($"""
            INSERT INTO sensor_readings (sensor_id, recorded_at, value)
            SELECT DISTINCT ON (m.sensor_id, s.report_time)
                   m.sensor_id, s.report_time, s.report_value::double precision
            FROM legacy_mirror.stg_sensordata s
            JOIN legacy_mirror.legacy_device_map m ON m.legacy_device_id = s.device_id
            WHERE s.report_value ~ '{SensorNumericGuard.PgPattern}'
              AND s.report_time >= {MinReportTimeSql}
              AND s.report_time < {Contracts.QuarantineSql.UpperBoundSql}
              AND NOT EXISTS (
                  SELECT 1 FROM sensor_readings r
                  WHERE r.sensor_id = m.sensor_id AND r.recorded_at = s.report_time)
            ORDER BY m.sensor_id, s.report_time, s.legacy_id
            """, pg, tx))
        {
            inserted = await good.ExecuteNonQueryAsync(ct);
        }

        long quarantined;
        await using (var bad = new NpgsqlCommand($"""
            INSERT INTO legacy_mirror.quarantine_readings (legacy_table, legacy_id, device_id, device_code, report_time, report_value, reason)
            SELECT $1, s.legacy_id, s.device_id, s.device_code, s.report_time, s.report_value,
                   CASE
                       WHEN m.legacy_device_id IS NULL THEN 'unmapped-device'
                       WHEN s.report_value IS NULL OR s.report_value !~ '{SensorNumericGuard.PgPattern}' THEN 'bad-value'
                       ELSE 'time-out-of-range'
                   END
            FROM legacy_mirror.stg_sensordata s
            LEFT JOIN legacy_mirror.legacy_device_map m ON m.legacy_device_id = s.device_id
            WHERE m.legacy_device_id IS NULL
               OR s.report_value IS NULL
               OR s.report_value !~ '{SensorNumericGuard.PgPattern}'
               OR s.report_time < {MinReportTimeSql}
               OR s.report_time >= {Contracts.QuarantineSql.UpperBoundSql}
            ON CONFLICT (legacy_table, legacy_id) DO NOTHING
            """, pg, tx))
        {
            bad.Parameters.AddWithValue($"{db}.{table}");
            quarantined = await bad.ExecuteNonQueryAsync(ct);
        }

        await EtlStateStore.UpsertRunAsync(pg, tx, stateKey, batchMaxId, TimeSpan.Zero, inserted, ct);
        await tx.CommitAsync(ct);
        return (inserted, quarantined);
    }

    /// <summary>已确保分区覆盖到的目标月份(单例实例字段,N-5:原静态字段在 daemon 与手动触发并存时前提不稳)。</summary>
    private DateTime? ensuredPartitionUpperMonth;

    /// <summary>
    /// 按固定视野预建月分区(命名遵循 表名_YYYY_MM 规约,与 PartitionMaintenanceService 巡检兼容)。
    /// 审查 P-1/P-2:起点固定 <see cref="MinPartitionStart"/>,不再查源表 MIN(ReportTime)——
    /// 源端零值日期(ConvertZeroDateTime)会让该查询返回 DateTime.MinValue,逐月循环试图创建
    /// 两万多个分区;且该查询在 ReportTime 无索引时是对两千多万行源表的每 tick 全表扫描。
    /// 自 2015 年起的空分区成本极低、多建无害;上限固定为"当月+提前量",与好行过滤条件一致。
    /// </summary>
    private async Task EnsurePartitionsAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        var end = new DateTime(Infrastructure.BeijingClock.Today.Year, Infrastructure.BeijingClock.Today.Month, 1).AddMonths(CreateAheadMonths);
        // 审查 P-3:进程内已覆盖到目标上界时整段跳过,不再每 tick 重复执行 DDL;跨月后目标推进才补建
        if (ensuredPartitionUpperMonth >= end)
        {
            return;
        }

        // 安全审查 MP5(2026-09-12):首次引导的逐月 CREATE TABLE IF NOT EXISTS(2015 起约 130+ 条)
        // 合并为单条批处理命令,一次往返完成
        var statements = new List<string>();
        for (var cursor = MinPartitionStart; cursor <= end; cursor = cursor.AddMonths(1))
        {
            var next = cursor.AddMonths(1);
            statements.Add($"""
                CREATE TABLE IF NOT EXISTS {Contracts.PartitionNaming.Month(Contracts.EtlSchema.SensorReadingsTable, cursor)} PARTITION OF {Contracts.EtlSchema.SensorReadingsTable}
                FOR VALUES FROM ({MonthBound(cursor)}) TO ({MonthBound(next)})
                """);
        }

        await using var cmd = new NpgsqlCommand(string.Join(";\n", statements), pg);
        await cmd.ExecuteNonQueryAsync(ct);

        ensuredPartitionUpperMonth = end;
    }

    /// <summary>
    /// 审查 MIG-07:分区边界日期字面量。CREATE TABLE 的 FOR VALUES 不接受绑定参数(工具语句限制),
    /// 防注入口径改为"强格式断言":值必须恒为 yyyy-MM-dd 形态,任何非常规输入直接抛错而非进 SQL。
    /// </summary>
    private static string MonthBound(DateTime date)
    {
        var literal = date.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        if (!System.Text.RegularExpressions.Regex.IsMatch(literal, @"^\d{4}-\d{2}-\d{2}$"))
        {
            throw new InvalidOperationException($"分区边界日期格式异常:{literal}");
        }

        return $"'{literal}'";
    }
}
