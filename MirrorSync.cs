using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;

namespace XsBigData.Migrator;

/// <summary>镜像列定义:老库原始列名 + 落地小写列名 + PG 类型。</summary>
public sealed record MirrorColumn(string SourceName, string Name, string PgType);

/// <summary>同步运行统计(LastId = 增量路径推进后的新水位,全量/无增量为 null)。</summary>
public sealed record SyncResult(string Table, string Mode, long Rows, TimeSpan Duration, long? LastId = null)
{
    public override string ToString() => $"  {Table} [{Mode}] {Rows} 行 / {Duration.TotalSeconds:0.0}s";
}

/// <summary>
/// 通用镜像引擎:老库表 → PG legacy_mirror schema 原样落地。
/// 全量刷 = 单事务内 TRUNCATE 目标 + staging COPY + 单条 INSERT...SELECT 重灌(原子切换,中断整体回滚不留半截镜像);
/// 增量 = 自增列水位推进,只拉取自增 ID 大于水位的行,每批 staging COPY + 单条 INSERT...ON CONFLICT 合并
/// (适合只追加的生长表;注意:老库对旧行的 UPDATE 不会重新同步,详见 SyncIncrementalAsync 注释)。
/// 写入统一走"TRUNCATE staging → COPY 二进制导入 → 单条合并 SQL"(P-5,复用传感器管道的做法),
/// 替代逐行 ExecuteNonQuery(500 行 = 500 次数据库往返)。
/// 表结构由 information_schema 自动推导生成(列名统一小写,列一律可空,不带默认值——镜像只保数据保真)。
/// </summary>
public sealed class MirrorSync(IOptions<Infrastructure.MigratorOptions> options, ILogger<MirrorSync> logger)
{
    // 审查 N-5(2026-09-09):静态可变配置改 IOptions<MigratorOptions>(运行参数单一真源);
    // 审查 N-10:运行输出经 ILogger 结构化——服务模式下 Console 输出会整体丢弃
    /// <summary>增量单批拉取行数。</summary>
    private int BatchSize => options.Value.BatchSize;

    /// <summary>auto 模式下,估计行数不超过该值的表选全量刷,否则优先增量。</summary>
    private long FullRefreshRowLimit => options.Value.FullRefreshRowLimit;

    public static string StateKey(string table) => $"mirror/{table}";

    /// <summary>执行一次镜像同步(增量水位持久化在 legacy_mirror.etl_sync_state,重跑安全)。</summary>
    public async Task<SyncResult> ExecuteAsync(
        MySqlConnection mySql, NpgsqlConnection pg,
        string database, LegacyTableInfo info, string mode, CancellationToken ct = default)
    {
        await EnsureBadRowsTableAsync(pg, ct);
        // 安全审查 MP4(2026-09-12):列结构走 TTL 缓存——签名缓存只省 DDL,information_schema
        // 查询仍每轮每作业一次;DDL 演进罕见,5 分钟 TTL 足够,签名不匹配仍会触发建表/补列重查
        var columns = await LoadColumnsCachedAsync(mySql, database, info.Name, ct);
        // 审查 2026-09-08 B-12:镜像表 DDL 按(表,列签名)缓存——同签名跳过建表/补列,
        // 消灭每轮每作业的 information_schema 扫描与逐列 ALTER;老库加列演进时签名变化自动失效重跑
        var signature = $"{info.Name}:{string.Join(',', columns.Select(c => c.Name + ':' + c.PgType))}";
        if (!ensuredTableSignatures.Contains(signature))
        {
            await EnsureTableAsync(pg, info.Name, columns, info, ct);
            ensuredTableSignatures.Add(signature);
        }

        // 技术债清单 3.2(B-10):auto 模式首次判定后固化在 etl_sync_state.sync_mode,
        // 不再每轮按 InnoDB 采样行数(±50% 误差)重判——阈值附近的表此前会在 full/incremental 间抖动
        var useIncremental = mode switch
        {
            "full" => false,
            "incremental" => info.CanIncremental ? true : throw new InvalidOperationException(
                $"{info.Name} 不具备增量条件(需自增列 + 单列主键),请改用 full"),
            _ => await ResolveAutoModeAsync(pg, info, ct),
        };

        var sw = Stopwatch.StartNew();
        long rows;
        long? lastId = null;
        if (useIncremental)
        {
            (rows, lastId) = await SyncIncrementalAsync(mySql, pg, database, info, columns, ct);
        }
        else
        {
            (rows, lastId) = await SyncFullAsync(mySql, pg, database, info, columns, ct);
        }

        // C-P1-10:增量路径每批已在事务内落账行数,这里只补记本轮时长;审查 B-14:
        // total_rows 口径分模式——增量累计,全量替换(整表刷 100 次 total_rows 累计 500 万是假数)
        await EtlStateStore.UpsertRunAsync(pg, null, StateKey(info.Name), null, sw.Elapsed,
            useIncremental ? 0 : rows, ct, accumulateRows: useIncremental);
        return new SyncResult(info.Name, useIncremental ? "增量" : "全量", rows, sw.Elapsed, lastId);
    }

    // ---- 坏行落库(审查 2026-09-09 技术债清单 3.3/B-5 剩余):跳过不再是"日志即终点" ----

    /// <summary>一条归一化失败的坏行:定位信息 + 原因 + 原始值快照(JSON)。</summary>
    private sealed record MirrorBadRow(string SourceTable, string? SourcePk, string FailedColumn, string Reason, string RawValues);

    /// <summary>坏行表 DDL 已确保标记(daemon 顺序执行/CLI 串行,进程内缓存即可)。</summary>
    private bool badRowsTableEnsured;

    /// <summary>坏行表:镜像同步归一化失败被跳过的行,落原始值与原因,闭环可追溯(重跑/对账依据)。</summary>
    private async Task EnsureBadRowsTableAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        if (badRowsTableEnsured)
        {
            return;
        }

        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;
            CREATE TABLE IF NOT EXISTS legacy_mirror.mirror_bad_rows (
                id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                source_table  text NOT NULL,
                source_pk     text,
                failed_column text,
                reason        text NOT NULL,
                raw_values    jsonb,
                batched_at    timestamp NOT NULL DEFAULT now()
            );
            CREATE INDEX IF NOT EXISTS ix_mirror_bad_rows_table
                ON legacy_mirror.mirror_bad_rows(source_table, batched_at);
            """;
        await cmd.ExecuteNonQueryAsync(ct);
        badRowsTableEnsured = true;
    }

    /// <summary>
    /// 逐列归一化一行:成功返回 true 并产出落库值;失败返回 false,把"主键定位 + 失败列 +
    /// 原因 + 整行原始值快照"登记进 badRows,由调用方批量写入 mirror_bad_rows。
    /// 原始值取 reader.GetValue 的 ToString 形态——目标是可追溯/可重放,不承诺类型保真。
    /// </summary>
    private static bool TryNormalizeRow(
        MySqlDataReader reader, List<MirrorColumn> columns, LegacyTableInfo info, string table,
        List<MirrorBadRow> badRows, out object?[] values)
    {
        values = new object?[columns.Count];
        for (var i = 0; i < columns.Count; i++)
        {
            if (reader.IsDBNull(i))
            {
                values[i] = null;
                continue;
            }

            var value = reader.GetValue(i);
            try
            {
                values[i] = TypeMap.Normalize(value);
            }
            catch (Exception ex)
            {
                // 安全审查 MP1(2026-09-12):原始值快照(raw 字典 + 逐列 ToString)此前在成功路径上
                // 每行每列无条件分配,全量刷/大表增量下是持续 GC 压力——快照只在归一化失败、
                // 落 mirror_bad_rows 时才有消费者,故延迟到本失败分支按当前行重建
                // (reader 仍定位在当前行,列可重读)
                var pkColumn = info.AutoIncColumn ?? info.PrimaryKey.FirstOrDefault();
                var pkIndex = pkColumn is null ? -1 : columns.FindIndex(c => c.SourceName == pkColumn);
                badRows.Add(new MirrorBadRow(
                    table,
                    pkIndex >= 0 ? reader.GetValue(pkIndex)?.ToString() : null,
                    columns[i].SourceName,
                    TruncateReason(ex.Message),
                    JsonSerializer.Serialize(BuildRawSnapshot(reader, columns))));
                return false;
            }
        }

        return true;
    }

    /// <summary>坏行原始值快照(逐列 ToString 形态,可追溯/可重放),仅在归一化失败分支构建(MP1)。</summary>
    private static Dictionary<string, string?> BuildRawSnapshot(MySqlDataReader reader, List<MirrorColumn> columns)
    {
        var raw = new Dictionary<string, string?>(columns.Count);
        for (var i = 0; i < columns.Count; i++)
        {
            raw[columns[i].SourceName] = reader.IsDBNull(i) ? null : reader.GetValue(i)?.ToString();
        }

        return raw;
    }

    /// <summary>坏行原因截断(异常消息可能携带超长上下文;DB 行内文本按 500 字符收敛)。</summary>
    private static string TruncateReason(string message) =>
        message.Length <= 500 ? message : message[..500];

    /// <summary>
    /// 安全审查 MP2 修正:流中坏行分批落库的专用连接(与 COPY 导入连接隔离,规避单连接串行约束)。
    /// 坏行表由 ExecuteAsync 开头的 EnsureBadRowsTableAsync 在主连接上建好,同库对第二连接可见。
    /// </summary>
    private static async Task<NpgsqlConnection> OpenBadRowConnectionAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(pg.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// 把坏行批量写入 mirror_bad_rows。
    /// 安全审查 MP2(2026-09-12):改 COPY BINARY 批量写入——此前逐行一条 NpgsqlCommand,
    /// 大面积脏值(整列脏值的表全量刷可达万级阈值)时放大为万次往返;
    /// 传入 tx 时 COPY 随连接当前事务提交,坏行与镜像内容的同事务口径不变。
    /// </summary>
    private static async Task WriteBadRowsAsync(
        NpgsqlConnection pg, NpgsqlTransaction? tx, List<MirrorBadRow> badRows, CancellationToken ct)
    {
        if (badRows.Count == 0)
        {
            return;
        }

        await using var writer = await pg.BeginBinaryImportAsync(
            "COPY legacy_mirror.mirror_bad_rows (source_table, source_pk, failed_column, reason, raw_values) FROM STDIN (FORMAT BINARY)", ct);
        foreach (var bad in badRows)
        {
            await writer.StartRowAsync(ct);
            await writer.WriteAsync(bad.SourceTable, NpgsqlDbType.Text, ct);
            if (bad.SourcePk is null)
            {
                await writer.WriteNullAsync(ct);
            }
            else
            {
                await writer.WriteAsync(bad.SourcePk, NpgsqlDbType.Text, ct);
            }

            if (bad.FailedColumn is null)
            {
                await writer.WriteNullAsync(ct);
            }
            else
            {
                await writer.WriteAsync(bad.FailedColumn, NpgsqlDbType.Text, ct);
            }

            await writer.WriteAsync(bad.Reason, NpgsqlDbType.Text, ct);
            await writer.WriteAsync(bad.RawValues, NpgsqlDbType.Jsonb, ct);
        }

        await writer.CompleteAsync(ct);
    }

    /// <summary>
    /// auto 模式解析(技术债清单 3.2/B-10):首次判定(采样行数 > 全量刷阈值 且 具备增量能力)
    /// 后把结论固化到 etl_sync_state.sync_mode,后续轮次直接沿用——同一表连续 N 轮模式不再漂移;
    /// 固化值与当前表能力冲突(如源表撤掉自增列)时重新判定并覆写。注意增量的如实语义:
    /// 水位只按自增列单向推进,旧行 UPDATE/DELETE 不会重同步,需旧行最新值的表应显式配 full
    /// (并配合 verify 对账动词定期核对两侧差异)。
    /// </summary>
    private async Task<bool> ResolveAutoModeAsync(NpgsqlConnection pg, LegacyTableInfo info, CancellationToken ct)
    {
        var stateKey = StateKey(info.Name);
        switch (await EtlStateStore.GetSyncModeAsync(pg, stateKey, ct))
        {
            case "incremental" when info.CanIncremental:
                return true;
            case "full":
                return false;
        }

        var useIncremental = info.Rows > FullRefreshRowLimit && info.CanIncremental;
        if (info.Rows > FullRefreshRowLimit && !info.CanIncremental)
        {
            logger.LogWarning("{Table} 行数 {Rows} 超过全量刷阈值但无法增量(自增列须为主键),按全量执行并固化为 full", info.Name, info.Rows);
        }

        await EtlStateStore.SetSyncModeAsync(pg, null, stateKey, useIncremental ? "incremental" : "full", ct);
        return useIncremental;
    }

    /// <summary>从 information_schema 读列清单(按原始序),推导 PG 类型与小写列名。</summary>
    public static async Task<List<MirrorColumn>> LoadColumnsAsync(MySqlConnection connection, string database, string table, CancellationToken ct)
    {
        var columns = new List<MirrorColumn>();
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = """
            SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE,
                   IFNULL(CHARACTER_MAXIMUM_LENGTH, 0), IFNULL(NUMERIC_PRECISION, 0), IFNULL(NUMERIC_SCALE, 0)
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = @db AND TABLE_NAME = @t
            ORDER BY ORDINAL_POSITION
            """;
        cmd.Parameters.AddWithValue("@db", database);
        cmd.Parameters.AddWithValue("@t", table);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var source = reader.GetString(0);
            columns.Add(new MirrorColumn(
                source,
                source.ToLowerInvariant(),
                TypeMap.ToPostgresType(reader.GetString(1), reader.GetString(2), reader.GetInt64(3), reader.GetInt32(4), reader.GetInt32(5))));
        }

        if (columns.Count == 0)
        {
            throw new InvalidOperationException($"表不存在或无列:{database}.{table}");
        }

        if (columns.Select(c => c.Name).Distinct().Count() != columns.Count)
        {
            throw new InvalidOperationException($"{table} 小写化后列名冲突,暂不支持镜像");
        }

        return columns;
    }

    /// <summary>建 legacy_mirror schema 与镜像表(存在即跳过;新列自动补挂,容忍老库加列演进)。</summary>
    public static async Task EnsureTableAsync(NpgsqlConnection pg, string table, List<MirrorColumn> columns, LegacyTableInfo info, CancellationToken ct)
    {
        await using (var cmd = pg.CreateCommand())
        {
            cmd.CommandText = "CREATE SCHEMA IF NOT EXISTS legacy_mirror";
            await cmd.ExecuteNonQueryAsync(ct);
        }

        // 标识符只能来自库表元数据,白名单校验后内插,杜绝拼接注入面
        var safeTable = Guard(table);
        var defs = string.Join(", ", columns.Select(c => $"{Guard(c.Name)} {c.PgType}"));
        var pk = info.PrimaryKey.Count == 1 ? $", PRIMARY KEY ({Guard(info.PrimaryKey[0].ToLowerInvariant())})" : "";
        var stgTable = StagingTable(info.Name);
        var stgDefs = string.Join(", ", columns.Select(c => $"{Guard(c.Name)} {StagingPgType(c.PgType)}"));
        await using (var cmd = pg.CreateCommand())
        {
            // P-5:镜像表配套 staging 中转表(同列、无主键无约束;date 放宽为 timestamp 便于 COPY 直写,
            // 合并时由 INSERT...SELECT 赋值 cast 还原),供"COPY 批量导入 + 单条合并"使用
            cmd.CommandText = $"CREATE TABLE IF NOT EXISTS legacy_mirror.{stgTable} ({stgDefs})";
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using (var cmd = pg.CreateCommand())
        {
            cmd.CommandText = $"CREATE TABLE IF NOT EXISTS legacy_mirror.{safeTable} ({defs}{pk})";
            await cmd.ExecuteNonQueryAsync(ct);
        }

        // 演进容忍:老库后加的列在下一轮同步自动补上(目标表与 staging 同步补)
        foreach (var c in columns)
        {
            await using var cmd = pg.CreateCommand();
            cmd.CommandText = $"""
                ALTER TABLE legacy_mirror.{safeTable} ADD COLUMN IF NOT EXISTS {Guard(c.Name)} {c.PgType};
                ALTER TABLE legacy_mirror.{stgTable} ADD COLUMN IF NOT EXISTS {Guard(c.Name)} {StagingPgType(c.PgType)};
                """;
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// 全量刷(P-5):流式 COPY 进 staging + 影子表重灌 + RENAME 原子换装。
    /// 审查 MIG-02:换装不再 TRUNCATE 在线表——原"TRUNCATE + INSERT…SELECT"的 ACCESS EXCLUSIVE
    /// 锁要持续到数百万行重灌提交,期间镜像表所有读(含主系统查询)被阻塞;改影子表方案后
    /// 重灌发生在与在线表无锁竞争的影子表上,事务内只做瞬时 rename 交换,读侧阻塞窗口毫秒级。
    /// 中断整体回滚,老镜像原样保留,不再出现"半截镜像"。
    /// </summary>
    private async Task<(long Rows, long? LastId)> SyncFullAsync(MySqlConnection mySql, NpgsqlConnection pg, string database, LegacyTableInfo info, List<MirrorColumn> columns, CancellationToken ct)
    {
        var safeTable = Guard(info.Name);
        var stgTable = StagingTable(info.Name);
        var selectList = string.Join(", ", columns.Select(c => MySqlIdent(c.SourceName)));
        var names = string.Join(", ", columns.Select(c => Guard(c.Name)));
        var types = columns.Select(c => CopyType(c.PgType)).ToArray();
        var copySql = $"COPY legacy_mirror.{stgTable} ({names}) FROM STDIN (FORMAT BINARY)";

        // 审查 MIG-NET-06:目标表 TRUNCATE 不再与跨库全量读取同事务——原实现 TRUNCATE 强锁
        // 会覆盖整个 MySQL 读取+网络传输过程,源端变慢时锁时长不可控。改为:
        // 事务外清空并填充 staging(COPY 自含事务;advisory lock 已保证无并发写者),
        // 完成后开短事务一次换装目标表(TRUNCATE + 合并),锁窗口只剩本地两条语句
        await using (var clear = new NpgsqlCommand($"TRUNCATE legacy_mirror.{stgTable}", pg))
        {
            await clear.ExecuteNonQueryAsync(ct);
        }

        long total = 0;
        var badRows = new List<MirrorBadRow>();
        // 安全审查 MP2 修正(2026-09-12):流中坏行分批落库的专用连接——COPY 导入进行中,
        // 同一条 pg 连接不允许发起第二条命令(Npgsql 单连接串行,"A command is already in
        // progress",原逐行 INSERT 版本同样非法,本缺陷由阈值 flush 触发路径暴露);惰性开启,
        // 常态(坏行未达阈值)零开销。中间批次为事务外自动提交,与既有"分批落库不强求同事务"
        // 语义一致(审查 MIG-05);最终批次仍在换装事务内
        NpgsqlConnection? badRowConnection = null;
        try
        {
            // 审查 2026-09-08 B-5:坏行单遍跳过并登记(定位信息 + 原始值快照进 badRows),不再中断 COPY 流。
            // 审查 N-4(2026-09-09):改回"边读边 COPY"流式写入 staging——原实现把整表先读进
            // List<object?[]> 内存缓冲,作业显式配 full 时行数不受 FullRefreshRowLimit 约束,
            // 大表(数十万行 × 每行一个 object[])足以 OOM 拖垮常驻服务;与增量路径口径一致。
            // 流中途异常时 staging 残页由下次全量的 TRUNCATE 清空,目标表只在最后短事务换装,
            // "全成功才换装"的原子性不受影响。
            await using (var writer = await pg.BeginBinaryImportAsync(copySql, ct))
            {
                await using (var source = mySql.CreateCommand())
                {
                    source.CommandText = $"SELECT {selectList} FROM {MySqlIdent(database)}.{MySqlIdent(info.Name)}";
                    source.CommandTimeout = 300;
                    await using var reader = await source.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                    {
                        if (!TryNormalizeRow(reader, columns, info, info.Name, badRows, out var values))
                        {
                            logger.LogWarning("{Table} 行(第 {Row} 行)归一化失败已跳过并登记 mirror_bad_rows", info.Name, total + 1);
                            // 审查 MIG-05:坏行达到阈值即分批落库并清空,防大面积归一化失败时
                            // 缓冲无界增长(合法大表也可能整列脏值)
                            if (badRows.Count >= BadRowFlushThreshold)
                            {
                                badRowConnection ??= await OpenBadRowConnectionAsync(pg, ct);
                                await WriteBadRowsAsync(badRowConnection, null, badRows, ct);
                                badRows.Clear();
                            }

                            continue;
                        }

                        await WriteCopyRowAsync(writer, values, types, ct);
                        total++;
                    }
                }

                await writer.CompleteAsync(ct);
            }
        }
        finally
        {
            if (badRowConnection is not null)
            {
                await badRowConnection.DisposeAsync();
            }
        }

        // 审查 MIG-02:影子表 + RENAME 原子换装(换装事务内两次 rename 对其他会话原子可见,无中间态)
        var shadowTable = Guard(info.Name + "__new");
        var oldTable = Guard(info.Name + "__old");

        // 残留清理:上轮换装成功但事务外 DROP 被中断时,__old/__new 残表在此兜底移除(在线表不受影响)
        await using (var cleanup = new NpgsqlCommand(
            $"DROP TABLE IF EXISTS legacy_mirror.{shadowTable}; DROP TABLE IF EXISTS legacy_mirror.{oldTable}", pg))
        {
            await cleanup.ExecuteNonQueryAsync(ct);
        }

        await using (var tx = await pg.BeginTransactionAsync(ct))
        {
            // 1) 影子表按在线表结构重建(INCLUDING ALL 覆盖列类型/默认值/索引/约束),重灌 staging 数据
            await using (var createShadow = new NpgsqlCommand(
                $"CREATE TABLE legacy_mirror.{shadowTable} (LIKE legacy_mirror.{safeTable} INCLUDING ALL)", pg, tx))
            {
                await createShadow.ExecuteNonQueryAsync(ct);
            }

            await using (var merge = new NpgsqlCommand(
                $"INSERT INTO legacy_mirror.{shadowTable} ({names}) SELECT {names} FROM legacy_mirror.{stgTable}", pg, tx))
            {
                await merge.ExecuteNonQueryAsync(ct);
            }

            // 坏行落库与表换装同事务:镜像内容与坏行清单口径一致
            await WriteBadRowsAsync(pg, tx, badRows, ct);

            // 2) 元数据级交换:rename 瞬时完成,不随行数增长;读侧在提交点前后各见完整旧/新表
            await using (var swap = new NpgsqlCommand(
                $"ALTER TABLE legacy_mirror.{safeTable} RENAME TO {oldTable}; ALTER TABLE legacy_mirror.{shadowTable} RENAME TO {safeTable}", pg, tx))
            {
                await swap.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
        }

        // 3) 事务外清理旧表,失败不影响在线表(下轮全量刷开头 DROP IF EXISTS 兜底)
        await using (var drop = new NpgsqlCommand($"DROP TABLE IF EXISTS legacy_mirror.{oldTable}", pg))
        {
            await drop.ExecuteNonQueryAsync(ct);
        }

        // 审查 2026-09-08 B-14:全量刷也回采样源端 max(自增列)——此前恒 null,daemon 落账
        // GREATEST(...,0) 让 last_source_max_id 恒为 0,总览页水位/源端全是假零
        long? lastId = null;
        if (info.AutoIncColumn is not null)
        {
            var pk = Guard(info.AutoIncColumn.ToLowerInvariant());
            await using var maxCmd = pg.CreateCommand();
            maxCmd.CommandText = $"SELECT COALESCE(MAX({pk}), 0) FROM legacy_mirror.{safeTable}";
            lastId = Convert.ToInt64(await maxCmd.ExecuteScalarAsync(ct));
        }

        return (total, lastId);
    }

    /// <summary>
    /// 增量:自增列水位推进,每轮只拉取自增 ID 大于水位的行;ON CONFLICT 仅兜底批内同键冲突,不是全行同步。
    /// 如实语义:水位只按自增列单向推进,老库对旧行(自增 ID ≤ 水位)的 UPDATE 不会重新同步,
    /// 镜像旧行可能滞后于源;需要旧行最新值的表应改用 full 全量刷。水位与数据同事务,断点续传。
    /// P-5:每批边读边流式 COPY 进 staging,再一条 INSERT...SELECT...ON CONFLICT 整批合并,不再逐行 upsert。
    /// </summary>
    private async Task<(long Rows, long LastId)> SyncIncrementalAsync(MySqlConnection mySql, NpgsqlConnection pg, string database, LegacyTableInfo info, List<MirrorColumn> columns, CancellationToken ct)
    {
        var autoIndex = columns.FindIndex(c => c.SourceName == info.AutoIncColumn);
        var safeTable = Guard(info.Name);
        var stgTable = StagingTable(info.Name);
        // 审查 MIG-04:pk 保留带引用形态用于 SQL 拼接;列排除比较必须用裸名——
        // Guard 产出的是带双引号的 "\"id\"",与 columns 的裸名 "id" 永不相等,
        // DO UPDATE SET 会包含主键列(当前等值赋同值无害,但属潜伏逻辑错误)
        var pkBare = info.PrimaryKey[0].ToLowerInvariant();
        var pk = Guard(pkBare);
        var selectList = string.Join(", ", columns.Select(c => MySqlIdent(c.SourceName)));
        var names = string.Join(", ", columns.Select(c => Guard(c.Name)));
        // 审查 MIG-04:按裸名比较排除主键列(SQL 里仍以带引用的 pk 拼 ON CONFLICT 目标)
        var updates = string.Join(", ", columns.Where(c => c.Name != pkBare).Select(c => $"{Guard(c.Name)} = EXCLUDED.{Guard(c.Name)}"));
        var types = columns.Select(c => CopyType(c.PgType)).ToArray();
        var copySql = $"COPY legacy_mirror.{stgTable} ({names}) FROM STDIN (FORMAT BINARY)";
        var mergeSql = updates.Length == 0
            ? $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM legacy_mirror.{stgTable} ON CONFLICT ({pk}) DO NOTHING"
            : $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM legacy_mirror.{stgTable} ON CONFLICT ({pk}) DO UPDATE SET {updates}";

        long total = 0;
        // 审查 MIG-NET-10:lastId 以当前水位初始化——本轮无新数据时返回原水位,
        // 不再把运行历史的 watermark_after 误写成 0;循环内提交后随 batchMaxId 推进
        var lastId = await EtlStateStore.GetLastIdAsync(pg, StateKey(info.Name), ct);
        // 审查 MIG-NET-01:本轮首块做重叠回读(块间边界由下一轮的重叠再覆盖)
        var firstChunk = true;
        while (true)
        {
            var watermark = lastId;

            // 审查 MIG-NET-01:窗口 = (水位−重叠, MAX(ID)],本轮首块重叠回读覆盖迟交事务,尾部天然排空
            var sourceMax = await QuerySourceMaxAsync(mySql, database, info.Name, info.AutoIncColumn!, ct);
            // 审查 2026-09-08 B-13:窗口计算统一走纯函数 ComputeIncrementalWindow——
            // 原此处内联实现与该函数(及其单测)三份并存,漂移后测试仍绿
            if (ComputeIncrementalWindow(sourceMax, watermark, firstChunk ? OverlapIds : 0) is not { } window)
            {
                break;
            }

            var fromId = window.FromExclusive;

            await using var tx = await pg.BeginTransactionAsync(ct);
            // staging 必须先清:COPY 只追加,上一批/上次中断的残留行会混入本次合并
            await using (var clear = new NpgsqlCommand($"TRUNCATE legacy_mirror.{stgTable}", pg, tx))
            {
                await clear.ExecuteNonQueryAsync(ct);
            }

            // 审查 2026-09-08 B-5:先归一化缓冲再 COPY——单行脏值只跳过该行(带定位日志),
            // 不再让 COPY 流中途异常整批回滚、水位永久卡死
            var badRows = new List<MirrorBadRow>();
            long batchRows = 0;
            long batchMaxId = watermark;
            firstChunk = false;
            await using (var source = mySql.CreateCommand())
            {
                source.CommandText = $"SELECT {selectList} FROM {MySqlIdent(database)}.{MySqlIdent(info.Name)} WHERE {MySqlIdent(info.AutoIncColumn!)} > @w AND {MySqlIdent(info.AutoIncColumn!)} <= @u ORDER BY {MySqlIdent(info.AutoIncColumn!)} LIMIT @n";
                source.Parameters.AddWithValue("@w", fromId);
                source.Parameters.AddWithValue("@u", sourceMax);
                source.Parameters.AddWithValue("@n", BatchSize);
                source.CommandTimeout = 300;
                await using var reader = await source.ExecuteReaderAsync(ct);
                await using var writer = await pg.BeginBinaryImportAsync(copySql, ct);
                while (await reader.ReadAsync(ct))
                {
                    if (!TryNormalizeRow(reader, columns, info, info.Name, badRows, out var values))
                    {
                        logger.LogWarning("{Table} 行(自增={AutoId})归一化失败已跳过并登记 mirror_bad_rows", info.Name, reader.GetValue(autoIndex));
                        continue;
                    }

                    await WriteCopyRowAsync(writer, values, types, ct);
                    batchRows++;
                    // 自增列可能是 int/uint(非 bigint),统一 Convert 取宽,否则水位不前进会死循环
                    var id = Convert.ToInt64(reader.GetValue(autoIndex));
                    if (id > batchMaxId)
                    {
                        batchMaxId = id;
                    }
                }

                await writer.CompleteAsync(ct);
            }

            if (batchRows == 0)
            {
                // 审查 B-5:整批皆坏行时也把水位推进到本批最大 ID——坏行不能永久卡死后续数据
                if (batchMaxId > watermark)
                {
                    await EtlStateStore.UpsertRunAsync(pg, null, StateKey(info.Name), batchMaxId, TimeSpan.Zero, 0, ct);
                    lastId = batchMaxId;
                }

                await WriteBadRowsAsync(pg, null, badRows, ct);
                break;
            }

            long affected;
            await using (var merge = new NpgsqlCommand(mergeSql, pg, tx))
            {
                affected = await merge.ExecuteNonQueryAsync(ct);
            }

            // 坏行落库与合并/水位同事务:镜像内容与坏行清单口径一致
            await WriteBadRowsAsync(pg, tx, badRows, ct);
            await EtlStateStore.UpsertRunAsync(pg, tx, StateKey(info.Name), batchMaxId, TimeSpan.Zero, batchRows, ct);
            await tx.CommitAsync(ct);
            total += affected;
            lastId = batchMaxId;

            if (batchRows < BatchSize)
            {
                break;
            }
        }

        return (total, lastId);
    }

    /// <summary>MP4:列结构 TTL 缓存(键=库,表;单调时钟 5 分钟过期;daemon 顺序/CLI 串行,无并发)。</summary>
    private readonly ConcurrentDictionary<(string Db, string Table), (long LoadedTick, List<MirrorColumn> Columns)> columnCache = new();
    private const long ColumnCacheTtlMs = 5 * 60 * 1000;

    private async Task<List<MirrorColumn>> LoadColumnsCachedAsync(
        MySqlConnection mySql, string database, string table, CancellationToken ct)
    {
        var key = (database, table);
        if (columnCache.TryGetValue(key, out var hit) && Environment.TickCount64 - hit.LoadedTick < ColumnCacheTtlMs)
        {
            return hit.Columns;
        }

        var columns = await LoadColumnsAsync(mySql, database, table, ct);
        columnCache[key] = (Environment.TickCount64, columns);
        return columns;
    }

    /// <summary>审查 2026-09-08 B-12:已确保的镜像表签名((表,列名:类型)清单)缓存——
    /// 同签名跳过建表/补列 DDL,消灭每轮 information_schema 扫描与逐列 ALTER;
    /// 老库加列演进时签名变化自动失效重跑。daemon 顺序执行/CLI 串行,无并发访问。</summary>
    private readonly HashSet<string> ensuredTableSignatures = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>增量重叠回读量(审查 MIG-NET-01):每轮首块多回读的 ID 段,覆盖迟交事务;目标端 upsert 幂等去重。</summary>
    internal const long OverlapIds = 1000;

    /// <summary>审查 MIG-05:全量刷坏行缓冲的分批落库阈值,内存占用有界。</summary>
    internal const int BadRowFlushThreshold = 10_000;

    /// <summary>
    /// 增量窗口纯函数(审查 MIG-NET-01:替代旧"MAX(ID)−固定扣留 1000"口径——固定扣留使行数不足
    /// 1000 的表永不导入、停更表永久缺尾 1000 行且永不收敛)。新口径:窗口 = (水位−重叠回读量, 源端 MAX(ID)],
    /// 每轮首块多回读 OverlapIds 一段,靠目标端幂等 upsert(ON CONFLICT DO UPDATE)去重,既覆盖
    /// "ID 已分配但事务迟交"的行,又让尾部天然排空;水位仍推进到本轮实际读到的最大 ID。
    /// 返回 null = 源端无任何可拉区间。
    /// </summary>
    internal static (long FromExclusive, long ToInclusive)? ComputeIncrementalWindow(long sourceMax, long watermark, long overlap = 1000)
    {
        var from = Math.Max(0, watermark - overlap);
        return sourceMax > from ? (from, sourceMax) : null;
    }

    /// <summary>源表当前 MAX(ID)(C-P1-1 安全窗口上界依据);自增列可能是 int/uint,统一 Convert 取宽。</summary>
    private static async Task<long> QuerySourceMaxAsync(MySqlConnection mySql, string database, string table, string idColumn, CancellationToken ct)
    {
        await using var cmd = mySql.CreateCommand();
        cmd.CommandText = $"SELECT COALESCE(MAX({MySqlIdent(idColumn)}), 0) FROM {MySqlIdent(database)}.{MySqlIdent(table)}";
        cmd.CommandTimeout = 120;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    /// <summary>staging 中转表名(P-5):stg_ 前缀 + 已过白名单的表名;老库表名远短于 PG 63 字节标识符上限,无截断冲突。</summary>
    /// <summary>staging 表名:原始标识符加 stg_ 前缀后统一走 Guard 引用(审查 MIG-NET-13,勿传已引用名)。</summary>
    internal static string StagingTable(string rawIdentifier) => Guard("stg_" + rawIdentifier);

    /// <summary>
    /// staging 列类型:与镜像表一致,唯 date 放宽为 timestamp——COPY 二进制写 date 期望 DateOnly,
    /// 老库读出的是 DateTime;放宽后 DateTime 直写无歧义,合并时由 INSERT...SELECT 赋值 cast 还原为 date
    /// (与原参数化插入路径"timestamp → date 隐式转换"的语义一致)。
    /// </summary>
    internal static string StagingPgType(string pgType) => pgType == "date" ? "timestamp without time zone" : pgType;

    /// <summary>
    /// PG 列类型 → COPY 二进制写入的 NpgsqlDbType(仅覆盖 TypeMap.ToPostgresType 的产出集合)。
    /// date → Timestamp 与 staging 放宽配套;numeric(p[,s]) 前缀匹配;varchar(n)/未知一律 Text 兜底。
    /// </summary>
    internal static NpgsqlDbType CopyType(string pgType) => (pgType.StartsWith("numeric") ? "numeric" : pgType) switch
    {
        "boolean" => NpgsqlDbType.Boolean,
        "smallint" => NpgsqlDbType.Smallint,
        "integer" => NpgsqlDbType.Integer,
        "bigint" => NpgsqlDbType.Bigint,
        "numeric" => NpgsqlDbType.Numeric,
        "real" => NpgsqlDbType.Real,
        "double precision" => NpgsqlDbType.Double,
        "bytea" => NpgsqlDbType.Bytea,
        "date" => NpgsqlDbType.Timestamp,
        "timestamp without time zone" => NpgsqlDbType.Timestamp,
        "time without time zone" => NpgsqlDbType.Time,
        "jsonb" => NpgsqlDbType.Jsonb,
        _ => NpgsqlDbType.Text,
    };

    /// <summary>向 COPY 二进制流写入一行:空值 WriteNull,其余按列的 NpgsqlDbType 写入(全量/增量共用)。</summary>
    private static async Task WriteCopyRowAsync(NpgsqlBinaryImporter writer, object?[] values, NpgsqlDbType[] types, CancellationToken ct)
    {
        await writer.StartRowAsync(ct);
        for (var i = 0; i < values.Length; i++)
        {
            if (values[i] is null)
            {
                await writer.WriteNullAsync(ct);
            }
            else
            {
                await writer.WriteAsync(values[i], types[i], ct);
            }
        }
    }

    /// <summary>
    /// 标识符白名单校验 + PostgreSQL 引用(审查 MIG-NET-13:校验与引用分离——白名单仍只放行
    /// 字母/数字/下划线,输出统一加双引号,保留字表名/列名不再产生语法错误;镜像表/列全小写场景
    /// 引用前后指向同一对象,存量部署无迁移影响)。超 63 字节的标识符会被 PG 静默截断并可能碰撞,直接拒绝。
    /// </summary>
    internal static string Guard(string identifier)
    {
        if (!identifier.All(c => char.IsLetterOrDigit(c) || c == '_'))
        {
            throw new InvalidOperationException($"非法标识符:{identifier}");
        }

        if (System.Text.Encoding.UTF8.GetByteCount(identifier) > 63)
        {
            throw new NotSupportedException(
                $"标识符 {identifier} 超过 PostgreSQL 63 字节标识符上限,会被截断并与截断后同名标识符冲突;请先在源库改名");
        }

        return '"' + identifier + '"';
    }

    /// <summary>
    /// MySQL 标识符安全引用(安全审查补充报告 B6)。
    /// 此前 database/table/column 一律反引号直接内插(未过 Guard),老库若存在含反引号的标识符
    /// 即可突破引号形成 MySQL 侧注入。此处按标准 MySQL 规则引用:反引号包裹 + 内嵌反引号翻倍转义,
    /// 对任何合法标识符都是无侵入的,不会像 Guard 那样把合规列名(如驼峰)拒之门外。
    /// </summary>
    internal static string MySqlIdent(string identifier)
    {
        if (identifier.AsSpan().IndexOfAny('\r', '\n', '\0') >= 0)
        {
            throw new InvalidOperationException($"非法标识符(含控制字符):{identifier}");
        }

        return "`" + identifier.Replace("`", "``") + "`";
    }
}
