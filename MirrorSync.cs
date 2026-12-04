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

    /// <summary>
    /// 一条归一化失败的坏行:定位信息 + 原因 + 原始值快照(JSON)。
    /// S0-04:增加源世代与问题版本,与源键一起构成稳定身份;同一坏行重扫只累加观察次数,不重复登记。
    /// </summary>
    private sealed record MirrorBadRow(
        string SourceTable,
        string? SourcePk,
        string? FailedColumn,
        string Reason,
        string RawValues,
        int SourceEpoch = 1,
        string IssueVersion = BadRowIssueVersion);

    /// <summary>归一化问题的版本号(签名变更即视为新的坏行身份,保留旧记录)。</summary>
    private const string BadRowIssueVersion = "mirror-normalize-v1";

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
                id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                source_table     text NOT NULL,
                source_pk        text,
                failed_column    text,
                reason           text NOT NULL,
                raw_values       jsonb,
                batched_at       timestamp NOT NULL DEFAULT now()
            );
            CREATE INDEX IF NOT EXISTS ix_mirror_bad_rows_table
                ON legacy_mirror.mirror_bad_rows(source_table, batched_at);

            -- S0-04:存量坏行表升级(保留原记录,新列可空/带默认值,历史行 bad_row_key 为空不受唯一约束)
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS source_epoch integer NOT NULL DEFAULT 1;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS bad_row_key text;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS issue_version text NOT NULL DEFAULT 'mirror-normalize-v1';
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS occurrence_count integer NOT NULL DEFAULT 1;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS first_seen_at timestamp NOT NULL DEFAULT now();
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS last_seen_at timestamp NOT NULL DEFAULT now();
            CREATE UNIQUE INDEX IF NOT EXISTS ux_mirror_bad_rows_key
                ON legacy_mirror.mirror_bad_rows(bad_row_key) WHERE bad_row_key IS NOT NULL;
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

        // S0-04:按稳定身份 upsert——同一坏行重扫只累加 occurrence_count/last_seen_at,
        // 不产生重复隔离行,也不覆盖首次登记的原始值快照。
        // 行数受 BadRowFlushThreshold 约束,分块多值 INSERT(每行 8 个参数)避免参数上限。
        const int chunkSize = 200;
        for (var offset = 0; offset < badRows.Count; offset += chunkSize)
        {
            var chunk = badRows.Skip(offset).Take(chunkSize).ToList();
            var values = new List<string>(chunk.Count);
            var parameters = new List<NpgsqlParameter>(chunk.Count * 8);
            for (var i = 0; i < chunk.Count; i++)
            {
                var bad = chunk[i];
                var b = i * 8;
                values.Add($"(${b + 1}, ${b + 2}, ${b + 3}, ${b + 4}, ${b + 5}::jsonb, ${b + 6}, ${b + 7}, ${b + 8})");
                parameters.Add(new NpgsqlParameter { Value = bad.SourceTable });
                parameters.Add(new NpgsqlParameter { Value = (object?)bad.SourcePk ?? DBNull.Value });
                parameters.Add(new NpgsqlParameter { Value = (object?)bad.FailedColumn ?? DBNull.Value });
                parameters.Add(new NpgsqlParameter { Value = bad.Reason });
                parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = bad.RawValues });
                parameters.Add(new NpgsqlParameter { Value = bad.SourceEpoch });
                parameters.Add(new NpgsqlParameter { Value = StableBadRowKey(bad) });
                parameters.Add(new NpgsqlParameter { Value = bad.IssueVersion });
            }

            var cmd = tx is null ? new NpgsqlCommand(null, pg) : new NpgsqlCommand(null, pg, tx);
            await using (cmd)
            {
                cmd.CommandText = $"""
                    INSERT INTO legacy_mirror.mirror_bad_rows
                        (source_table, source_pk, failed_column, reason, raw_values,
                         source_epoch, bad_row_key, issue_version)
                    VALUES {string.Join(", ", values)}
                    ON CONFLICT (bad_row_key) WHERE bad_row_key IS NOT NULL DO UPDATE SET
                        occurrence_count = legacy_mirror.mirror_bad_rows.occurrence_count + 1,
                        last_seen_at = now()
                    """;
                cmd.Parameters.AddRange(parameters.ToArray());
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }
    }

    /// <summary>
    /// 坏行稳定身份:源世代 + 源键 + 失败列 + 原因 + 问题版本;无源键时并入原始值摘要,
    /// 保证同一物理行重扫得到同一键,而不同坏行不会互相吞并。
    /// </summary>
    private static string StableBadRowKey(MirrorBadRow bad)
    {
        var material = string.Join('|',
            bad.SourceTable,
            bad.SourceEpoch.ToString(),
            bad.SourcePk ?? "#",
            bad.FailedColumn ?? "#",
            bad.Reason,
            bad.IssueVersion,
            bad.SourcePk is null ? bad.RawValues : string.Empty);
        return Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(
            System.Text.Encoding.UTF8.GetBytes(material))).ToLowerInvariant();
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
    public static async Task<List<MirrorColumn>> LoadColumnsAsync(MySqlConnection connection, string database, string table, CancellationToken ct,
        MySqlTransaction? transaction = null)
    {
        var columns = new List<MirrorColumn>();
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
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
    private async Task<(long Rows, long LastId)> SyncIncrementalAsync(
        MySqlConnection mySql, NpgsqlConnection pg, string database, LegacyTableInfo info, List<MirrorColumn> columns, CancellationToken ct)
    {
        var autoIndex = columns.FindIndex(c => c.SourceName == info.AutoIncColumn);
        var safeTable = Guard(info.Name);
        var stgTable = StagingTable(info.Name);
        var pkBare = info.PrimaryKey[0].ToLowerInvariant();
        var pk = Guard(pkBare);
        var selectList = string.Join(", ", columns.Select(c => MySqlIdent(c.SourceName)));
        var names = string.Join(", ", columns.Select(c => Guard(c.Name)));
        var types = columns.Select(c => CopyType(c.PgType)).ToArray();
        var copySql = $"COPY legacy_mirror.{stgTable} ({names}) FROM STDIN (FORMAT BINARY)";
        var updateColumns = columns.Where(c => c.Name != pkBare).ToList();
        var updates = string.Join(", ", updateColumns.Select(c => $"{Guard(c.Name)} = EXCLUDED.{Guard(c.Name)}"));
        // S0-04:只有值确实变化才更新——重叠回读不得制造"虚假更新"
        var changedWhere = updateColumns.Count == 0
            ? string.Empty
            : " WHERE " + string.Join(" OR ",
                updateColumns.Select(c => $"{safeTable}.{Guard(c.Name)} IS DISTINCT FROM EXCLUDED.{Guard(c.Name)}"));
        var mergeSql = updates.Length == 0
            ? $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM legacy_mirror.{stgTable} ON CONFLICT ({pk}) DO NOTHING"
            : $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM legacy_mirror.{stgTable} ON CONFLICT ({pk}) DO UPDATE SET {updates}{changedWhere}";

        var jobKey = StateKey(info.Name);
        var committed = await EtlStateStore.GetLastIdAsync(pg, jobKey, ct);
        // 本轮上界固定:运行中新增的源行留给下一轮,保证分页与重叠区间可复现
        var (upperBound, overflowSourceKey) = await QuerySourceMaxCheckedAsync(mySql, database, info.Name, info.AutoIncColumn!, ct);
        // 重叠回读游标独立于已提交水位:先读完 (水位−重叠, 水位],再追到本轮上界
        var scanCursor = Math.Max(0, committed - OverlapIds);
        long totalChanged = 0;

        while (true)
        {
            var pageRows = new List<(long Id, object?[] Values)>(BatchSize);
            var badRows = new List<MirrorBadRow>();
            var pageMaxId = scanCursor;
            var scanned = 0;
            var stopAfterPage = false;

            await using (var source = mySql.CreateCommand())
            {
                source.CommandText = $"SELECT {selectList} FROM {MySqlIdent(database)}.{MySqlIdent(info.Name)} WHERE {MySqlIdent(info.AutoIncColumn!)} > @w AND {MySqlIdent(info.AutoIncColumn!)} <= @u ORDER BY {MySqlIdent(info.AutoIncColumn!)} LIMIT @n";
                source.Parameters.AddWithValue("@w", scanCursor);
                source.Parameters.AddWithValue("@u", upperBound);
                source.Parameters.AddWithValue("@n", BatchSize);
                source.CommandTimeout = 300;
                await using var reader = await source.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    scanned++;
                    long id;
                    try
                    {
                        // 自增列可能是 int/uint,统一 Convert 取宽;无法解析时不得跨过该区间
                        id = Convert.ToInt64(reader.GetValue(autoIndex));
                    }
                    catch (Exception ex)
                    {
                        badRows.Add(new MirrorBadRow(
                            info.Name, null, info.AutoIncColumn,
                            "unparseable-source-key: " + TruncateReason(ex.Message),
                            JsonSerializer.Serialize(BuildRawSnapshot(reader, columns))));
                        stopAfterPage = true;
                        logger.LogError("{Table} 源键无法解析({Column}),停在已提交边界 {Watermark}:{Reason}",
                            info.Name, info.AutoIncColumn, committed, TruncateReason(ex.Message));
                        break;
                    }

                    pageMaxId = id;
                    if (!TryNormalizeRow(reader, columns, info, info.Name, badRows, out var values))
                    {
                        logger.LogWarning("{Table} 行(自增={AutoId})归一化失败已登记 mirror_bad_rows", info.Name, id);
                        continue;
                    }

                    pageRows.Add((id, values));
                }
            }

            if (scanned == 0)
            {
                break;
            }

            // 坏行与水位同事务:整页坏行也推进到本页实际扫描到的最大源键
            var newWatermark = Math.Max(committed, pageMaxId);
            long merged = 0;
            await using (var tx = await pg.BeginTransactionAsync(ct))
            {
                if (pageRows.Count > 0)
                {
                    await using (var clear = new NpgsqlCommand($"TRUNCATE legacy_mirror.{stgTable}", pg, tx))
                    {
                        await clear.ExecuteNonQueryAsync(ct);
                    }

                    await using (var writer = await pg.BeginBinaryImportAsync(copySql, ct))
                    {
                        foreach (var (_, values) in pageRows)
                        {
                            await WriteCopyRowAsync(writer, values, types, ct);
                        }

                        await writer.CompleteAsync(ct);
                    }

                    await using var merge = new NpgsqlCommand(mergeSql, pg, tx);
                    merged = await merge.ExecuteNonQueryAsync(ct);
                }

                await WriteBadRowsAsync(pg, tx, badRows, ct);
                await EtlStateStore.UpsertRunAsync(pg, tx, jobKey, newWatermark, TimeSpan.Zero, merged, ct);
                if (BeforeBatchCommitHook is not null)
                {
                    await BeforeBatchCommitHook(ct);
                }

                await tx.CommitAsync(ct);
            }

            totalChanged += merged;
            logger.LogInformation(
                "{Table} 增量页:扫描 {Scanned} 行(入库 {Merged},坏行 {Bad}),水位 {Before}→{After}",
                info.Name, scanned, merged, badRows.Count, committed, newWatermark);
            committed = newWatermark;

            if (stopAfterPage || pageMaxId <= scanCursor)
            {
                break;
            }

            scanCursor = pageMaxId;
            if (scanned < BatchSize || scanCursor >= upperBound)
            {
                break;
            }
        }

        if (overflowSourceKey is not null)
        {
            // 源键超出 bigint 水位可表达范围:留下定位信息,停在已提交边界,绝不跨过未知区间
            await using var tx = await pg.BeginTransactionAsync(ct);
            await WriteBadRowsAsync(pg, tx,
            [
                new MirrorBadRow(
                    info.Name,
                    overflowSourceKey,
                    info.AutoIncColumn,
                    "unparseable-source-key: 源键超出 bigint 水位范围",
                    $"{{\"max\":\"{overflowSourceKey}\"}}"),
            ], ct);
            await tx.CommitAsync(ct);
            logger.LogError("{Table} 源键最大值 {Max} 超出 bigint 水位范围,停在已提交边界 {Watermark}",
                info.Name, overflowSourceKey, committed);
        }

        return (totalChanged, committed);
    }

    /// <summary>S0-04 测试钩子:批次提交前调用(生产为 null),用于验证"提交前终止"的独立断言。</summary>
    internal Func<CancellationToken, Task>? BeforeBatchCommitHook { get; set; }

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
        var (value, overflow) = await QuerySourceMaxCheckedAsync(mySql, database, table, idColumn, ct);
        return overflow is null
            ? value
            : throw new OverflowException($"源表 {database}.{table}.{idColumn} 最大值 {overflow} 超出 bigint 范围");
    }

    /// <summary>
    /// S0-04:MAX(自增列) 的可判定版本。MySQL 对 bigint unsigned 返回 decimal/ulong,
    /// 超出 long.MaxValue 时无法作为水位;返回溢出原值,由调用方登记坏行并停在已提交边界。
    /// </summary>
    internal static async Task<(long Value, string? Overflow)> QuerySourceMaxCheckedAsync(
        MySqlConnection mySql, string database, string table, string idColumn, CancellationToken ct)
    {
        await using var cmd = mySql.CreateCommand();
        // MySQL 5.7 的 COALESCE(MAX(unsigned_id), 0) 会按有符号整数截断最大值。
        cmd.CommandText = $"SELECT MAX({MySqlIdent(idColumn)}) FROM {MySqlIdent(database)}.{MySqlIdent(table)}";
        cmd.CommandTimeout = 120;
        var raw = await cmd.ExecuteScalarAsync(ct);
        try
        {
            return (raw is null or DBNull ? 0 : Convert.ToInt64(raw), null);
        }
        catch (OverflowException)
        {
            return (long.MaxValue, Convert.ToString(raw, System.Globalization.CultureInfo.InvariantCulture));
        }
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
    internal static async Task WriteCopyRowAsync(NpgsqlBinaryImporter writer, object?[] values, NpgsqlDbType[] types, CancellationToken ct)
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
