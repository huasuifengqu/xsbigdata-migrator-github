using Microsoft.Extensions.Logging;
using Npgsql;

namespace XsBigData.Migrator;

/// <summary>
/// P-3:进程级 schema 引导。水位表/读数隔离表/健康列/运行明细表等固定 DDL
/// 原先散落在 RunTickAsync(每 tick)、RunJobAsync(每作业)与各管道入口(SyncLiveAsync/
/// ImportHistoryAsync/ReplayQuarantineAsync)重复执行;现收敛为两处一次性调用:
/// 服务模式 daemon 启动时(SyncDaemonService.ExecuteAsync)、CLI 动词开始时(Program.cs)。
/// 各 Ensure 方法均幂等(CREATE TABLE IF NOT EXISTS / 按列名补列),与 API 侧启动补列并行安全。
/// </summary>
public static class SchemaBootstrap
{
    /// <summary>
    /// 一次性确保全部固定 schema 就绪:隔离表等传感器管道基础设施(EnsureInfrastructureAsync 内含)
    /// + 水位/健康表全列与运行明细表(M-5:归 EtlStateStore 单 Ensure 入口)
    /// + alert_events 依赖列兜底补列(B-1);收尾统一自检全部直写依赖列,缺失即 fail-fast 不带病运行。
    /// </summary>
    public static async Task EnsureAllAsync(NpgsqlConnection pg, CancellationToken ct, SensorReadingPipeline pipeline, ILogger logger)
    {
        await pipeline.EnsureInfrastructureAsync(pg, ct);
        await EtlStateStore.EnsureSchemaAsync(pg, ct);
        await EnsureAlertColumnsAsync(pg, ct);
        // 审查 2026-09-08 B-16:确保 alert_events 当月/次月分区——跨月边界或 API 侧巡检未启动时,
        // 直写告警会落入不存在的月分区且被逐项 catch 吞掉(四类同步告警静默消失)
        await EnsureAlertPartitionsAsync(pg, ct, logger);
        await VerifyDirectWriteColumnsAsync(pg, ct);
        // 安全审查 MP7:探测查询补传 CancellationToken(随启动取消,不再不可中断)
        await WarnMissingRelayScanIndexesAsync(pg, logger, ct);
    }

    /// <summary>
    /// 审查 MIG-06(2026-09-11):阀门转发每 5s 的待派发/待回执扫描按 dispatched_at/executed_at 过滤,
    /// control_logs 属 API 侧表,本仓无法建索引——缺失时每 5 秒退化为顺序扫描。启动期探测一次,
    /// 缺失记 Warning(不 fail-fast:缺索引只伤性能不损数据,且 API 侧建索引后无需重启本进程)。
    /// 安全审查 MP3(2026-09-12):告警扩展覆盖全部扫描谓词列——待回执扫描(executed_at IS NULL)
    /// 与超时完结(create_time 窗口过滤)此前不在检查范围;API 侧 20260912100000_AddControlLogRelayIndexes
    /// 迁移已补 dispatched_at/executed_at 索引,本告警面向存量库与漂移场景。
    /// </summary>
    private static async Task WarnMissingRelayScanIndexesAsync(NpgsqlConnection pg, ILogger logger, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            SELECT indexdef FROM pg_indexes
            WHERE schemaname = 'public' AND tablename = 'control_logs'
            """;
        var existing = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync())
        {
            existing.Add(reader.GetString(0));
        }

        bool HasIndexLeading(string column) => existing.Any(d =>
            d.Contains($"USING btree (", StringComparison.OrdinalIgnoreCase)
            && d.Substring(d.IndexOf("(", StringComparison.Ordinal)).TrimStart('(')
                .StartsWith(column, StringComparison.Ordinal));

        if (existing.Count == 0)
        {
            return; // 表尚未创建:API 未启动,由 VerifyDirectWriteColumns 的既有口径处理
        }

        foreach (var (column, purpose) in new[]
                 {
                     ("dispatched_at", "待派发扫描(dispatched_at IS NULL)"),
                     ("executed_at", "待回执扫描(executed_at IS NULL)"),
                     ("create_time", "超时完结(create_time < NOW() - INTERVAL '48 hours')"),
                 })
        {
            if (!HasIndexLeading(column))
            {
                logger.LogWarning(
                    "control_logs 缺少以 {Column} 为前导列的索引,阀门转发每 {Seconds}s 的{Purpose}将顺序扫描;"
                    + "请与 API 侧协调补充(API 侧迁移 AddControlLogRelayIndexes 已含 dispatched_at/executed_at)",
                    column, 5, purpose);
            }
        }
    }

    /// <summary>
    /// B-16:幂等确保 alert_events 当月与次月月分区(命名走 Contracts.PartitionNaming,与 API 侧
    /// PartitionMaintenanceService 同一契约)。单个分区创建失败仅记警告不阻断启动——
    /// 当月分区缺失的运行期后果由直写失败日志与 VerifyDirectWriteColumns 自检承载。
    /// </summary>
    private static async Task EnsureAlertPartitionsAsync(NpgsqlConnection pg, CancellationToken ct, ILogger logger)
    {
        var now = Infrastructure.BeijingClock.Now;
        foreach (var month in new[] { now, now.AddMonths(1) })
        {
            var next = month.AddMonths(1);
            try
            {
                await using var cmd = pg.CreateCommand();
                cmd.CommandText = $"""
                    CREATE TABLE IF NOT EXISTS {Contracts.PartitionNaming.Month("alert_events", month)} PARTITION OF alert_events
                    FOR VALUES FROM ('{month:yyyy-MM-dd}') TO ('{next:yyyy-MM-dd}')
                    """;
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Npgsql.PostgresException ex)
            {
                logger.LogWarning("alert_events 分区 {Month} 确保失败:{Message}(同步告警可能无法落库)", month.ToString("yyyy_MM"), ex.MessageText ?? ex.Message);
            }
        }
    }

    /// <summary>
    /// B-1:alert_events.resolved_at(EtlStateStore.RaiseAsync 去重 / ResolveAsync 恢复写依赖)此前只由
    /// API 侧 EF 迁移(20260903125815_AddAlertResolvedAt)创建——API 未先启动、生产设
    /// Database:AutoMigrate=false 或两侧版本错配时,四类同步告警会全部静默消失(写入抛
    /// "column does not exist",daemon 逐项 catch 只记日志)。此处幂等补列兜底:分区父表
    /// ADD COLUMN 自动级联到全部月分区,与 API 侧迁移并行安全;表本体仍归 API 侧 EF 迁移维护,
    /// 不存在时由下方自检给出明确失败原因。
    /// </summary>
    private static async Task EnsureAlertColumnsAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "ALTER TABLE alert_events ADD COLUMN IF NOT EXISTS resolved_at timestamp without time zone";
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Migrator 直写依赖自检:EtlStateStore 直写 alert_events、传感器管道直写
    /// legacy_mirror.quarantine_readings,这些 SQL 引用的列一旦缺失,故障只会表现为运行期
    /// 逐条静默失败(告警丢失/隔离行无法流转)。在 daemon 启动与 CLI 动词开始时统一校验一次,
    /// 缺失即抛——宁可拒绝启动,不做静默降级(与 S-6 转发头 fail-fast 同一治理原则)。
    /// </summary>
    private static async Task VerifyDirectWriteColumnsAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        // alert_events 为 API 侧表,直写 SQL 引用的"后补列"只有 resolved_at(P-7);基础列随建表存在
        string[] alertColumns = ["resolved_at"];
        // quarantine_readings 处置状态列由本进程 EnsureInfrastructureAsync 按 Contracts.EtlSchema 刚补挂过,
        // 校验意义在于拦截"契约与实际库结构漂移/权限不足"——理论不可达,可达即必须失败
        string[] quarantineStatusColumns = [.. Contracts.EtlSchema.QuarantineStatusColumns.Select(c => c.Name)];

        var found = new HashSet<string>(StringComparer.Ordinal);
        await using (var cmd = pg.CreateCommand())
        {
            cmd.CommandText = """
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE (table_schema = 'public' AND table_name = 'alert_events' AND column_name = ANY ($1))
                   OR (table_schema = 'legacy_mirror' AND table_name = 'quarantine_readings' AND column_name = ANY ($2))
                """;
            cmd.Parameters.AddWithValue(alertColumns);
            cmd.Parameters.AddWithValue(quarantineStatusColumns);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                found.Add($"{reader.GetString(0)}.{reader.GetString(1)}");
            }
        }

        RequireColumns(found, "alert_events", alertColumns,
            "alert_events 表由 API 侧 EF 迁移维护——请先启动一次 API(或先行执行 dotnet ef database update)再运行 Migrator。");
        RequireColumns(found, "quarantine_readings", quarantineStatusColumns,
            "quarantine_readings 由 Migrator 自建(Contracts.EtlSchema 契约生成 DDL),列缺失说明建表未生效或数据库权限不足。");
    }

    /// <summary>校验单表依赖列全部在位,缺失即抛(附该表的处置指引)。</summary>
    private static void RequireColumns(HashSet<string> found, string table, string[] columns, string guidance)
    {
        var missing = columns.Where(c => !found.Contains($"{table}.{c}")).ToArray();
        if (missing.Length > 0)
        {
            throw new InvalidOperationException(
                $"Migrator 直写依赖自检失败:{table} 缺少列 {string.Join(", ", missing)}.{guidance}");
        }
    }
}
