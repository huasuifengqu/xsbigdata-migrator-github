using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator;

/// <summary>
/// 阀门命令转发服务:新库 control_logs → 老库 yw_c_control_log_tbl,
/// 老采集机消费并回写执行结果后,再同步回新库。
/// </summary>
public sealed class ValveCommandRelayService(
    IConfiguration configuration,
    ILogger<ValveCommandRelayService> logger) : BackgroundService
{
    private const long RelayLockKey = 7_813_441_093;
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("阀门命令转发已启动:轮询间隔 {Interval}s", PollInterval.TotalSeconds);

        // 审查 MIG-NET-04:外层为"抢锁 → 持锁工作 → 失锁/异常退避 → 重新竞争"的持续循环——
        // ① 启动时没抢到锁不再永久退出(主实例故障后备用实例可接管);
        // ② 每轮 tick 检查锁连接存活,网络断开立即放弃业务处理并重新竞争,避免双实例并发转发
        while (!stoppingToken.IsCancellationRequested)
        {
            NpgsqlConnection? lockConnection = null;
            try
            {
                lockConnection = await AcquireRelayLockAsync(stoppingToken);
                if (lockConnection is null)
                {
                    logger.LogWarning("已有 Migrator 实例负责阀门命令转发,{Seconds}s 后重新竞争", RetryAcquireSeconds);
                    await Task.Delay(TimeSpan.FromSeconds(RetryAcquireSeconds), stoppingToken);
                    continue;
                }

                using var timer = new PeriodicTimer(PollInterval);
                while (!stoppingToken.IsCancellationRequested)
                {
                    if (!await timer.WaitForNextTickAsync(stoppingToken))
                    {
                        break;
                    }

                    // advisory lock 随连接会话存在:连接断开即锁已释放,必须停止业务处理重新竞争
                    if (lockConnection.FullState.HasFlag(System.Data.ConnectionState.Broken)
                        || lockConnection.State != System.Data.ConnectionState.Open)
                    {
                        logger.LogWarning("阀门转发锁连接已失效,释放并重新竞争锁");
                        break;
                    }

                    await RelayPendingAsync(stoppingToken);
                    await CollectResultsAsync(stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogRedactedError(ex, "阀门命令转发本轮异常,退避后重新竞争锁");
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
            finally
            {
                if (lockConnection is not null)
                {
                    await lockConnection.DisposeAsync();
                }
            }
        }
    }

    private static readonly int RetryAcquireSeconds = 30;

    /// <summary>尝试抢会话级 advisory lock;PostgreSQL 暂不可用/已被抢占均返回 null(由外层循环重试,审查 MIG-NET-04)。</summary>
    private async Task<NpgsqlConnection?> AcquireRelayLockAsync(CancellationToken ct)
    {
        var connectionString = configuration.GetConnectionString("Default");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            logger.LogError("未配置 ConnectionStrings:Default,阀门命令转发无法启动");
            return null;
        }

        var connection = new NpgsqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(ct);
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT pg_try_advisory_lock(@key)";
            cmd.Parameters.AddWithValue("key", RelayLockKey);
            if (await cmd.ExecuteScalarAsync(ct) is true)
            {
                return connection;
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "阀门转发抢锁失败(PostgreSQL 暂不可用?),稍后重试");
        }

        await connection.DisposeAsync();
        return null;
    }

    private async Task RelayPendingAsync(CancellationToken ct)
    {
        await using var pg = await Db.OpenPgAsync(configuration, ct);
        var pending = await ReadPendingAsync(pg, ct);
        if (pending.Count == 0)
        {
            return;
        }

        await using var mysql = await Db.OpenMySqlAsync(configuration, ct);
        // 安全审查 MP6(2026-09-12):本批命令的 legacy_id 一次性批量解析(此前每条命令一次
        // PG 查询,N+1);映射表未命中的走原单条路径(含按名称回源老库,量极少)
        var resolved = await ResolveLegacyIdsAsync(pg, pending.Select(c => c.DeviceId), ct);
        foreach (var command in pending)
        {
            ct.ThrowIfCancellationRequested();

            // 审查 MIG-03:MySQL 网络 IO 移出 PG 事务与设备锁——原实现把 InsertLegacyCommandAsync
            // 放在 pg_advisory_xact_lock(7813441, device) 持有期间,MySQL 慢/抖动时 API 侧同设备
            // 命令下发被长时间阻塞。改为:解析映射 → 无锁预检 → 老库幂等插入 → 短事务(锁 + 复核 + 标记)。
            var legacyId = resolved.TryGetValue(command.DeviceId, out var mapped)
                ? mapped
                : await ResolveLegacyIdAsync(pg, mysql, command.DeviceId, ct);
            if (legacyId is null)
            {
                logger.LogError("命令 {Id}:控制器 {DeviceId} 无法映射到老库", command.Id, command.DeviceId);
                await MarkFailedAsync(pg, command.Id, ct);
                continue;
            }

            // 无锁预检:绝大多数已派发命令在扫描层已被过滤,此处仅兜住扫描到派发之间的窗口
            if (!await StillPendingAsync(pg, null, command.Id, ct))
            {
                continue;
            }

            // 老库插入按 (Device_ID, Memo) 幂等:重复执行不产生重复命令;在设备锁外完成
            var legacyLogId = await InsertLegacyCommandAsync(mysql, command, legacyId.Value, ct);

            // 短事务:设备锁 + 复核 + 标记,锁内只剩本地语句,窗口毫秒级。
            // 取舍记录(审查 MIG-03):复核失败(窗口内已被派发)时不补偿删除老库行。
            // 该结论成立的前提:InsertLegacyCommandAsync 以 (Device_ID, Memo) 为幂等键,且 Memo
            // 恒为 "XS-{control_logs.id}"(见其 memo 构造)——同一命令重复插入只会复用同一行,
            // 先前那次派发的 legacy_log_id 引用的正是这一行,删掉会破坏其引用;残留孤行可按
            // Memo=XS-{id} 溯源,无副作用。⚠ 若改动 Memo 生成规则(不再是命令 id 的确定性函数),
            // 上述"删除反而破坏引用"的前提失效,此处取舍必须重估。
            await using var tx = await pg.BeginTransactionAsync(ct);
            // 安全审查 M5(2026-09-12):设备锁获取限时——pg_advisory_xact_lock 是阻塞获取,
            // 此前无 lock_timeout,锁被 API 侧长事务持有时会卡住整个 5s 中继循环(仅能被停机
            // token 打断)。SET LOCAL 只作用于本事务:2s 内拿不到锁即 55P03,当前命令本轮回滚,
            // 下轮 tick 重试(老库行按 Memo 幂等,重试无副作用)
            await using (var timeoutCmd = pg.CreateCommand())
            {
                timeoutCmd.Transaction = tx;
                timeoutCmd.CommandText = "SET LOCAL lock_timeout = '2s'";
                await timeoutCmd.ExecuteNonQueryAsync(ct);
            }

            await using (var lockCmd = pg.CreateCommand())
            {
                // 审查 2026-09-08 B-8:与 API 下发共用同一双键 advisory xact lock(7813441, device_id)
                lockCmd.CommandText = "SELECT pg_advisory_xact_lock($1, $2)";
                lockCmd.Parameters.AddWithValue(7813441);
                lockCmd.Parameters.AddWithValue(command.DeviceId);
                try
                {
                    await lockCmd.ExecuteScalarAsync(ct);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
                {
                    await tx.RollbackAsync(ct);
                    logger.LogWarning("命令 {Id} 设备锁 2s 内未获取(API 侧持锁中?),本轮回滚下轮重试", command.Id);
                    continue;
                }
            }

            if (!await StillPendingAsync(pg, tx, command.Id, ct))
            {
                await tx.RollbackAsync(ct);
                logger.LogWarning("命令 {Id} 在派发窗口内已被标记,跳过重复标记", command.Id);
                continue;
            }

            await MarkDispatchedAsync(pg, tx, command.Id, legacyLogId, ct);
            await tx.CommitAsync(ct);
            logger.LogInformation("命令 {Id} 已转发老库:控制器 {DeviceId} {ActOrder}",
                command.Id, command.DeviceId, command.ActOrder);
        }
    }

    private async Task CollectResultsAsync(CancellationToken ct)
    {
        await using var pg = await Db.OpenPgAsync(configuration, ct);
        // 审查 2026-09-08 B-7:先完结超时命令,再扫描剩余未回执(不再有 24 小时窗外的"永久失踪"命令)
        await MarkStaleTimeoutAsync(pg, ct);
        var dispatched = await ReadDispatchedAsync(pg, ct);
        if (dispatched.Count == 0)
        {
            return;
        }

        await using var mysql = await Db.OpenMySqlAsync(configuration, ct);
        // 安全审查 MP6:同 RelayPendingAsync,回执扫描的 legacy_id 批量预解析
        var resolved = await ResolveLegacyIdsAsync(pg, dispatched.Select(c => c.DeviceId), ct);
        foreach (var command in dispatched)
        {
            ct.ThrowIfCancellationRequested();
            var legacyId = resolved.TryGetValue(command.DeviceId, out var mapped)
                ? mapped
                : await ResolveLegacyIdAsync(pg, mysql, command.DeviceId, ct);
            if (legacyId is null)
            {
                continue;
            }

            var result = await ReadLegacyResultAsync(mysql, command, legacyId.Value, ct);
            // 老表初始 ExecuteResult=0 表示待执行,不能误判为完成
            if (result is null || result.Value.Result is null || result.Value.Result == "0")
            {
                continue;
            }

            await MarkExecutedAsync(pg, command.Id, result.Value.Result, result.Value.Time, ct);
            logger.LogInformation("命令 {Id} 执行结果:{Result}", command.Id, result.Value.Result);
        }
    }

    internal const string ReadPendingSql = """
        SELECT id, device_id, act_order, act_param, act_type, create_time, legacy_log_id, creator_id
        FROM control_logs
        WHERE dispatched_at IS NULL
        ORDER BY id
        LIMIT 20
        """;

    internal const string ReadDispatchedSql = """
        SELECT id, device_id, act_order, act_param, act_type, create_time, legacy_log_id, creator_id
        FROM control_logs
        WHERE dispatched_at IS NOT NULL
          AND executed_at IS NULL
          AND legacy_log_id IS NOT NULL
        ORDER BY id
        LIMIT 50
        """;

    // 审查 2026-09-08 B-7:已派发命令的回执窗口不再限 24 小时(周末宕机/断网后超窗命令
    // 从此无人扫描);配合下方超时标记,滞留集有界且可观测。

    /// <summary>超时标记:派发超 48 小时仍无回执的命令按失败('9')完结(审查 B-7),设备状态不触碰。</summary>
    internal const string TimeoutStaleSql = """
        UPDATE control_logs
        SET execute_result = '9', executed_at = NOW()
        WHERE dispatched_at IS NOT NULL
          AND executed_at IS NULL
          AND legacy_log_id IS NOT NULL
          AND create_time < NOW() - INTERVAL '48 hours'
        """;

    private static async Task<List<RelayCommand>> ReadPendingAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = ReadPendingSql;
        return await ReadCommandsAsync(cmd, ct);
    }

    private static async Task<List<RelayCommand>> ReadDispatchedAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = ReadDispatchedSql;
        return await ReadCommandsAsync(cmd, ct);
    }

    /// <summary>超时完结:派发超 48 小时无回执的命令置失败态('9'),退避后不再占用扫描集;改动行数记 Warning。</summary>
    private async Task MarkStaleTimeoutAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = TimeoutStaleSql;
        var affected = await cmd.ExecuteNonQueryAsync(ct);
        if (affected > 0)
        {
            logger.LogWarning("阀门命令超时完结 {Count} 条(派发超 48 小时无回执,已按失败 '9' 落账)", affected);
        }
    }

    /// <summary>
    /// 派发前复核(审查 B-8:确认仍是待派发状态)。
    /// tx 语义:设备锁内调用时绑定事务(命令归属事务作用域,与调用方持锁上下文一致);
    /// 无锁预检传 null(默认,即连接级执行)。advisory xact lock 保证互斥,本查询只是复核。
    /// </summary>
    private static async Task<bool> StillPendingAsync(NpgsqlConnection pg, NpgsqlTransaction? tx, long id, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT EXISTS (SELECT 1 FROM control_logs WHERE id = @id AND dispatched_at IS NULL)";
        cmd.Parameters.AddWithValue("id", id);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static async Task<List<RelayCommand>> ReadCommandsAsync(NpgsqlCommand cmd, CancellationToken ct)
    {
        var rows = new List<RelayCommand>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new RelayCommand(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetString(4),
                reader.GetDateTime(5),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.IsDBNull(7) ? null : reader.GetInt32(7)));
        }

        return rows;
    }

    /// <summary>
    /// 安全审查 MP6:一批命令的 legacy_id 批量解析(与 ResolveLegacyIdAsync 首步同谓词:
    /// id = ANY(...) AND legacy_id > 0,过滤脏负值);未命中者由调用方回退单条路径。
    /// </summary>
    private static async Task<Dictionary<int, ulong>> ResolveLegacyIdsAsync(
        NpgsqlConnection pg, IEnumerable<int> deviceIds, CancellationToken ct)
    {
        var ids = deviceIds.Distinct().ToArray();
        var map = new Dictionary<int, ulong>(ids.Length);
        if (ids.Length == 0)
        {
            return map;
        }

        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "SELECT id, legacy_id FROM control_devices WHERE id = ANY(@ids) AND legacy_id > 0";
        cmd.Parameters.AddWithValue("ids", ids);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            map[reader.GetInt32(0)] = (ulong)reader.GetInt64(1);
        }

        return map;
    }

    private static async Task<ulong?> ResolveLegacyIdAsync(
        NpgsqlConnection pg, MySqlConnection mysql, int deviceId, CancellationToken ct)
    {
        await using (var cmd = pg.CreateCommand())
        {
            // 审查 L-4:legacy_id 为 long,老库迁移期常见脏负值;(ulong) 强转负值会抛 OverflowException
            // 中断整轮转发并退避,SQL 层直接过滤非正数,消费处再以 `and > 0` 模式兜底
            cmd.CommandText = "SELECT legacy_id FROM control_devices WHERE id = @id AND legacy_id > 0";
            cmd.Parameters.AddWithValue("id", deviceId);
            var value = await cmd.ExecuteScalarAsync(ct);
            if (value is long legacyId and > 0)
            {
                return (ulong)legacyId;
            }
        }

        string? name;
        await using (var cmd = pg.CreateCommand())
        {
            cmd.CommandText = "SELECT name FROM control_devices WHERE id = @id";
            cmd.Parameters.AddWithValue("id", deviceId);
            name = await cmd.ExecuteScalarAsync(ct) as string;
        }

        if (string.IsNullOrEmpty(name))
        {
            return null;
        }

        await using var mysqlCmd = mysql.CreateCommand();
        mysqlCmd.CommandText = "SELECT ID FROM yw_d_controller_tbl WHERE Name = @name LIMIT 1";
        mysqlCmd.Parameters.AddWithValue("name", name);
        var result = await mysqlCmd.ExecuteScalarAsync(ct);
        return result is null ? null : Convert.ToUInt64(result);
    }

    internal const string InsertLegacySql = """
        INSERT INTO yw_c_control_log_tbl
            (Device_ID, ActOrder, ActParam, ActType, ActEntity, Company_ID, ExecuteResult, CreateTime, Memo)
        VALUES (@device_id, @act_order, @act_param, @act_type, @act_entity, @company_id, '0', NOW(), @memo)
        """;

    private static async Task<long> InsertLegacyCommandAsync(
        MySqlConnection mysql, RelayCommand command, ulong legacyId, CancellationToken ct)
    {
        var memo = $"XS-{command.Id}";
        await using (var lookup = mysql.CreateCommand())
        {
            lookup.CommandText = "SELECT ID FROM yw_c_control_log_tbl WHERE Device_ID = @device_id AND Memo = @memo ORDER BY ID DESC LIMIT 1";
            lookup.Parameters.AddWithValue("device_id", legacyId);
            lookup.Parameters.AddWithValue("memo", memo);
            if (await lookup.ExecuteScalarAsync(ct) is { } existing)
            {
                return Convert.ToInt64(existing);
            }
        }

        await using var cmd = mysql.CreateCommand();
        cmd.CommandText = InsertLegacySql;
        cmd.Parameters.AddWithValue("device_id", legacyId);
        cmd.Parameters.AddWithValue("act_order", command.ActOrder);
        cmd.Parameters.AddWithValue("act_param", (object?)command.ActParam ?? DBNull.Value);
        cmd.Parameters.AddWithValue("act_type", command.ActType);
        cmd.Parameters.AddWithValue("act_entity", (object?)command.CreatorId?.ToString() ?? DBNull.Value);
        cmd.Parameters.AddWithValue("company_id", 18L);
        cmd.Parameters.AddWithValue("memo", memo);
        await cmd.ExecuteNonQueryAsync(ct);
        return cmd.LastInsertedId;
    }

    private static async Task<(string? Result, DateTime? Time)?> ReadLegacyResultAsync(
        MySqlConnection mysql, RelayCommand command, ulong legacyId, CancellationToken ct)
    {
        if (command.LegacyLogId is null)
        {
            return null;
        }

        await using var cmd = mysql.CreateCommand();
        cmd.CommandText = """
            SELECT ExecuteResult, ExecuteTime
            FROM yw_c_control_log_tbl
            WHERE ID = @legacy_log_id AND Device_ID = @device_id
            LIMIT 1
            """;
        cmd.Parameters.AddWithValue("legacy_log_id", command.LegacyLogId.Value);
        cmd.Parameters.AddWithValue("device_id", legacyId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return !await reader.ReadAsync(ct)
            ? null
            : (reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    private async Task MarkDispatchedAsync(
        NpgsqlConnection pg, NpgsqlTransaction tx, long id, long legacyLogId, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "UPDATE control_logs SET legacy_log_id = @legacy_log_id, dispatched_at = NOW() WHERE id = @id";
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("legacy_log_id", legacyLogId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task MarkExecutedAsync(
        NpgsqlConnection pg, long id, string result, DateTime? executedAt, CancellationToken ct)
    {
        // 审查 MIG-NET-03:命令回执与设备开关状态原先是两条独立 UPDATE,进程在两步间崩溃会造成
        // "命令已完结但设备状态永久漂移"。合并为单条 CTE,同一语句内原子完成;非成功结果不触碰设备状态
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            WITH upd_log AS (
                UPDATE control_logs
                SET execute_result = @result,
                    executed_at = COALESCE(@executed_at, NOW())
                WHERE id = @id
                RETURNING id, device_id, act_order
            )
            UPDATE control_devices d
            SET on_off = CASE
                WHEN l.act_order = 'AC-OPEN' THEN TRUE
                WHEN l.act_order = 'AC-CLOSE' THEN FALSE
                ELSE d.on_off
            END
            FROM upd_log l
            WHERE d.id = l.device_id
              AND @success
            """;
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("result", result);
        cmd.Parameters.AddWithValue("executed_at", (object?)executedAt ?? DBNull.Value);
        cmd.Parameters.AddWithValue("success", result == "1");
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task MarkFailedAsync(NpgsqlConnection pg, long id, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "UPDATE control_logs SET dispatched_at = NOW(), execute_result = '9', executed_at = NOW() WHERE id = @id";
        cmd.Parameters.AddWithValue("id", id);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed record RelayCommand(
        long Id,
        int DeviceId,
        string ActOrder,
        string? ActParam,
        string ActType,
        DateTime CreateTime,
        long? LegacyLogId,
        int? CreatorId);
}
