using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.Control.Valve;

public sealed record ValveRelayStats(
    long Pending, long Unverified, long Confirmed, long Failed, double OldestSeconds, double ReceiptLatencyAvg);

/// <summary>
/// 阀门派发意图存储与老库适配(S4-02)。
/// 语义边界:
///   * 派发意图在写老库之前持久化,冻结来源映射/命令序号/载荷指纹;
///   * 发送资格一次性,由 <c>control.claim_valve_send</c> 原子消费;
///   * 幂等路径 = 老库唯一收件表 + 旧控制日志 + 关联日志 ID 同一 MySQL 事务;
///   * 保守路径 = 消费资格后只发一次,任何不确定都只能按证据核对;
///   * 回执落账与设备状态同事务条件更新,旧回执不回滚较新设备状态。
/// </summary>
public sealed class ValveCommandRelayStore(
    ControlDatabase database,
    ControlOptions options,
    ILogger<ValveCommandRelayStore> logger)
{
    private readonly SemaphoreSlim probeGate = new(1, 1);
    private ValveCapabilities? capabilities;

    /// <summary>老库与主系统两侧能力探测结果(N-1 主系统没有派发状态列)。</summary>
    public sealed record ValveCapabilities(bool ReceiptTable, bool ControlLogStateColumns);

    /// <summary>派发候选行(一次读取的完整意图快照)。</summary>
    public sealed record ValveIntent(
        long IntentId,
        long ControlLogId,
        int DeviceId,
        long? LegacyDeviceId,
        string? DeviceName,
        long CommandSeq,
        string ActOrder,
        string? ActParam,
        string ActType,
        int? CreatorId,
        string PayloadHash,
        string Memo,
        string Mode,
        string State,
        Guid? SendToken,
        long? LegacyLogId,
        DateTimeOffset? SentAt,
        int Attempts);

    public async Task<ValveCapabilities> EnsureCapabilitiesAsync(bool refresh, CancellationToken ct = default)
    {
        if (capabilities is not null && !refresh)
        {
            return capabilities;
        }

        await probeGate.WaitAsync(ct);
        try
        {
            if (capabilities is not null && !refresh)
            {
                return capabilities;
            }

            var receipt = false;
            if (!string.IsNullOrWhiteSpace(options.LegacyMySqlConnectionString))
            {
                await using var mysql = await OpenLegacyAsync(ct);
                await using var cmd = new MySqlCommand("""
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema = DATABASE() AND table_name = 'xs_valve_receipt'
                    """, mysql);
                receipt = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct)) > 0;
            }

            await using var pg = await database.OpenAsync(ct);
            await using var probe = new NpgsqlCommand("""
                SELECT control.valve_control_logs_has('dispatching_at')
                   AND control.valve_control_logs_has('dispatch_hold_reason')
                   AND control.valve_control_logs_has('superseded_at')
                """, pg);
            var stateColumns = (bool)(await probe.ExecuteScalarAsync(ct))!;

            capabilities = new ValveCapabilities(receipt, stateColumns);
            logger.LogInformation(
                "阀门 Relay 能力:老库收件表={Receipt},主系统派发状态列={StateColumns}",
                receipt, stateColumns);
            return capabilities;
        }
        finally
        {
            probeGate.Release();
        }
    }

    /// <summary>按配置与老库能力确定本批使用的派发模式。</summary>
    public async Task<string> ResolveModeAsync(CancellationToken ct = default)
    {
        var cap = await EnsureCapabilitiesAsync(false, ct);
        var configured = (options.ValveRelayMode ?? "auto").Trim().ToLowerInvariant();
        return configured switch
        {
            "idempotent" => "idempotent",
            "conservative" => "conservative",
            _ => cap.ReceiptTable ? "idempotent" : "conservative",
        };
    }

    /// <summary>把尚无意图的旧待派发命令登记为意图(冻结映射、序号、载荷指纹)。</summary>
    public async Task<int> CreateIntentsAsync(string mode, CancellationToken ct = default)
    {
        var cap = await EnsureCapabilitiesAsync(false, ct);
        var activeFilter = cap.ControlLogStateColumns
            ? "AND l.dispatching_at IS NULL AND l.superseded_at IS NULL"
            : string.Empty;

        await using var pg = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"""
            WITH src AS (
                SELECT l.id,
                       l.device_id,
                       l.act_order,
                       l.act_param,
                       COALESCE(l.act_type, '1') AS act_type,
                       l.creator_id,
                       d.legacy_id,
                       d.name
                FROM public.control_logs l
                LEFT JOIN public.control_devices d ON d.id = l.device_id
                WHERE l.executed_at IS NULL
                  AND l.dispatched_at IS NULL
                  {activeFilter}
                  AND NOT EXISTS (
                      SELECT 1 FROM control.valve_dispatch_intent i WHERE i.control_log_id = l.id
                  )
                ORDER BY l.id
                LIMIT $1
            )
            INSERT INTO control.valve_dispatch_intent
                (control_log_id, device_id, legacy_device_id, device_name, command_seq,
                 act_order, act_param, act_type, creator_id, payload_hash, memo, mode)
            SELECT id,
                   device_id,
                   CASE WHEN legacy_id > 0 THEN legacy_id ELSE NULL END,
                   name,
                   id,
                   act_order,
                   act_param,
                   act_type,
                   creator_id,
                   encode(sha256(convert_to(concat_ws('|',
                       CASE WHEN legacy_id > 0 THEN legacy_id::text ELSE '' END,
                       act_order, COALESCE(act_param, ''), act_type, 'XS-' || id), 'UTF8')), 'hex'),
                   'XS-' || id,
                   $2
            FROM src
            ON CONFLICT (control_log_id) DO NOTHING
            """, pg);
        cmd.Parameters.AddWithValue(options.ValveBatchSize);
        cmd.Parameters.AddWithValue(mode);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>派发一轮:认领意图、写老库、回写 PG。返回本轮成功落账条数。</summary>
    public async Task<int> DispatchAsync(CancellationToken ct = default)
    {
        var cap = await EnsureCapabilitiesAsync(false, ct);
        var mode = await ResolveModeAsync(ct);

        await using var pg = await database.OpenAsync(ct);
        var intents = await ReadDispatchableAsync(pg, ct);
        if (intents.Count == 0)
        {
            return 0;
        }

        await using var mysql = await OpenLegacyAsync(ct);
        var sent = 0;
        foreach (var intent in intents)
        {
            ct.ThrowIfCancellationRequested();

            var resolved = await ResolveDispatchTargetAsync(pg, intent, ct);
            if (resolved.LegacyDeviceId is null)
            {
                await HoldAsync(pg, intent.IntentId, resolved.Reason ?? "无法映射老库控制器", ct);
                MigratorMetrics.RecordValveDispatch(intent.Mode, "hold");
                continue;
            }

            var token = intent.SendToken;
            if (intent.State == "intent")
            {
                token = await ClaimAsync(pg, intent.IntentId, ct);
                if (token is null)
                {
                    continue; // 发送资格已被其他实例消费
                }
            }

            if (token is null)
            {
                continue;
            }

            if (mode == "idempotent" && !cap.ReceiptTable)
            {
                await HoldAsync(pg, intent.IntentId, "老库缺少唯一收件表 xs_valve_receipt，无法保证至多一条日志", ct);
                MigratorMetrics.RecordValveDispatch(intent.Mode, "hold");
                continue;
            }

            try
            {
                var legacyLogId = mode == "idempotent"
                    ? await SendIdempotentAsync(mysql, intent, resolved.LegacyDeviceId.Value, ct)
                    : await SendConservativeAsync(mysql, intent, resolved.LegacyDeviceId.Value, ct);

                await using var finish = new NpgsqlCommand(
                    "SELECT control.finish_valve_dispatch($1, $2, $3)", pg);
                finish.Parameters.AddWithValue(intent.IntentId);
                finish.Parameters.AddWithValue(token.Value);
                finish.Parameters.AddWithValue(legacyLogId);
                if (await finish.ExecuteScalarAsync(ct) is not true)
                    continue; // 相同老库日志已由另一轮落账

                sent++;
                MigratorMetrics.RecordValveDispatch(intent.Mode, "sent");
                logger.LogInformation(
                    "命令 {LogId} 已写老库(模式 {Mode}):控制器 {DeviceId} {ActOrder} → 日志 {LegacyLogId}",
                    intent.ControlLogId, mode, intent.DeviceId, intent.ActOrder, legacyLogId);
            }
            catch (ValveEvidenceException ex)
            {
                await HoldAsync(pg, intent.IntentId, ex.Message, ct);
                MigratorMetrics.RecordValveDispatch(intent.Mode, "hold");
                logger.LogWarning("命令 {LogId} 转待核对:{Reason}", intent.ControlLogId, ex.Message);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // 幂等路径:同一 memo 可安全重试,保留 sending 由下一轮继续;
                // 保守路径:结果不明,只能核对。
                logger.LogWarning(ex, "命令 {LogId} 派发异常(模式 {Mode})", intent.ControlLogId, mode);
                if (mode == "conservative")
                {
                    await HoldAsync(pg, intent.IntentId, "写老库失败或结果不明，需核对老库是否接单", ct);
                    MigratorMetrics.RecordValveDispatch(intent.Mode, "hold");
                }
                else
                {
                    var attempts = await RegisterRetryAsync(pg, intent.IntentId, ex.Message, ct);
                    if (attempts >= options.ValveMaxAttempts)
                    {
                        await HoldAsync(pg, intent.IntentId, $"幂等重试 {attempts} 次仍未落账，需人工核对", ct);
                        MigratorMetrics.RecordValveDispatch(intent.Mode, "hold");
                    }
                    else
                    {
                        MigratorMetrics.RecordValveDispatch(intent.Mode, "retry");
                    }
                }
            }
        }

        return sent;
    }

    /// <summary>回执一环:只读核对老库证据,唯一且匹配才补记,否则挂起设备。</summary>
    public async Task<int> CollectReceiptsAsync(CancellationToken ct = default)
    {
        var cap = await EnsureCapabilitiesAsync(false, ct);
        await using var pg = await database.OpenAsync(ct);
        var intents = await ReadAwaitingReceiptAsync(pg, ct);
        if (intents.Count == 0)
        {
            return 0;
        }

        await using var mysql = await OpenLegacyAsync(ct);
        var confirmed = 0;
        foreach (var intent in intents)
        {
            ct.ThrowIfCancellationRequested();

            var resolved = await ResolveDispatchTargetAsync(pg, intent, ct);
            if (resolved.LegacyDeviceId is null)
            {
                await HoldAsync(pg, intent.IntentId, resolved.Reason ?? "控制器映射缺失，无法核对回执", ct);
                continue;
            }

            var legacyDeviceId = resolved.LegacyDeviceId.Value;
            List<LegacyRow> rows;
            if (intent.LegacyLogId is not null)
            {
                rows = await ReadLegacyByIdAsync(mysql, intent.LegacyLogId.Value, ct);
            }
            else
            {
                rows = await ReadLegacyByMemoAsync(mysql, legacyDeviceId, intent.Memo, ct);
                if (rows.Count > 1)
                {
                    await HoldAsync(pg, intent.IntentId, "旧库存在重复日志(Memo 相同)，需人工核对", ct);
                    continue;
                }

                if (rows.Count == 0)
                {
                    continue; // 尚无证据;超窗由 sweep 收敛
                }

                if (intent.State != "sent")
                {
                    if (intent.SendToken is null)
                    {
                        await HoldAsync(pg, intent.IntentId, "发送资格缺失但旧库已有日志，需人工核对", ct);
                        continue;
                    }

                    await using var finish = new NpgsqlCommand(
                        "SELECT control.finish_valve_dispatch($1, $2, $3)", pg);
                    finish.Parameters.AddWithValue(intent.IntentId);
                    finish.Parameters.AddWithValue(intent.SendToken.Value);
                    finish.Parameters.AddWithValue(rows[0].Id);
                    await finish.ExecuteNonQueryAsync(ct);
                }
            }

            if (rows.Count == 0)
            {
                if (intent.State == "sent")
                {
                    await HoldAsync(pg, intent.IntentId, "旧库查无对应控制日志，需核对是否被清理", ct);
                }

                continue;
            }

            var row = rows.Single();
            if (row.DeviceId != (ulong)legacyDeviceId)
            {
                await HoldAsync(pg, intent.IntentId, $"日志设备号不符({row.DeviceId}≠{legacyDeviceId})", ct);
                continue;
            }

            if (!string.Equals(row.Memo, intent.Memo, StringComparison.Ordinal)
                || !string.Equals(row.ActOrder, intent.ActOrder, StringComparison.Ordinal))
            {
                await HoldAsync(pg, intent.IntentId, "日志载荷与意图不符，需人工核对", ct);
                continue;
            }

            var duplicate = await CountLegacyByMemoAsync(mysql, legacyDeviceId, intent.Memo, ct);
            if (duplicate > 1)
            {
                await HoldAsync(pg, intent.IntentId, "旧库存在重复日志(Memo 相同)，需人工核对", ct);
                continue;
            }

            if (string.IsNullOrEmpty(row.Result) || row.Result == "0")
            {
                continue; // 老采集机尚未执行
            }

            var executedAt = ToOffset(row.ExecuteTime);
            string? receiptStatus;
            await using (var complete = new NpgsqlCommand(
                             "SELECT control.complete_valve_receipt($1, $2, $3, $4)", pg))
            {
                complete.Parameters.AddWithValue(intent.IntentId);
                complete.Parameters.AddWithValue(row.Id);
                complete.Parameters.AddWithValue(row.Result);
                complete.Parameters.AddWithValue((object?)executedAt ?? DBNull.Value);
                receiptStatus = (string?)await complete.ExecuteScalarAsync(ct);
            }

            confirmed++;
            if (executedAt is not null && intent.SentAt is not null)
            {
                var latency = (executedAt.Value - intent.SentAt.Value).TotalSeconds;
                if (latency >= 0)
                {
                    MigratorMetrics.RecordValveReceipt(latency);
                }
            }

            if (receiptStatus == "recorded-only")
                logger.LogInformation("命令 {LogId} 已结束，迟到回执结果 {Result} 仅登记到 Relay",
                    intent.ControlLogId, row.Result);
            else
                logger.LogInformation("命令 {LogId} 回执已落账:结果 {Result}", intent.ControlLogId, row.Result);
        }

        return confirmed;
    }

    /// <summary>超时收敛:派发中/已派发超窗转待核对;幂等路径重试耗尽同样转待核对。</summary>
    public async Task<int> SweepTimeoutsAsync(CancellationToken ct = default)
    {
        await using var pg = await database.OpenAsync(ct);
        var count = 0;
        await using (var sweep = new NpgsqlCommand("SELECT control.sweep_valve_timeouts($1)", pg))
        {
            sweep.Parameters.AddWithValue((int)options.ValveReceiptTimeout.TotalSeconds);
            count = Convert.ToInt32(await sweep.ExecuteScalarAsync(ct));
        }

        await using (var exhausted = new NpgsqlCommand("""
            SELECT intent_id FROM control.valve_dispatch_intent
            WHERE state = 'sending' AND mode = 'idempotent' AND attempts >= $1
            """, pg))
        {
            exhausted.Parameters.AddWithValue(options.ValveMaxAttempts);
            var ids = new List<long>();
            await using (var reader = await exhausted.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    ids.Add(reader.GetInt64(0));
                }
            }

            foreach (var id in ids)
            {
                await HoldAsync(pg, id, $"幂等重试已耗尽({options.ValveMaxAttempts} 次)，需人工核对", ct);
                count++;
            }
        }

        return count;
    }

    public async Task<ValveRelayStats> GetStatsAsync(CancellationToken ct = default)
    {
        await using var pg = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT pending_count, unverified_count, confirmed_count, failed_count, oldest_seconds, receipt_latency_avg FROM control.valve_relay_stats()",
            pg);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        return new ValveRelayStats(row.GetInt64(0), row.GetInt64(1), row.GetInt64(2), row.GetInt64(3),
            row.GetDouble(4), row.GetDouble(5));
    }

    /// <summary>拉取观测快照并打点。</summary>
    public async Task ReadStatsAsync(CancellationToken ct = default)
    {
        await using var pg = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT pending_count, unverified_count, confirmed_count, failed_count, oldest_seconds, receipt_latency_avg FROM control.valve_relay_stats()",
            pg);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            MigratorMetrics.RecordValveSnapshot(
                reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3),
                reader.GetDouble(4), reader.GetDouble(5));
        }
    }

    // ---- 内部实现 -------------------------------------------------------------

    private sealed record ResolvedTarget(long? LegacyDeviceId, string? Reason);

    private sealed record LegacyRow(long Id, ulong DeviceId, string? ActOrder, string? Memo, string? Result, DateTime? ExecuteTime);

    private sealed class ValveEvidenceException(string message) : Exception(message);

    private async Task<MySqlConnection> OpenLegacyAsync(CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(options.LegacyMySqlConnectionString))
        {
            throw new InvalidOperationException("缺少老库连接串(Control:LegacyMySqlConnectionString / ConnectionStrings:LegacyMySql)");
        }

        var builder = new MySqlConnectionStringBuilder(options.LegacyMySqlConnectionString)
        {
            AllowZeroDateTime = true,
            ConvertZeroDateTime = true,
            CharacterSet = "utf8mb4",
            Pooling = false,
        };
        var conn = new MySqlConnection(builder.ConnectionString);
        await conn.OpenAsync(ct);
        return conn;
    }

    private async Task<List<ValveIntent>> ReadDispatchableAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand($"""
            SELECT intent_id, control_log_id, device_id, legacy_device_id, device_name, command_seq,
                   act_order, act_param, act_type, creator_id, payload_hash, memo, mode, state,
                   send_token, legacy_log_id, sent_at, attempts
            FROM control.valve_dispatch_intent
            WHERE state = 'intent'
               OR (state = 'sending' AND mode = 'idempotent' AND attempts < $2)
            ORDER BY intent_id
            LIMIT $1
            """, pg);
        cmd.Parameters.AddWithValue(options.ValveBatchSize);
        cmd.Parameters.AddWithValue(options.ValveMaxAttempts);
        return await ReadIntentsAsync(cmd, ct);
    }

    private async Task<List<ValveIntent>> ReadAwaitingReceiptAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT intent_id, control_log_id, device_id, legacy_device_id, device_name, command_seq,
                   act_order, act_param, act_type, creator_id, payload_hash, memo, mode, state,
                   send_token, legacy_log_id, sent_at, attempts
            FROM control.valve_dispatch_intent
            WHERE state IN ('sent', 'unverified')
               OR (state = 'sending' AND mode = 'conservative')
            ORDER BY intent_id
            LIMIT $1
            """, pg);
        cmd.Parameters.AddWithValue(options.ValveBatchSize * 2);
        return await ReadIntentsAsync(cmd, ct);
    }

    private static async Task<List<ValveIntent>> ReadIntentsAsync(NpgsqlCommand cmd, CancellationToken ct)
    {
        var rows = new List<ValveIntent>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new ValveIntent(
                reader.GetInt64(0),
                reader.GetInt64(1),
                reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetInt64(5),
                reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.GetString(8),
                reader.IsDBNull(9) ? null : reader.GetInt32(9),
                reader.GetString(10),
                reader.GetString(11),
                reader.GetString(12),
                reader.GetString(13),
                reader.IsDBNull(14) ? null : reader.GetGuid(14),
                reader.IsDBNull(15) ? null : reader.GetInt64(15),
                reader.IsDBNull(16) ? null : reader.GetFieldValue<DateTimeOffset>(16),
                reader.GetInt32(17)));
        }

        return rows;
    }

    private async Task<ResolvedTarget> ResolveDispatchTargetAsync(
        NpgsqlConnection pg, ValveIntent intent, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT legacy_id FROM public.control_devices WHERE id = $1", pg);
        cmd.Parameters.AddWithValue(intent.DeviceId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return new ResolvedTarget(null, "控制器已不存在，无法派发");
        }

        var current = reader.IsDBNull(0) ? (long?)null : reader.GetInt64(0);
        if (current is null or <= 0)
        {
            return new ResolvedTarget(null, "控制器缺少老库映射(legacy_id)");
        }

        if (intent.LegacyDeviceId is not null && intent.LegacyDeviceId.Value != current.Value)
        {
            return new ResolvedTarget(null, $"设备映射在派发前变更({intent.LegacyDeviceId}→{current})");
        }

        return new ResolvedTarget(current.Value, null);
    }

    private static async Task<Guid?> ClaimAsync(NpgsqlConnection pg, long intentId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT control.claim_valve_send($1)", pg);
        cmd.Parameters.AddWithValue(intentId);
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is Guid token ? token : null;
    }

    private async Task HoldAsync(NpgsqlConnection pg, long intentId, string reason, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT control.hold_valve_intent($1, $2)", pg);
        cmd.Parameters.AddWithValue(intentId);
        cmd.Parameters.AddWithValue(reason);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> RegisterRetryAsync(NpgsqlConnection pg, long intentId, string? error, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            UPDATE control.valve_dispatch_intent
            SET attempts = attempts + 1, last_error = $2, updated_at = now()
            WHERE intent_id = $1 AND state = 'sending'
            RETURNING attempts
            """, pg);
        cmd.Parameters.AddWithValue(intentId);
        cmd.Parameters.AddWithValue((object?)error ?? DBNull.Value);
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is int attempts ? attempts : int.MaxValue;
    }

    /// <summary>
    /// 幂等路径:唯一收件表 + 旧控制日志 + 关联日志 ID 同一 MySQL 事务。
    /// 并发/重试时只复用同一收件记录,至多产生一条旧日志。
    /// </summary>
    private async Task<long> SendIdempotentAsync(
        MySqlConnection mysql, ValveIntent intent, long legacyDeviceId, CancellationToken ct)
    {
        await using var tx = await mysql.BeginTransactionAsync(ct);

        await using (var insert = new MySqlCommand("""
            INSERT INTO xs_valve_receipt (memo, control_log_id, device_id, payload_hash)
            VALUES (@memo, @log, @device, @hash)
            ON DUPLICATE KEY UPDATE memo = memo
            """, mysql, tx))
        {
            insert.Parameters.AddWithValue("@memo", intent.Memo);
            insert.Parameters.AddWithValue("@log", intent.ControlLogId);
            insert.Parameters.AddWithValue("@device", legacyDeviceId);
            insert.Parameters.AddWithValue("@hash", intent.PayloadHash);
            await insert.ExecuteNonQueryAsync(ct);
        }

        long? existing;
        await using (var read = new MySqlCommand(
                         "SELECT legacy_log_id FROM xs_valve_receipt WHERE memo = @memo FOR UPDATE",
                         mysql, tx))
        {
            read.Parameters.AddWithValue("@memo", intent.Memo);
            var value = await read.ExecuteScalarAsync(ct);
            existing = value is null or DBNull ? null : Convert.ToInt64(value);
        }

        if (existing is not null)
        {
            await tx.CommitAsync(ct);
            return existing.Value;
        }

        var legacyLogId = await InsertLegacyRowAsync(mysql, tx, intent, legacyDeviceId, ct);
        await using (var link = new MySqlCommand("""
            UPDATE xs_valve_receipt
            SET legacy_log_id = @legacy, device_id = @device
            WHERE memo = @memo
            """, mysql, tx))
        {
            link.Parameters.AddWithValue("@legacy", legacyLogId);
            link.Parameters.AddWithValue("@device", legacyDeviceId);
            link.Parameters.AddWithValue("@memo", intent.Memo);
            await link.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return legacyLogId;
    }

    /// <summary>
    /// 保守路径:先按 (Device_ID, Memo) 找既有证据;没有才插入一条。
    /// 调用前发送资格已消费,本方法不会被同一命令第二次调用(恢复走只读证据核对)。
    /// </summary>
    private async Task<long> SendConservativeAsync(
        MySqlConnection mysql, ValveIntent intent, long legacyDeviceId, CancellationToken ct)
    {
        var existing = await ReadLegacyByMemoAsync(mysql, legacyDeviceId, intent.Memo, ct);
        if (existing.Count > 1)
        {
            throw new ValveEvidenceException("旧库存在重复日志(Memo 相同)，需人工核对");
        }

        if (existing.Count == 1)
        {
            return existing[0].Id;
        }

        await using var tx = await mysql.BeginTransactionAsync(ct);
        var legacyLogId = await InsertLegacyRowAsync(mysql, tx, intent, legacyDeviceId, ct);
        await tx.CommitAsync(ct);
        return legacyLogId;
    }

    private static async Task<long> InsertLegacyRowAsync(
        MySqlConnection mysql, MySqlTransaction tx, ValveIntent intent, long legacyDeviceId, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand("""
            INSERT INTO yw_c_control_log_tbl
                (Device_ID, ActOrder, ActParam, ActType, ActEntity, Company_ID, ExecuteResult, CreateTime, Memo)
            VALUES (@device_id, @act_order, @act_param, @act_type, @act_entity, @company_id, '0', NOW(), @memo)
            """, mysql, tx);
        cmd.Parameters.AddWithValue("@device_id", legacyDeviceId);
        cmd.Parameters.AddWithValue("@act_order", intent.ActOrder);
        cmd.Parameters.AddWithValue("@act_param", (object?)intent.ActParam ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@act_type", intent.ActType);
        cmd.Parameters.AddWithValue("@act_entity", (object?)intent.CreatorId?.ToString() ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@company_id", 18L);
        cmd.Parameters.AddWithValue("@memo", intent.Memo);
        await cmd.ExecuteNonQueryAsync(ct);
        return cmd.LastInsertedId;
    }

    private static async Task<List<LegacyRow>> ReadLegacyByIdAsync(MySqlConnection mysql, long legacyLogId, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand("""
            SELECT ID, Device_ID, ActOrder, Memo, ExecuteResult, ExecuteTime
            FROM yw_c_control_log_tbl WHERE ID = @id
            """, mysql);
        cmd.Parameters.AddWithValue("@id", legacyLogId);
        return await ReadLegacyRowsAsync(cmd, ct, limit: 2);
    }

    private static async Task<List<LegacyRow>> ReadLegacyByMemoAsync(
        MySqlConnection mysql, long legacyDeviceId, string memo, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand("""
            SELECT ID, Device_ID, ActOrder, Memo, ExecuteResult, ExecuteTime
            FROM yw_c_control_log_tbl
            WHERE Device_ID = @device AND Memo = @memo
            ORDER BY ID
            LIMIT 5
            """, mysql);
        cmd.Parameters.AddWithValue("@device", legacyDeviceId);
        cmd.Parameters.AddWithValue("@memo", memo);
        return await ReadLegacyRowsAsync(cmd, ct, limit: 5);
    }

    private static async Task<List<LegacyRow>> ReadLegacyRowsAsync(MySqlCommand cmd, CancellationToken ct, int limit)
    {
        var rows = new List<LegacyRow>(limit);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new LegacyRow(
                Convert.ToInt64(reader.GetValue(0)),
                Convert.ToUInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : Convert.ToString(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : reader.GetDateTime(5)));
        }

        return rows;
    }

    private static async Task<long> CountLegacyByMemoAsync(
        MySqlConnection mysql, long legacyDeviceId, string memo, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand(
            "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Device_ID = @device AND Memo = @memo", mysql);
        cmd.Parameters.AddWithValue("@device", legacyDeviceId);
        cmd.Parameters.AddWithValue("@memo", memo);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    /// <summary>老库 ExecuteTime 是北京墙钟(datetime);按 +08:00 解释后转 UTC 写入 timestamptz。</summary>
    private static DateTimeOffset? ToOffset(DateTime? value) =>
        value is null
            ? null
            : new DateTimeOffset(DateTime.SpecifyKind(value.Value, DateTimeKind.Unspecified), TimeSpan.FromHours(8))
                .ToUniversalTime();
}
