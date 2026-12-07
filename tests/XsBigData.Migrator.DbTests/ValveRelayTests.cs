using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Control.Valve;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S4-02 阀门派发意图、旧库幂等与回执恢复。
/// 覆盖:幂等路径至多一条旧日志、双 Relay 竞争、旧库写成功而 PG 回写丢失后的补记、
/// 查无日志/载荷不符/重复日志挂起、保守路径发送资格一次性、映射变更、超时后迟到回执不回滚新状态。
/// </summary>
public sealed class ValveRelayTests
{
    private const int DeviceId = 9001;
    private const long LegacyDeviceId = 7_100_001;

    [Fact]
    public async Task 幂等派发_重复运行只写一条旧库日志()
    {
        await using var env = await ValveEnv.CreateAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");

        var created = await env.Store.CreateIntentsAsync("idempotent");
        Assert.Equal(1, created);
        Assert.Equal(1, await env.Store.DispatchAsync());
        // 第二轮无候选(状态已 sent),不再写第二条
        Assert.Equal(0, await env.Store.DispatchAsync());

        Assert.Equal(1L, await env.LegacyCountAsync("XS-" + logId));
        var (legacyLogId, dispatched) = await env.ReadControlLogAsync(logId);
        Assert.NotNull(legacyLogId);
        Assert.True(dispatched);
        var receiptLogId = await env.ScalarLongAsync(
            $"SELECT legacy_log_id FROM xs_valve_receipt WHERE memo = 'XS-{logId}'");
        Assert.Equal(legacyLogId, receiptLogId);
        Assert.Equal("sent", await env.IntentStateAsync(logId));
    }

    [Fact]
    public async Task 回执落账_唯一匹配才确认并联动设备状态()
    {
        await using var env = await ValveEnv.CreateAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");
        await env.Store.CreateIntentsAsync("idempotent");
        await env.Store.DispatchAsync();

        await env.SimulateCollectorAsync(logId, "1");

        Assert.Equal(1, await env.Store.CollectReceiptsAsync());
        var (_, dispatched) = await env.ReadControlLogAsync(logId);
        Assert.True(dispatched);

        await using var conn = await env.Pg.OpenAsync();
        await using var read = new NpgsqlCommand(
            "SELECT execute_result, executed_at IS NOT NULL FROM control_logs WHERE id = $1", conn);
        read.Parameters.AddWithValue(logId);
        await using var reader = await read.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal("1", reader.GetString(0));
        Assert.True(reader.GetBoolean(1));
        await reader.DisposeAsync();

        await using var device = new NpgsqlCommand("SELECT on_off FROM control_devices WHERE id = $1", conn);
        device.Parameters.AddWithValue(DeviceId);
        Assert.True((bool)(await device.ExecuteScalarAsync())!);
        Assert.Equal("confirmed", await env.IntentStateAsync(logId));
    }

    [Fact]
    public async Task 双Relay竞争_同一命令只落一条日志()
    {
        await using var env = await ValveEnv.CreateAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");
        await env.Store.CreateIntentsAsync("idempotent");
        var other = env.NewStore();

        var results = await Task.WhenAll(env.Store.DispatchAsync(), other.DispatchAsync());
        Assert.Equal(1, results.Sum());

        Assert.Equal(1L, await env.LegacyCountAsync("XS-" + logId));
        await using var conn = await env.Pg.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM control.valve_dispatch_intent WHERE control_log_id = $1", conn);
        cmd.Parameters.AddWithValue(logId);
        Assert.Equal(1L, Convert.ToInt64(await cmd.ExecuteScalarAsync()));
        Assert.Single(await env.LegacyRowsAsync("XS-" + logId));
    }

    [Fact]
    public async Task 旧库写成功但PG回写丢失_恢复补记且不再写日志()
    {
        await using var env = await ValveEnv.CreateAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");
        await env.Store.CreateIntentsAsync("idempotent");

        // 模拟:发送资格已消费、老库事务已提交(收件记录+控制日志),但 PG 回写未发生
        var token = await env.ClaimAsync(logId);
        Assert.NotNull(token);
        var legacyLogId = await env.CommitLegacyTransactionAsync(logId);

        // 新一轮:幂等路径按同一 memo 恢复,只回写不新增
        Assert.Equal(1, await env.Store.DispatchAsync());
        Assert.Equal(1L, await env.LegacyCountAsync("XS-" + logId));
        var (recorded, dispatched) = await env.ReadControlLogAsync(logId);
        Assert.Equal(legacyLogId, recorded);
        Assert.True(dispatched);
        Assert.Equal("sent", await env.IntentStateAsync(logId));

        // 旧库已提交的日志按原 ID 落账,不产生第二条
        await env.SimulateCollectorAsync(logId, "1");
        await env.Store.CollectReceiptsAsync();
        Assert.Equal("confirmed", await env.IntentStateAsync(logId));
        Assert.Equal(1L, await env.LegacyCountAsync("XS-" + logId));
    }

    [Fact]
    public async Task 查无日志与载荷不符_挂起设备且留原因()
    {
        await using var env = await ValveEnv.CreateAsync();
        var missing = await env.SeedCommandAsync("AC-OPEN", DeviceId + 1);
        await env.Store.CreateIntentsAsync("idempotent");
        await env.Store.DispatchAsync();

        await env.DeleteLegacyAsync("XS-" + missing);
        await env.Store.CollectReceiptsAsync();

        Assert.Equal("unverified", await env.IntentStateAsync(missing));
        Assert.Contains("查无对应控制日志", await env.HoldReasonAsync(missing));
        Assert.Contains("查无对应控制日志", await env.ControlLogHoldAsync(missing));

        // 载荷不符:老库命令被改成别的指令
        var mismatched = await env.SeedCommandAsync("AC-CLOSE");
        await env.Store.CreateIntentsAsync("idempotent");
        await env.Store.DispatchAsync();
        await env.UpdateLegacyActOrderAsync("XS-" + mismatched, "AC-OPEN");
        await env.SimulateCollectorAsync(mismatched, "1");
        await env.Store.CollectReceiptsAsync();

        Assert.Equal("unverified", await env.IntentStateAsync(mismatched));
        Assert.Contains("载荷与意图不符", await env.HoldReasonAsync(mismatched));
    }

    [Fact]
    public async Task 保守路径_发送资格一次性且不重发()
    {
        await using var env = await ValveEnv.CreateAsync(mode: "conservative");
        var logId = await env.SeedCommandAsync("AC-OPEN");

        await env.Store.CreateIntentsAsync("conservative");
        // 模拟旧实例已消费资格但未写老库即崩溃
        var token = await env.ClaimAsync(logId);
        Assert.NotNull(token);

        // 接管者:既拿不到第二次资格,也不会补写老库
        Assert.Null(await env.ClaimAsync(logId));
        await env.Store.DispatchAsync();
        await env.Store.CollectReceiptsAsync();
        Assert.Equal(0L, await env.LegacyCountAsync("XS-" + logId));

        // 超窗后转待核对,设备保持占用
        await Task.Delay(TimeSpan.FromSeconds(2.2));
        await env.Store.SweepTimeoutsAsync();
        Assert.Equal("unverified", await env.IntentStateAsync(logId));
        Assert.Contains("已消费发送资格", await env.HoldReasonAsync(logId));
    }

    [Fact]
    public async Task 映射变更与超时迟到回执_挂起或按最新状态收敛()
    {
        await using var env = await ValveEnv.CreateAsync();
        var moved = await env.SeedCommandAsync("AC-OPEN", DeviceId + 2);
        await env.Store.CreateIntentsAsync("idempotent");
        await env.ChangeLegacyMappingAsync(DeviceId + 2, LegacyDeviceId + 99);
        await env.Store.DispatchAsync();

        Assert.Equal("unverified", await env.IntentStateAsync(moved));
        Assert.Contains("设备映射在派发前变更", await env.HoldReasonAsync(moved));
        Assert.Equal(0L, await env.LegacyCountAsync("XS-" + moved));

        // 迟到回执:新命令已确认后,旧命令的回执不得回滚设备状态
        var older = await env.SeedCommandAsync("AC-OPEN", DeviceId + 3);
        var newer = await env.SeedCommandAsync("AC-CLOSE", DeviceId + 3);
        await env.Store.CreateIntentsAsync("idempotent");
        await env.Store.DispatchAsync();

        await env.SimulateCollectorAsync(newer, "1");
        await env.Store.CollectReceiptsAsync();
        await env.SimulateCollectorAsync(older, "1");
        await env.Store.CollectReceiptsAsync();

        await using var conn = await env.Pg.OpenAsync();
        await using var device = new NpgsqlCommand("SELECT on_off FROM control_devices WHERE id = $1", conn);
        device.Parameters.AddWithValue(DeviceId + 3);
        Assert.False((bool)(await device.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task 人工裁定后的迟到回执只登记Relay()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var env = await ValveEnv.CreateAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");
        await env.Store.CreateIntentsAsync("idempotent", ct);
        await env.Store.DispatchAsync(ct);
        await using var conn = await env.Pg.OpenAsync();
        await using (var adjudicate = new NpgsqlCommand("""
            UPDATE control_logs
            SET execute_result = '7', executed_at = TIMESTAMP '2026-12-08 09:00:00',
                dispatch_hold_reason = NULL
            WHERE id = $1
            """, conn))
        {
            adjudicate.Parameters.AddWithValue(logId);
            Assert.Equal(1, await adjudicate.ExecuteNonQueryAsync(ct));
        }

        await env.SimulateCollectorAsync(logId, "1");
        Assert.Equal(1, await env.Store.CollectReceiptsAsync(ct));

        await using (var duplicateFinish = new NpgsqlCommand("""
            SELECT control.finish_valve_dispatch(intent_id, send_token, legacy_log_id)
            FROM control.valve_dispatch_intent WHERE control_log_id = $1
            """, conn))
        {
            duplicateFinish.Parameters.AddWithValue(logId);
            Assert.False((bool)(await duplicateFinish.ExecuteScalarAsync(ct))!);
        }
        Assert.Equal("confirmed", await env.IntentStateAsync(logId));

        await using var read = new NpgsqlCommand("""
            SELECT l.execute_result, l.executed_at, d.on_off
            FROM control_logs l JOIN control_devices d ON l.device_id = d.id
            WHERE l.id = $1
            """, conn);
        read.Parameters.AddWithValue(logId);
        await using var row = await read.ExecuteReaderAsync(ct);
        Assert.True(await row.ReadAsync(ct));
        Assert.Equal("7", row.GetString(0));
        Assert.Equal(new DateTime(2026, 12, 8, 9, 0, 0), row.GetDateTime(1));
        Assert.False(row.GetBoolean(2));
    }

    [Fact]
    public async Task N减一主系统_缺少派发状态列仍可派发()
    {
        await using var env = await ValveEnv.CreateAsync();
        await env.DropStateColumnsAsync();
        var logId = await env.SeedCommandAsync("AC-OPEN");

        await env.Store.CreateIntentsAsync("idempotent");
        Assert.Equal(1, await env.Store.DispatchAsync());
        Assert.Equal(1L, await env.LegacyCountAsync("XS-" + logId));
        var (recorded, dispatched) = await env.ReadControlLogAsync(logId);
        Assert.NotNull(recorded);
        Assert.True(dispatched);
    }

    /// <summary>一次性 PG + MySQL 夹具与常用操作。</summary>
    private sealed class ValveEnv : IAsyncDisposable
    {
        private readonly ControlOptions options;

        private ValveEnv(PgTestDatabase pg, MySqlTestDatabase my, ControlOptions options, ValveCommandRelayStore store)
        {
            Pg = pg;
            My = my;
            this.options = options;
            Store = store;
        }

        public PgTestDatabase Pg { get; }

        public MySqlTestDatabase My { get; }

        public ValveCommandRelayStore Store { get; }

        public static async Task<ValveEnv> CreateAsync(string mode = "idempotent")
        {
            var pg = await PgTestDatabase.CreateAsync();
            var my = await MySqlTestDatabase.CreateAsync();
            try
            {
                await new ControlDatabase(pg.ConnectionString).MigrateAsync();
                await my.CreateLegacyControlTablesAsync();
                await my.CreateValveReceiptTableAsync();

                await using (var conn = await pg.OpenAsync())
                {
                    await using var seed = new NpgsqlCommand("""
                        INSERT INTO control_devices (id, legacy_id, name, on_off, updated_at)
                        VALUES (9001, 7100001, '测试阀', false, now()),
                               (9002, 7100002, '测试阀2', false, now()),
                               (9003, 7100003, '测试阀3', false, now()),
                               (9004, 7100004, '测试阀4', false, now())
                        """, conn);
                    await seed.ExecuteNonQueryAsync();
                }

                var options = new ControlOptions
                {
                    ConnectionString = pg.ConnectionString,
                    LegacyMySqlConnectionString = my.ConnectionString,
                    ValveRelayMode = mode,
                    ValveReceiptTimeout = TimeSpan.FromSeconds(2),
                    ValveMaxAttempts = 3,
                    ValveBatchSize = 20,
                };
                var store = new ValveCommandRelayStore(
                    new ControlDatabase(pg.ConnectionString), options,
                    NullLogger<ValveCommandRelayStore>.Instance);
                return new ValveEnv(pg, my, options, store);
            }
            catch
            {
                await pg.DisposeAsync();
                await my.DisposeAsync();
                throw;
            }
        }

        public ValveCommandRelayStore NewStore() => new(
            new ControlDatabase(Pg.ConnectionString), options, NullLogger<ValveCommandRelayStore>.Instance);

        public async Task<long> SeedCommandAsync(string actOrder, int deviceId = DeviceId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO control_logs (device_id, act_order, act_type, create_time)
                VALUES ($1, $2, '1', (now() AT TIME ZONE 'Asia/Shanghai'))
                RETURNING id
                """, conn);
            cmd.Parameters.AddWithValue(deviceId);
            cmd.Parameters.AddWithValue(actOrder);
            return (long)(await cmd.ExecuteScalarAsync())!;
        }

        public async Task<Guid?> ClaimAsync(long logId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand("""
                SELECT control.claim_valve_send(i.intent_id)
                FROM control.valve_dispatch_intent i WHERE i.control_log_id = $1
                """, conn);
            cmd.Parameters.AddWithValue(logId);
            var value = await cmd.ExecuteScalarAsync();
            return value is Guid token ? token : null;
        }

        public async Task<long> CommitLegacyTransactionAsync(long logId)
        {
            await using var conn = await My.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await using (var receipt = new MySqlCommand("""
                INSERT INTO xs_valve_receipt (memo, control_log_id, device_id, payload_hash)
                VALUES (@memo, @log, @device, 'hash')
                """, conn, tx))
            {
                receipt.Parameters.AddWithValue("@memo", "XS-" + logId);
                receipt.Parameters.AddWithValue("@log", logId);
                receipt.Parameters.AddWithValue("@device", LegacyDeviceId);
                await receipt.ExecuteNonQueryAsync();
            }

            long legacyLogId;
            await using (var insert = new MySqlCommand("""
                INSERT INTO yw_c_control_log_tbl
                    (Device_ID, ActOrder, ActParam, ActType, Company_ID, ExecuteResult, CreateTime, Memo)
                VALUES (@device, 'AC-OPEN', NULL, '1', 18, '0', NOW(), @memo)
                """, conn, tx))
            {
                insert.Parameters.AddWithValue("@device", LegacyDeviceId);
                insert.Parameters.AddWithValue("@memo", "XS-" + logId);
                await insert.ExecuteNonQueryAsync();
                legacyLogId = insert.LastInsertedId;
            }

            await using (var link = new MySqlCommand(
                             "UPDATE xs_valve_receipt SET legacy_log_id = @legacy WHERE memo = @memo", conn, tx))
            {
                link.Parameters.AddWithValue("@legacy", legacyLogId);
                link.Parameters.AddWithValue("@memo", "XS-" + logId);
                await link.ExecuteNonQueryAsync();
            }

            await tx.CommitAsync();
            return legacyLogId;
        }

        public async Task SimulateCollectorAsync(long logId, string result)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand("""
                UPDATE yw_c_control_log_tbl SET ExecuteResult = @result, ExecuteTime = NOW()
                WHERE Memo = @memo
                """, conn);
            cmd.Parameters.AddWithValue("@result", result);
            cmd.Parameters.AddWithValue("@memo", "XS-" + logId);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task DeleteLegacyAsync(string memo)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand("DELETE FROM yw_c_control_log_tbl WHERE Memo = @memo", conn);
            cmd.Parameters.AddWithValue("@memo", memo);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task UpdateLegacyActOrderAsync(string memo, string actOrder)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand(
                "UPDATE yw_c_control_log_tbl SET ActOrder = @order WHERE Memo = @memo", conn);
            cmd.Parameters.AddWithValue("@order", actOrder);
            cmd.Parameters.AddWithValue("@memo", memo);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task<long> LegacyCountAsync(string memo)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand(
                "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Memo = @memo", conn);
            cmd.Parameters.AddWithValue("@memo", memo);
            return Convert.ToInt64(await cmd.ExecuteScalarAsync());
        }

        public async Task<List<long>> LegacyRowsAsync(string memo)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand("SELECT ID FROM yw_c_control_log_tbl WHERE Memo = @memo", conn);
            cmd.Parameters.AddWithValue("@memo", memo);
            var rows = new List<long>();
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                rows.Add(Convert.ToInt64(reader.GetValue(0)));
            }

            return rows;
        }

        public async Task<(long? LegacyLogId, bool Dispatched)> ReadControlLogAsync(long logId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT legacy_log_id, dispatched_at IS NOT NULL FROM control_logs WHERE id = $1", conn);
            cmd.Parameters.AddWithValue(logId);
            await using var reader = await cmd.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            return (reader.IsDBNull(0) ? null : reader.GetInt64(0), reader.GetBoolean(1));
        }

        public async Task<string> IntentStateAsync(long logId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id = $1", conn);
            cmd.Parameters.AddWithValue(logId);
            return (string)(await cmd.ExecuteScalarAsync())!;
        }

        public async Task<string?> HoldReasonAsync(long logId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT hold_reason FROM control.valve_dispatch_intent WHERE control_log_id = $1", conn);
            cmd.Parameters.AddWithValue(logId);
            return await cmd.ExecuteScalarAsync() as string;
        }

        public async Task<string?> ControlLogHoldAsync(long logId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT dispatch_hold_reason FROM control_logs WHERE id = $1", conn);
            cmd.Parameters.AddWithValue(logId);
            return await cmd.ExecuteScalarAsync() as string;
        }

        public async Task ChangeLegacyMappingAsync(int deviceId, long legacyId)
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "UPDATE control_devices SET legacy_id = $2 WHERE id = $1", conn);
            cmd.Parameters.AddWithValue(deviceId);
            cmd.Parameters.AddWithValue(legacyId);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task DropStateColumnsAsync()
        {
            await using var conn = await Pg.OpenAsync();
            await using var cmd = new NpgsqlCommand("""
                ALTER TABLE control_logs
                    DROP COLUMN dispatching_at,
                    DROP COLUMN dispatch_hold_reason,
                    DROP COLUMN superseded_at
                """, conn);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task<long?> ScalarLongAsync(string sql)
        {
            await using var conn = await My.OpenAsync();
            await using var cmd = new MySqlCommand(sql, conn);
            var value = await cmd.ExecuteScalarAsync();
            return value is null or DBNull ? null : Convert.ToInt64(value);
        }

        public async ValueTask DisposeAsync()
        {
            await Pg.DisposeAsync();
            await My.DisposeAsync();
        }
    }
}
