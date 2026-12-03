using MySqlConnector;
using Npgsql;

namespace XsBigData.Migrator.DbTests.Infrastructure;

/// <summary>
/// 测试样本数据(S0-02):连续坏行、重叠源键、跨月读数、历史归档分区、同设备两条命令。
/// 全部为合成数据,不含任何生产内容;时间字段一律使用北京时间墙钟(与老库语义一致)。
/// </summary>
public static class SampleData
{
    /// <summary>一条镜像样本行;Flag 取 ulong.MaxValue 时会被 TypeMap 拒绝,用于构造"坏行"。</summary>
    public sealed record MirrorRow(long Id, string? Name, decimal? Amount, ulong? Flag, DateTime? ReportTime);

    public static async Task InsertMirrorRowsAsync(
        MySqlConnection conn, string table, IEnumerable<MirrorRow> rows, CancellationToken ct = default)
    {
        foreach (var row in rows)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                INSERT INTO `{table}` (`ID`, `Name`, `Amount`, `Flag`, `ReportTime`)
                VALUES (@id, @name, @amount, @flag, @time)
                """;
            cmd.Parameters.AddWithValue("@id", row.Id);
            cmd.Parameters.AddWithValue("@name", (object?)row.Name ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@amount", (object?)row.Amount ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@flag", (object?)row.Flag ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@time", (object?)row.ReportTime ?? DBNull.Value);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>连续坏行 101–103:业务列(Flag)为 ulong.MaxValue,归一化必然失败;104 为正常行。</summary>
    public static IReadOnlyList<MirrorRow> BadPageThenGoodRow(DateTime? day = null)
    {
        var at = day ?? new DateTime(2026, 12, 1, 8, 0, 0);
        return
        [
            new(101, "bad-101", 1.00m, ulong.MaxValue, at),
            new(102, "bad-102", 2.00m, ulong.MaxValue, at),
            new(103, "bad-103", 3.00m, ulong.MaxValue, at),
            new(104, "good-104", 4.00m, 4, at),
        ];
    }

    public static async Task InsertSensorRowsAsync(
        MySqlConnection conn, string table,
        IEnumerable<(long Id, long DeviceId, string? Code, DateTime Time, string? Value)> rows,
        CancellationToken ct = default)
    {
        foreach (var row in rows)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                INSERT INTO `{table}` (`ID`, `Device_ID`, `Device_Code`, `ReportTime`, `ReportValue`)
                VALUES (@id, @device, @code, @time, @value)
                """;
            cmd.Parameters.AddWithValue("@id", row.Id);
            cmd.Parameters.AddWithValue("@device", row.DeviceId);
            cmd.Parameters.AddWithValue("@code", (object?)row.Code ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@time", row.Time);
            cmd.Parameters.AddWithValue("@value", (object?)row.Value ?? DBNull.Value);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>跨月读数:同一设备在 2026-11 与 2026-12 各一条,值合法。</summary>
    public static IReadOnlyList<(long Id, long DeviceId, string? Code, DateTime Time, string? Value)> CrossMonthSensorRows() =>
    [
        (1, 9001, "S-9001", new DateTime(2026, 11, 30, 23, 59, 0), "12.5"),
        (2, 9001, "S-9001", new DateTime(2026, 12, 1, 0, 1, 0), "12.8"),
    ];

    public static async Task<int> CountAsync(MySqlConnection conn, string table, CancellationToken ct = default)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM `{table}`";
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
    }

    public static async Task<long> ScalarAsync(NpgsqlConnection conn, string sql, CancellationToken ct = default)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0 : Convert.ToInt64(value);
    }

    /// <summary>预置设备映射:老设备 9001 → 新 sensors.id=1,供传感器实时读数用例。</summary>
    public static async Task SeedSensorAsync(NpgsqlConnection conn, int sensorId = 1, string code = "S-9001", CancellationToken ct = default)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO sensors (id, code, name) VALUES ($1, $2, $3)
            ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code
            """;
        cmd.Parameters.AddWithValue(sensorId);
        cmd.Parameters.AddWithValue(code);
        cmd.Parameters.AddWithValue($"测试设备 {code}");
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public static async Task SeedDeviceMapAsync(
        NpgsqlConnection conn, long legacyDeviceId = 9001, int sensorId = 1, string code = "S-9001", CancellationToken ct = default)
    {
        await using (var create = conn.CreateCommand())
        {
            create.CommandText = """
                CREATE TABLE IF NOT EXISTS legacy_mirror.legacy_device_map (
                    legacy_device_id bigint PRIMARY KEY,
                    legacy_code      text,
                    sensor_id        integer NOT NULL,
                    source           text NOT NULL DEFAULT 'auto',
                    mapped_at        timestamp NOT NULL DEFAULT now()
                )
                """;
            await create.ExecuteNonQueryAsync(ct);
        }

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id, legacy_code, sensor_id, source)
            VALUES ($1, $2, $3, 'manual')
            ON CONFLICT (legacy_device_id) DO UPDATE SET sensor_id = EXCLUDED.sensor_id, source = 'manual'
            """;
        cmd.Parameters.AddWithValue(legacyDeviceId);
        cmd.Parameters.AddWithValue(code);
        cmd.Parameters.AddWithValue(sensorId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>阀门本地测试日志 + 回执模拟器:同一设备两条命令,用于 S0-02 夹具冒烟。</summary>
    public static async Task SeedTwoValveCommandsAsync(NpgsqlConnection conn, long deviceId = 7813441, CancellationToken ct = default)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO control_logs (device_id, command, memo, create_time, dispatched_at)
            VALUES ($1, 'open',  'XS-1001', now(), NULL),
                   ($1, 'close', 'XS-1002', now(), NULL)
            """;
        cmd.Parameters.AddWithValue(deviceId);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
