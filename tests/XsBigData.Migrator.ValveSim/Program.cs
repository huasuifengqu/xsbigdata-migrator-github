using MySqlConnector;

// S4-03 模拟回执端:扮演老采集机,轮询 yw_c_control_log_tbl 待执行行并回写执行结果。
// 只用于演练/验收;不连接 PG,不感知 Relay 内部状态。
// 用法: ValveSim --mysql "<conn>" [--delay 1] [--result 1] [--limit 20] [--watch]
//   默认处理完当前待执行行即退出;--watch 持续轮询直到 Ctrl+C。

var argsMap = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
for (var i = 0; i < args.Length; i++)
{
    if (!args[i].StartsWith("--", StringComparison.Ordinal)) continue;
    var key = args[i][2..];
    string? value = i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal) ? args[++i] : null;
    argsMap[key] = value;
}

var connectionString = argsMap.GetValueOrDefault("mysql")
    ?? Environment.GetEnvironmentVariable("XSBIGDATA_SIM_MYSQL")
    ?? throw new InvalidOperationException("缺少 --mysql 连接串");
var delay = TimeSpan.FromSeconds(double.TryParse(argsMap.GetValueOrDefault("delay"), out var d) ? d : 1);
var result = argsMap.GetValueOrDefault("result") ?? "1";
var limit = int.TryParse(argsMap.GetValueOrDefault("limit"), out var l) ? l : 20;
var watch = argsMap.ContainsKey("watch");

Console.WriteLine($"[valve-sim] 启动:delay={delay.TotalSeconds}s result={result} watch={watch}");
var handled = 0;
do
{
    var batch = await ReadPendingAsync(connectionString, limit);
    foreach (var row in batch)
    {
        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay);
        }

        await using var conn = new MySqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new MySqlCommand("""
            UPDATE yw_c_control_log_tbl
            SET ExecuteResult = @result, ExecuteTime = NOW()
            WHERE ID = @id AND ExecuteResult = '0'
            """, conn);
        cmd.Parameters.AddWithValue("@result", result);
        cmd.Parameters.AddWithValue("@id", row.LogId);
        var affected = await cmd.ExecuteNonQueryAsync();
        handled++;
        Console.WriteLine($"[valve-sim] {(affected > 0 ? "回执" : "跳过")} ID={row.LogId} Memo={row.Memo} Device={row.DeviceId}");
    }

    if (!watch)
    {
        break;
    }

    await Task.Delay(TimeSpan.FromSeconds(1));
}
while (true);

Console.WriteLine($"[valve-sim] 结束:处理 {handled} 条");

static async Task<List<(long LogId, string Memo, long DeviceId)>> ReadPendingAsync(string connectionString, int limit)
{
    var rows = new List<(long, string, long)>();
    await using var conn = new MySqlConnection(connectionString);
    await conn.OpenAsync();
    await using var cmd = new MySqlCommand("""
        SELECT ID, COALESCE(Memo, ''), Device_ID
        FROM yw_c_control_log_tbl
        WHERE ExecuteResult = '0'
        ORDER BY ID
        LIMIT @limit
        """, conn);
    cmd.Parameters.AddWithValue("@limit", limit);
    await using var reader = await cmd.ExecuteReaderAsync();
    while (await reader.ReadAsync())
    {
        rows.Add((Convert.ToInt64(reader.GetValue(0)), Convert.ToString(reader.GetValue(1)) ?? string.Empty,
            Convert.ToInt64(reader.GetValue(2))));
    }

    return rows;
}
