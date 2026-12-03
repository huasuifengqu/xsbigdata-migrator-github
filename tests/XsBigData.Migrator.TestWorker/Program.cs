using Npgsql;

// S0-02 独立 Worker 进程夹具:连接测试 PG,按顺序经过四个故障点并记录事件。
// 故障点由外部环境变量控制;测试进程可等待 ready 标记、强制结束本进程,再从数据库核查已落库事件。
var name = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_WORKER_NAME") ?? "worker";
var connectionString = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_PG_DB")
    ?? throw new InvalidOperationException("缺少 XSBIGDATA_TEST_PG_DB(测试进程注入)");
var exitAfterDone = args.Contains("--exit-after-done", StringComparer.Ordinal);

await using var connection = new NpgsqlConnection(connectionString);
await connection.OpenAsync();
await ExecuteAsync("CREATE TABLE IF NOT EXISTS test_worker_events (worker text NOT NULL, event text NOT NULL, at timestamptz NOT NULL DEFAULT now())");
await RecordAsync("started");

foreach (var point in new[] { "after-read", "before-commit", "after-commit", "before-finalize" })
{
    // 先落事件再进入故障点:模拟"该阶段成果已落库,随后进程在响应/收尾前被强制结束"
    await RecordAsync(point);
    await TriggerAsync(point);
}

await RecordAsync("done");
if (!exitAfterDone)
{
    await Task.Delay(Timeout.Infinite);
}

return 0;

async Task ExecuteAsync(string sql)
{
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = sql;
    await cmd.ExecuteNonQueryAsync();
}

async Task RecordAsync(string @event)
{
    await using var cmd = connection.CreateCommand();
    cmd.CommandText = "INSERT INTO test_worker_events (worker, event) VALUES ($1, $2)";
    cmd.Parameters.AddWithValue(name);
    cmd.Parameters.AddWithValue(@event);
    await cmd.ExecuteNonQueryAsync();
    Console.WriteLine($"[{name}] {@event}");
}

async Task TriggerAsync(string point)
{
    var configured = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_POINT");
    if (!string.Equals(configured, point, StringComparison.OrdinalIgnoreCase))
    {
        return;
    }

    var directory = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR")
        ?? Path.Combine(Path.GetTempPath(), "xsbigdata-faults");
    Directory.CreateDirectory(directory);
    await File.WriteAllTextAsync(Path.Combine(directory, point + ".ready"), DateTime.UtcNow.ToString("O"));
    if (string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_MODE"), "throw", StringComparison.OrdinalIgnoreCase))
    {
        throw new InvalidOperationException($"模拟故障:{point}");
    }

    var go = Path.Combine(directory, point + ".go");
    var deadline = DateTime.UtcNow.AddSeconds(60);
    while (!File.Exists(go))
    {
        if (DateTime.UtcNow > deadline)
        {
            throw new TimeoutException($"故障点 {point} 等待放行超时");
        }

        await Task.Delay(100);
    }
}
