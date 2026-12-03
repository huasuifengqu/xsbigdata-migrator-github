namespace XsBigData.Migrator.Control;

/// <summary>外部可触发的 Worker 故障点(测试用;生产未配置时零行为)。</summary>
public static class WorkerFaults
{
    public static async Task TriggerAsync(string point, CancellationToken ct)
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_POINT"), point,
                StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        var directory = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR")
            ?? Path.Combine(Path.GetTempPath(), "xsbigdata-faults");
        Directory.CreateDirectory(directory);
        await File.WriteAllTextAsync(Path.Combine(directory, point + ".ready"), DateTime.UtcNow.ToString("O"), ct);
        if (string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_MODE"), "throw",
                StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"模拟故障:{point}");
        }

        var go = Path.Combine(directory, point + ".go");
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while (!File.Exists(go))
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"故障点 {point} 等待外部放行超时");
            }

            await Task.Delay(100, ct);
        }
    }
}
