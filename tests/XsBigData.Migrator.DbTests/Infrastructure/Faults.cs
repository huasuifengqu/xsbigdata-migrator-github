using System.Diagnostics;
using System.Text;

namespace XsBigData.Migrator.DbTests.Infrastructure;

/// <summary>可控故障点名称(S0-02):读源之后、提交之前、提交之后、写终态之前。</summary>
public static class FaultPoints
{
    public const string AfterRead = "after-read";
    public const string BeforeCommit = "before-commit";
    public const string AfterCommit = "after-commit";
    public const string BeforeFinalize = "before-finalize";
}

/// <summary>被测进程内的模拟故障指示。</summary>
public sealed class SimulatedFaultException(string point)
    : Exception($"模拟故障:{point}(由 XSBIGDATA_TEST_FAULT_POINT 触发)");

/// <summary>
/// 外部可触发的故障注入点。被测 Worker 读取环境变量 XSBIGDATA_TEST_FAULT_POINT/MODE/DIR:
/// - throw:在该点抛出 <see cref="SimulatedFaultException"/>,用于"提交前断连";
/// - pause:写 &lt;point&gt;.ready 后阻塞,直到外部测试进程创建 &lt;point&gt;.go;
///   Worker 在暂停期间被强制结束时,测试仍可从数据库核查已落库结果。
/// </summary>
public static class FaultInjection
{
    public static string Directory =>
        Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR")
        ?? Path.Combine(Path.GetTempPath(), "xsbigdata-faults");

    public static bool IsActive(string point) =>
        string.Equals(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_POINT"), point, StringComparison.OrdinalIgnoreCase);

    public static async Task TriggerAsync(string point, CancellationToken ct = default)
    {
        if (!IsActive(point))
        {
            return;
        }

        System.IO.Directory.CreateDirectory(Directory);
        var mode = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_MODE") ?? "pause";
        var ready = Path.Combine(Directory, point + ".ready");
        await File.WriteAllTextAsync(ready, DateTime.UtcNow.ToString("O"), ct);
        if (mode.Equals("throw", StringComparison.OrdinalIgnoreCase))
        {
            throw new SimulatedFaultException(point);
        }

        var go = Path.Combine(Directory, point + ".go");
        var timeoutSeconds = int.TryParse(Environment.GetEnvironmentVariable("XSBIGDATA_TEST_FAULT_TIMEOUT_SECONDS"), out var s) ? s : 60;
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        while (!File.Exists(go))
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"故障点 {point} 等待外部放行超时({timeoutSeconds}s)");
            }

            await Task.Delay(100, ct);
        }
    }

    /// <summary>外部测试侧:等待被测进程到达指定故障点。</summary>
    public static async Task WaitReadyAsync(string point, TimeSpan timeout)
    {
        var ready = Path.Combine(Directory, point + ".ready");
        var deadline = DateTime.UtcNow + timeout;
        while (!File.Exists(ready))
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"等待故障点 {point} 就绪超时;目录 {Directory}");
            }

            await Task.Delay(100);
        }
    }

    /// <summary>外部测试侧:放行暂停的故障点。</summary>
    public static void Release(string point)
    {
        System.IO.Directory.CreateDirectory(Directory);
        File.WriteAllText(Path.Combine(Directory, point + ".go"), DateTime.UtcNow.ToString("O"));
    }

    /// <summary>清理本次测试的故障标记。</summary>
    public static void Reset()
    {
        if (!System.IO.Directory.Exists(Directory))
        {
            return;
        }

        foreach (var file in System.IO.Directory.EnumerateFiles(Directory, "*.ready")
                     .Concat(System.IO.Directory.EnumerateFiles(Directory, "*.go")))
        {
            File.Delete(file);
        }
    }
}

/// <summary>
/// 独立 Worker 进程夹具(S0-02):启动/强杀/等待故障标记/收集日志。
/// 供"两个独立 Worker 进程 + 外部故障触发"的接管用例复用;S1-02 起指向真实 Worker 宿主。
/// </summary>
public sealed class WorkerProcessHarness : IAsyncDisposable
{
    private readonly Process process;
    private readonly FileStream logStream;

    private WorkerProcessHarness(Process process, FileStream logStream, string logFile)
    {
        this.process = process;
        this.logStream = logStream;
        LogFile = logFile;
    }

    public string LogFile { get; }

    public int Id => process.Id;

    public bool HasExited => process.HasExited;

    public int ExitCode => process.ExitCode;

    public static WorkerProcessHarness Start(
        string assemblyPath,
        string name,
        IReadOnlyDictionary<string, string>? environment = null,
        params string[] args)
    {
        var logDir = Path.Combine(Path.GetTempPath(), "xsbigdata-worker-logs");
        System.IO.Directory.CreateDirectory(logDir);
        var logFile = Path.Combine(logDir, $"{name}-{DateTime.UtcNow:yyyyMMddHHmmssfff}.log");
        var logStream = new FileStream(logFile, FileMode.Create, FileAccess.Write, FileShare.ReadWrite);
        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add(assemblyPath);
        foreach (var arg in args)
        {
            psi.ArgumentList.Add(arg);
        }

        psi.Environment["XSBIGDATA_TEST_WORKER_NAME"] = name;
        if (environment is not null)
        {
            foreach (var (key, value) in environment)
            {
                psi.Environment[key] = value;
            }
        }

        var process = new Process { StartInfo = psi, EnableRaisingEvents = true };
        var gate = new object();
        void Append(string? line)
        {
            if (line is null)
            {
                return;
            }

            lock (gate)
            {
                var bytes = Encoding.UTF8.GetBytes(line + Environment.NewLine);
                logStream.Write(bytes);
                logStream.Flush();
            }
        }

        process.OutputDataReceived += (_, e) => Append(e.Data);
        process.ErrorDataReceived += (_, e) => Append(e.Data);
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return new WorkerProcessHarness(process, logStream, logFile);
    }

    public async Task WaitForExitAsync(TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        try
        {
            await process.WaitForExitAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException($"Worker 进程 {process.Id} 未在 {timeout} 内退出");
        }
    }

    /// <summary>强制结束进程(模拟 Worker 崩溃/断电,不执行任何收尾逻辑)。</summary>
    public void Kill()
    {
        if (!process.HasExited)
        {
            process.Kill(entireProcessTree: true);
            process.WaitForExit(10_000);
        }
    }

    public string ReadLog()
    {
        lock (logStream)
        {
            logStream.Flush();
        }

        using var reader = new FileStream(LogFile, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using var text = new StreamReader(reader, Encoding.UTF8);
        return text.ReadToEnd();
    }

    public async ValueTask DisposeAsync()
    {
        Kill();
        process.Dispose();
        await logStream.DisposeAsync();
    }
}
