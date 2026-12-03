using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S0-02 冒烟:一次性 PG/MySQL/SQLite 夹具可重复建库、使用、清理;
/// 两个独立 Worker 进程可由外部在故障点触发并强制结束,结束后仍可从数据库核查落库结果。
/// </summary>
public sealed class SmokeTests
{
    [Fact]
    public async Task PgFixture_CreateUseDrop_IsRepeatable()
    {
        string name;
        await using (var db = await PgTestDatabase.CreateAsync())
        {
            name = db.DatabaseName;
            await using var conn = await db.OpenAsync();
            Assert.Equal(1L, await SampleData.ScalarAsync(conn, "SELECT 1"));
            await SampleData.SeedSensorAsync(conn);
            await SampleData.SeedDeviceMapAsync(conn);
            Assert.Equal(1L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM legacy_mirror.legacy_device_map"));
        }

        await using var admin = new NpgsqlConnection(TestEnvironment.PgAdmin);
        await admin.OpenAsync();
        await using var check = admin.CreateCommand();
        check.CommandText = "SELECT count(*) FROM pg_database WHERE datname = @name";
        check.Parameters.AddWithValue("@name", name);
        Assert.Equal(0L, (long)(await check.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task MySqlFixture_CreateUseDrop_IsRepeatable()
    {
        string name;
        await using (var db = await MySqlTestDatabase.CreateAsync())
        {
            name = db.DatabaseName;
            await db.CreateMirrorTableAsync("yw_test_table");
            await using var conn = await db.OpenAsync();
            await SampleData.InsertMirrorRowsAsync(conn, "yw_test_table",
            [
                new(1, "a", 1.00m, 1, new DateTime(2026, 12, 1, 8, 0, 0)),
                new(2, "b", 2.00m, 2, new DateTime(2026, 12, 1, 8, 1, 0)),
            ]);
            Assert.Equal(2, await SampleData.CountAsync(conn, "yw_test_table"));
        }

        await using var admin = new MySqlConnection(TestEnvironment.MySqlAdmin);
        await admin.OpenAsync();
        await using var check = admin.CreateCommand();
        check.CommandText = "SELECT count(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = @name";
        check.Parameters.AddWithValue("@name", name);
        Assert.Equal(0L, Convert.ToInt64(await check.ExecuteScalarAsync()));
    }

    [Fact]
    public async Task SqliteFixture_SeedAndDispose()
    {
        var db = await SqliteTestDatabase.CreateAsync();
        var path = db.Path;
        await using (db)
        {
            var options = new DbContextOptionsBuilder<MigratorDbContext>().UseSqlite($"Data Source={path}").Options;
            await using var ctx = new MigratorDbContext(options);
            Assert.Equal(1, await ctx.Users.CountAsync());
            Assert.Equal(2, await ctx.SyncJobs.CountAsync());
            Assert.Equal(1, await ctx.AuditLogs.CountAsync());
            Assert.Equal("$2a$11$abcdefghijklmnopqrstuv", (await ctx.Users.SingleAsync()).PasswordHash);
        }

        Assert.False(File.Exists(path));
    }

    [Fact]
    public async Task SensorReadings_CrossMonthAndArchivedMonth()
    {
        await using var db = await PgTestDatabase.CreateAsync();
        await using var conn = await db.OpenAsync();
        await SampleData.SeedSensorAsync(conn);
        await using (var insert = conn.CreateCommand())
        {
            insert.CommandText = """
                INSERT INTO sensor_readings (sensor_id, recorded_at, value) VALUES
                    (1, '2026-11-30 23:59:00', 12.5),
                    (1, '2026-12-01 00:01:00', 12.8),
                    (1, '2024-03-15 10:00:00', 9.9)
                """;
            await insert.ExecuteNonQueryAsync();
        }

        Assert.Equal(1L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM sensor_readings_2024_03"));
        Assert.Equal(2L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM sensor_readings WHERE recorded_at >= '2026-11-01'"));
    }

    [Fact]
    public async Task TwoWorkerProcesses_ExternalFaultAndKill_RemainInspectable()
    {
        await using var db = await PgTestDatabase.CreateAsync();
        var faultDirectory = Path.Combine(Path.GetTempPath(), "xsbigdata-faults", Guid.NewGuid().ToString("N"));
        Environment.SetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR", faultDirectory);
        FaultInjection.Reset();

        var workerDll = LocateTestWorker();
        var env = new Dictionary<string, string>
        {
            ["XSBIGDATA_TEST_PG_DB"] = db.ConnectionString,
        };
        var pausedEnv = new Dictionary<string, string>(env)
        {
            ["XSBIGDATA_TEST_FAULT_DIR"] = faultDirectory,
            ["XSBIGDATA_TEST_FAULT_POINT"] = FaultPoints.AfterCommit,
            ["XSBIGDATA_TEST_FAULT_MODE"] = "pause",
        };

        await using var workerA = WorkerProcessHarness.Start(workerDll, "worker-a", pausedEnv);
        await FaultInjection.WaitReadyAsync(FaultPoints.AfterCommit, TimeSpan.FromSeconds(60));

        await using var workerB = WorkerProcessHarness.Start(workerDll, "worker-b", env, "--exit-after-done");
        await workerB.WaitForExitAsync(TimeSpan.FromSeconds(60));
        Assert.Equal(0, workerB.ExitCode);

        workerA.Kill();
        Assert.True(workerA.HasExited);
        Assert.DoesNotContain("[worker-a] done", workerA.ReadLog());

        await using var conn = await db.OpenAsync();
        Assert.Equal(1L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM test_worker_events WHERE worker = 'worker-a' AND event = 'after-commit'"));
        Assert.Equal(0L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM test_worker_events WHERE worker = 'worker-a' AND event = 'done'"));
        Assert.Equal(1L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM test_worker_events WHERE worker = 'worker-b' AND event = 'done'"));
    }

    private static string LocateTestWorker()
    {
        var configured = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_WORKER_DLL");
        if (!string.IsNullOrWhiteSpace(configured) && File.Exists(configured))
        {
            return configured;
        }

        var repo = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", ".."));
        foreach (var configuration in new[] { "Release", "Debug" })
        {
            var candidate = Path.Combine(repo, "tests", "XsBigData.Migrator.TestWorker", "bin",
                configuration, "net10.0", "XsBigData.Migrator.TestWorker.dll");
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }

        throw new FileNotFoundException(
            "未找到测试 Worker 产物,请先构建解决方案或设置 XSBIGDATA_TEST_WORKER_DLL。");
    }
}
