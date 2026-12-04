using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S1-11 首个可恢复闭环:真实 CLI 同一套请求,Worker 在三个故障点被强杀,第二个 Worker 接管,
/// 操作员凭原请求编号查到完整尝试/批次/数据结果;批次集合与未中断执行一致。
/// </summary>
public sealed class WorkerEndToEndTests
{
    [Theory]
    [InlineData("after-read")]
    [InlineData("before-commit")]
    [InlineData("after-commit")]
    [InlineData("before-finalize")]
    public async Task Mirror_KillAtFaultPoint_SecondWorkerTakesOver_ByOriginalRequestId(string point)
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        var db = new ControlDatabase(pg.ConnectionString);
        await db.MigrateAsync();

        await my.CreateMirrorTableAsync("yw_test_table");
        await using (var mc = await my.OpenAsync())
        {
            await SampleData.InsertMirrorRowsAsync(mc, "yw_test_table", Enumerable.Range(1, 6)
                .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, new DateTime(2026, 12, 1, 8, 0, 0))));
        }

        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition("mirror/yw_test_table", "mirror", true, 60,
            "incremental", "yw_test_table", null), "test");
        await DeferScheduleAsync(pg, "mirror/yw_test_table");
        var requests = new RequestService(db, store);
        var accepted = await requests.SubmitAsync(new ActorContext("e2e", ActorRole.Operator),
            new SubmitRequest("mirror/yw_test_table", $"e2e-{point}"), TriggerSource.Cli);

        var faultDir = Path.Combine(Path.GetTempPath(), "xsbigdata-faults", Guid.NewGuid().ToString("N"));
        Environment.SetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR", faultDir);
        FaultInjection.Reset();
        var workerDll = LocateWorker();

        await using var workerA = WorkerProcessHarness.Start(workerDll, "worker-a",
            WorkerEnv(pg, my, "worker-a", point, faultDir));
        await FaultInjection.WaitReadyAsync(point, TimeSpan.FromSeconds(90));
        var paused = await requests.GetAsync(accepted.RequestId);
        Assert.Equal(point switch { "after-commit" => 1, "before-finalize" => 3, _ => 0 },
            paused!.Batches.Count);
        workerA.Kill();
        Assert.True(workerA.HasExited);

        await using var workerB = WorkerProcessHarness.Start(workerDll, "worker-b",
            WorkerEnv(pg, my, "worker-b", null, null));

        var view = await WaitTerminalAsync(requests, accepted.RequestId, TimeSpan.FromSeconds(90));
        Assert.Equal("succeeded", view.Status);
        Assert.Equal(2, view.Attempts.Count);
        Assert.Equal("interrupted", view.Attempts[0].Status);
        Assert.Equal("succeeded", view.Attempts[1].Status);
        Assert.Equal(3, view.Batches.Count);
        Assert.Equal(6, view.Batches.Sum(b => b.ScannedRows));
        Assert.Equal(6, view.Batches.Max(b => b.CheckpointAfter));

        await using var conn = await pg.OpenAsync();
        Assert.Equal(6L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM legacy_mirror.\"yw_test_table\""));
        Assert.Equal(6L, await SampleData.ScalarAsync(conn, "SELECT max(\"id\") FROM legacy_mirror.\"yw_test_table\""));
        Assert.Equal(6L, await SampleData.ScalarAsync(conn,
            "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key = 'mirror/yw_test_table/default'"));
        var trace = (workerA.ReadLog() + workerB.ReadLog()).Split('\n');
        Assert.All(view.Batches, batch => Assert.Contains(trace, line =>
            line.Contains(accepted.RequestId.ToString("D"), StringComparison.Ordinal)
            && line.Contains(batch.BatchId.ToString("D"), StringComparison.Ordinal)));

        if (point == "after-commit")
        {
            var rerun = await requests.SubmitAsync(new ActorContext("e2e", ActorRole.Operator),
                new SubmitRequest("mirror/yw_test_table", "e2e-rerun"), TriggerSource.Cli);
            var repeated = await WaitTerminalAsync(requests, rerun.RequestId, TimeSpan.FromSeconds(30));
            Assert.Equal("succeeded", repeated.Status);
            Assert.Equal(6, repeated.Batches.Sum(b => b.UnchangedRows));
            Assert.Equal(0, repeated.Batches.Sum(b => b.InsertedRows + b.UpdatedRows));
            Assert.All(repeated.Batches, b => Assert.Equal(6L, b.CheckpointAfter));
        }
    }

    [Fact]
    public async Task SensorReadings_KillAfterCommit_TakeoverCompletesWithQuarantineAndConflicts()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        var db = new ControlDatabase(pg.ConnectionString);
        await db.MigrateAsync();
        await my.CreateSensorTableAsync("yw_c_sensordata_tbl");
        await using (var mc = await my.OpenAsync())
        {
            await SampleData.InsertSensorRowsAsync(mc, "yw_c_sensordata_tbl",
            [
                (1, 9001, "S-9001", new DateTime(2026, 11, 30, 23, 59, 0), "12.5"),
                (2, 9001, "S-9001", new DateTime(2026, 11, 30, 23, 59, 0), "13.5"),
                (3, 9001, "S-9001", new DateTime(2026, 12, 1, 0, 1, 0), "12.8"),
                (4, 9999, "S-9999", new DateTime(2026, 12, 1, 8, 0, 0), "7.0"),
                (5, 9001, "S-9001", new DateTime(2026, 12, 1, 8, 1, 0), "abc"),
                (6, 9001, "S-9001", new DateTime(2030, 1, 1, 0, 0, 0), "9.9"),
            ]);
        }

        await using (var pc = await pg.OpenAsync())
        {
            await SampleData.SeedSensorAsync(pc);
            await SampleData.SeedDeviceMapAsync(pc);
        }

        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition("$sensorReadings", "sensor-pipeline", true, 60,
            "incremental", null, null), "test");
        await DeferScheduleAsync(pg, "$sensorReadings");
        var requests = new RequestService(db, store);
        var accepted = await requests.SubmitAsync(new ActorContext("e2e", ActorRole.Operator),
            new SubmitRequest("$sensorReadings", "e2e-sensor"), TriggerSource.Cli);

        var faultDir = Path.Combine(Path.GetTempPath(), "xsbigdata-faults", Guid.NewGuid().ToString("N"));
        Environment.SetEnvironmentVariable("XSBIGDATA_TEST_FAULT_DIR", faultDir);
        FaultInjection.Reset();
        var workerDll = LocateWorker();

        await using var workerA = WorkerProcessHarness.Start(workerDll, "worker-a",
            WorkerEnv(pg, my, "worker-a", "after-commit", faultDir));
        await FaultInjection.WaitReadyAsync("after-commit", TimeSpan.FromSeconds(90));
        workerA.Kill();

        await using var workerB = WorkerProcessHarness.Start(workerDll, "worker-b",
            WorkerEnv(pg, my, "worker-b", null, null));

        var view = await WaitTerminalAsync(requests, accepted.RequestId, TimeSpan.FromSeconds(90));
        Assert.Equal("succeeded", view.Status);
        Assert.Equal(2, view.Attempts.Count);
        Assert.Equal(2L, view.Batches.Sum(b => b.InsertedRows));
        Assert.Equal(3L, view.Batches.Sum(b => b.QuarantinedRows));

        await using var conn = await pg.OpenAsync();
        Assert.Equal(2L, await SampleData.ScalarAsync(conn, "SELECT count(*) FROM sensor_readings"));
        Assert.Equal(3L, await SampleData.ScalarAsync(conn,
            "SELECT count(*) FROM legacy_mirror.quarantine_readings"));
        Assert.Equal(1L, await SampleData.ScalarAsync(conn, """
            SELECT count(*) FROM legacy_mirror.sensor_conflict_evidence
            WHERE legacy_id = 2 AND existing_value = 12.5 AND incoming_value = 13.5
            """));
        Assert.Equal(6L, await SampleData.ScalarAsync(conn,
            "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key = '$sensorReadings/live/default'"));
    }

    /// <summary>把定时指针推远,让本用例只验证手工提交的请求(避免同作业定时请求先执行)。</summary>
    private static async Task DeferScheduleAsync(PgTestDatabase pg, string jobKey)
    {
        await using var conn = await pg.OpenAsync();
        await using var cmd = new NpgsqlCommand("""
            UPDATE control.schedule_pointer p
            SET next_due_at = now() + interval '1 day'
            FROM control.job j
            WHERE j.job_id = p.job_id AND j.job_key = $1
            """, conn);
        cmd.Parameters.AddWithValue(jobKey);
        await cmd.ExecuteNonQueryAsync();
    }

    internal static async Task<RequestView> WaitTerminalAsync(
        RequestService requests, Guid requestId, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var view = await requests.GetAsync(requestId);
            if (view is not null && view.Status is "succeeded" or "failed" or "canceled")
            {
                return view;
            }

            await Task.Delay(500);
        }

        throw new TimeoutException($"请求 {requestId} 未在 {timeout} 内到达终态");
    }

    internal static Dictionary<string, string> WorkerEnv(
        PgTestDatabase pg, MySqlTestDatabase my, string instance, string? faultPoint, string? faultDir)
    {
        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = pg.ConnectionString,
            ["Control__LegacyMySqlConnectionString"] = my.ConnectionString,
            ["Control__LegacySensorDatabase"] = my.DatabaseName,
            ["Control__WorkerInstanceId"] = instance,
            ["Control__LeaseSeconds"] = "3",
            ["Control__HeartbeatSeconds"] = "1",
            ["Control__ClaimPollSeconds"] = "1",
            ["Control__BatchSize"] = "2",
            ["Control__MigrateOnStart"] = "false",
            ["Logging__LogLevel__Default"] = "Information",
        };
        if (faultPoint is not null)
        {
            env["XSBIGDATA_TEST_FAULT_POINT"] = faultPoint;
            env["XSBIGDATA_TEST_FAULT_MODE"] = "pause";
            env["XSBIGDATA_TEST_FAULT_DIR"] = faultDir!;
        }

        return env;
    }

    internal static string LocateWorker()
    {
        var configured = Environment.GetEnvironmentVariable("XSBIGDATA_TEST_WORKER_HOST_DLL");
        if (!string.IsNullOrWhiteSpace(configured) && File.Exists(configured))
        {
            return configured;
        }

        var repo = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", ".."));
        foreach (var configuration in new[] { "Release", "Debug" })
        {
            var candidate = Path.Combine(repo, "src", "XsBigData.Migrator.Worker", "bin",
                configuration, "net10.0", "XsBigData.Migrator.Worker.dll");
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }

        throw new FileNotFoundException("未找到 Worker 宿主产物,请先构建解决方案");
    }
}
