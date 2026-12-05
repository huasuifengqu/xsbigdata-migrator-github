using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using Npgsql;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S2-08 部署验收:过渡 Relay 唯一领取并回收模拟回执、独立 Relay 以最小角色空队列启动、
/// 作业运行期间重启 Web 后仍可按原请求号追踪检查点。
/// </summary>
public sealed class DeploymentTests
{
    private const string ApiKey = "fixture-deploy-operator";

    [Fact]
    public async Task LegacyRelayOnly_IsTheOnlyConsumer_AndCollectsSimulatedReceipt()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var mysql = await MySqlTestDatabase.CreateAsync();
        await mysql.CreateLegacyControlTablesAsync();
        await using var conn = await pg.OpenAsync();
        await ExecuteAsync(conn, "INSERT INTO control_devices (id, legacy_id, name, on_off) VALUES (1, 8811, 'valve-1', false)");
        var commandId = await ScalarAsync<long>(conn, """
            INSERT INTO control_logs (device_id, act_order, act_type, create_time)
            VALUES (1, 'AC-OPEN', '1', now()) RETURNING id
            """);

        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = pg.ConnectionString,
            ["ConnectionStrings__LegacyMySql"] = mysql.ConnectionString,
            ["Logging__LogLevel__Default"] = "Information",
        };
        var legacyDll = HostDll("bin", "XsBigData.Migrator.dll");
        await using var first = WorkerProcessHarness.Start(legacyDll, "legacy-relay-a", env, "--relay-only");
        await using var second = WorkerProcessHarness.Start(legacyDll, "legacy-relay-b", env, "--relay-only");

        var memo = $"XS-{commandId}";
        var legacyId = await WaitForLegacyLogAsync(mysql, memo);
        await WaitUntilAsync(
            async () => !first.HasExited && !second.HasExited && await ScalarAsync<long>(conn, """
                SELECT count(*) FROM pg_locks
                WHERE locktype = 'advisory' AND granted AND objsubid = 1
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND (classid::bigint << 32 | objid::bigint) = 7813441093
                """) == 1,
            "两个过渡 Relay 实例没有形成唯一领取者");
        await Task.Delay(TimeSpan.FromSeconds(2));
        Assert.Equal(1L, await ScalarAsync<long>(conn, $"SELECT count(*) FROM public.control_logs WHERE id={commandId}"));
        Assert.Equal(1L, await MySqlScalarAsync<long>(mysql, "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Memo=@memo",
            ("@memo", memo)));
        Assert.True(await ScalarAsync<bool>(conn,
            $"SELECT dispatched_at IS NOT NULL AND legacy_log_id={legacyId} FROM control_logs WHERE id={commandId}"));

        // 模拟老采集机:读取老库控制日志并回写执行结果,过渡 Relay 应把结果与设备状态回写 PG。
        await MySqlExecuteAsync(mysql, $"UPDATE yw_c_control_log_tbl SET ExecuteResult='1', ExecuteTime=NOW() WHERE ID={legacyId}");
        await WaitUntilAsync(async () => await ScalarAsync<bool>(conn,
            $"SELECT execute_result='1' AND executed_at IS NOT NULL FROM control_logs WHERE id={commandId}"),
            "过渡 Relay 未回写执行结果");
        Assert.True(await ScalarAsync<bool>(conn, "SELECT on_off FROM control_devices WHERE id=1"));
    }

    [Fact]
    public async Task RelayUnit_StartsOnEmptyQueue_WithDedicatedRole()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await CliCommandTests.PrepareAsync(pg);
        var relayConnection = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
            { Options = "-c role=migrator_relay" }.ConnectionString;
        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = relayConnection,
            ["Control__MigrateOnStart"] = "false",
            ["Control__WorkerInstanceId"] = "relay-unit-test",
            ["Logging__LogLevel__Default"] = "Information",
        };
        await using var relay = WorkerProcessHarness.Start(
            HostDll("src/XsBigData.Migrator.Relay/bin", "XsBigData.Migrator.Relay.dll"), "relay-unit", env);
        await using var conn = await pg.OpenAsync();
        await WaitUntilAsync(async () => await ScalarAsync<long>(conn, """
            SELECT count(*) FROM control.worker_instance
            WHERE instance_id='relay:relay-unit-test' AND kind='relay'
            """) == 1, "Relay 未以独立角色上报心跳");
        var firstHeartbeat = await ScalarAsync<DateTime>(conn,
            "SELECT heartbeat_at FROM control.worker_instance WHERE instance_id='relay:relay-unit-test'");

        // 单独重启 Relay:同一实例号重新上报心跳,不产生任何 ETL 请求。
        relay.Kill();
        await using var restarted = WorkerProcessHarness.Start(
            HostDll("src/XsBigData.Migrator.Relay/bin", "XsBigData.Migrator.Relay.dll"), "relay-unit-restart", env);
        await WaitUntilAsync(async () => await ScalarAsync<DateTime>(conn,
            "SELECT heartbeat_at FROM control.worker_instance WHERE instance_id='relay:relay-unit-test'") > firstHeartbeat,
            "Relay 重启后未刷新心跳");
        Assert.Equal(0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.request"));
        Assert.Equal(0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.attempt"));
    }

    [Fact]
    public async Task WebRestartDuringRunningJob_KeepsCheckpointAndRequestQueryable()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var mysql = await MySqlTestDatabase.CreateAsync();
        await mysql.CreateMirrorTableAsync("yw_web_restart");
        await using (var source = await mysql.OpenAsync())
        {
            await SampleData.InsertMirrorRowsAsync(source, "yw_web_restart",
            [
                new(1, "a", 1.00m, 1, new DateTime(2026, 12, 1, 8, 0, 0)),
                new(2, "b", 2.00m, 2, new DateTime(2026, 12, 1, 8, 1, 0)),
                new(3, "c", 3.00m, 3, new DateTime(2026, 12, 1, 8, 2, 0)),
            ]);
        }

        var db = await CliCommandTests.PrepareAsync(pg);
        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition("mirror/yw_web_restart", "mirror", true, 3600, "incremental",
            "yw_web_restart", null, NextDueAt: DateTimeOffset.UtcNow.AddHours(1)), "deploy-test");
        var job = (await store.GetActiveJobAsync("mirror/yw_web_restart"))!;

        var keys = Directory.CreateTempSubdirectory("xsb-deploy-keys-").FullName;
        var faultDir = Path.Combine(Path.GetTempPath(), $"xsb-web-restart-{Guid.NewGuid():N}");
        var webConnection = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
            { Options = "-c role=migrator_web" }.ConnectionString;
        var workerConnection = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
            { Options = "-c role=migrator_worker" }.ConnectionString;
        try
        {
            var firstPort = FreePort();
            await using var firstWeb = StartWeb(webConnection, firstPort, keys);
            using var firstHttp = Client(firstPort);
            await WaitForWebAsync(firstHttp, firstWeb);

            using var post = new HttpRequestMessage(HttpMethod.Post, "/api/requests")
            {
                Content = JsonContent.Create(new { jobKey = "mirror/yw_web_restart", idempotencyKey = "web-restart-deploy" }),
            };
            post.Headers.Add("X-Api-Key", ApiKey);
            using var accepted = await firstHttp.SendAsync(post);
            var acceptedBody = await accepted.Content.ReadAsStringAsync();
            Assert.True(accepted.StatusCode == HttpStatusCode.Accepted, $"{accepted.StatusCode}: {acceptedBody}");
            var request = JsonDocument.Parse(acceptedBody).RootElement.GetProperty("requestId").GetGuid();

            var workerEnv = new Dictionary<string, string>
            {
                ["ConnectionStrings__Default"] = workerConnection,
                ["Control__LegacyMySqlConnectionString"] = mysql.ConnectionString,
                ["Control__MigrateOnStart"] = "false",
                ["Control__WorkerInstanceId"] = "web-restart-worker",
                ["Control__BatchSize"] = "1",
                ["XSBIGDATA_TEST_FAULT_POINT"] = "before-finalize",
                ["XSBIGDATA_TEST_FAULT_DIR"] = faultDir,
                ["Logging__LogLevel__Default"] = "Information",
            };
            await using var worker = WorkerProcessHarness.Start(
                WorkerEndToEndTests.LocateWorker(), "web-restart-worker", workerEnv);
            await WaitForFileAsync(Path.Combine(faultDir, "before-finalize.ready"), TimeSpan.FromSeconds(40));

            await using var conn = await pg.OpenAsync();
            Assert.Equal(3L, await ScalarAsync<long>(conn,
                $"SELECT max(cursor_value) FROM control.checkpoint WHERE job_id='{job.JobId}' AND segment='default'"));
            using (var running = await ReadJsonAsync(firstHttp, $"/api/requests/{request:D}", HttpStatusCode.OK))
            {
                Assert.Equal("running", running.RootElement.GetProperty("status").GetString());
            }

            // 作业执行中重启 Web:新进程按同一控制库与原请求号继续查询,检查点不受影响。
            firstWeb.Kill();
            var secondPort = FreePort();
            await using var secondWeb = StartWeb(webConnection, secondPort, keys);
            using var secondHttp = Client(secondPort);
            await WaitForWebAsync(secondHttp, secondWeb);
            using (var running = await ReadJsonAsync(secondHttp, $"/api/requests/{request:D}", HttpStatusCode.OK))
            {
                Assert.Equal("running", running.RootElement.GetProperty("status").GetString());
            }

            File.WriteAllText(Path.Combine(faultDir, "before-finalize.go"), DateTime.UtcNow.ToString("O"));
            await WaitUntilAsync(async () => await ScalarAsync<string>(conn,
                $"SELECT status FROM control.request WHERE request_id='{request}'") == "succeeded",
                "Worker 未在 Web 重启后完成请求");
            Assert.Equal(3L, await ScalarAsync<long>(conn,
                $"SELECT max(cursor_value) FROM control.checkpoint WHERE job_id='{job.JobId}' AND segment='default'"));
            using var final = await ReadJsonAsync(secondHttp, $"/api/requests/{request:D}", HttpStatusCode.OK);
            Assert.Equal("succeeded", final.RootElement.GetProperty("status").GetString());
        }
        finally
        {
            Directory.Delete(keys, recursive: true);
            if (Directory.Exists(faultDir))
            {
                Directory.Delete(faultDir, recursive: true);
            }
        }
    }

    private static WorkerProcessHarness StartWeb(string connection, int port, string keyFolder) =>
        WorkerProcessHarness.Start(HostDll("src/XsBigData.Migrator.Web/bin", "XsBigData.Migrator.Web.dll"),
            $"deploy-web-{port}", new Dictionary<string, string>
            {
                ["ConnectionStrings__Default"] = connection,
                ["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}",
                ["Control__MigrateOnStart"] = "false",
                ["Control__Web__KeyPath"] = keyFolder,
                ["Control__ApiKeys__0__Key"] = ApiKey,
                ["Control__ApiKeys__0__Role"] = "Operator",
                ["Migrator__CookieSecure"] = "none",
                ["Logging__LogLevel__Default"] = "Warning",
            });

    private static string HostDll(string projectOutput, string fileName)
    {
        var configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
        var path = Path.Combine(RepoRoot(), projectOutput, configuration, "net10.0", fileName);
        Assert.True(File.Exists(path), $"未找到宿主产物:{path};请先构建解决方案");
        return path;
    }

    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "XsBigData.Migrator.slnx")))
            {
                return dir.FullName;
            }
        }

        throw new DirectoryNotFoundException("未找到仓库根(缺少 XsBigData.Migrator.slnx)");
    }

    private static async Task<long> WaitForLegacyLogAsync(MySqlTestDatabase mysql, string memo)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        while (true)
        {
            await using var conn = await mysql.OpenAsync(timeout.Token);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT ID FROM yw_c_control_log_tbl WHERE Memo=@memo ORDER BY ID DESC LIMIT 1";
            cmd.Parameters.AddWithValue("@memo", memo);
            if (await cmd.ExecuteScalarAsync(timeout.Token) is { } value)
            {
                return Convert.ToInt64(value);
            }

            await Task.Delay(100, timeout.Token);
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> probe, string message)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        try
        {
            while (!await probe())
            {
                await Task.Delay(100, timeout.Token);
            }
        }
        catch (OperationCanceledException)
        {
            Assert.Fail(message);
        }
    }

    private static async Task WaitForFileAsync(string path, TimeSpan limit)
    {
        using var timeout = new CancellationTokenSource(limit);
        while (!File.Exists(path))
        {
            await Task.Delay(100, timeout.Token);
        }
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }

    private static HttpClient Client(int port) => new(new HttpClientHandler { AllowAutoRedirect = false })
        { BaseAddress = new Uri($"http://127.0.0.1:{port}"), Timeout = TimeSpan.FromSeconds(10) };

    private static async Task WaitForWebAsync(HttpClient http, WorkerProcessHarness process)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (!process.HasExited)
        {
            try
            {
                using var response = await http.GetAsync("/health/live", deadline.Token);
                if (response.IsSuccessStatusCode)
                {
                    return;
                }
            }
            catch (HttpRequestException) when (!deadline.IsCancellationRequested)
            {
            }

            await Task.Delay(150, deadline.Token);
        }

        Assert.Fail(process.ReadLog());
    }

    private static async Task<JsonDocument> ReadJsonAsync(HttpClient http, string path, HttpStatusCode expected)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, path);
        request.Headers.Add("X-Api-Key", ApiKey);
        using var response = await http.SendAsync(request);
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.StatusCode == expected, $"{path}: {response.StatusCode}: {body}");
        return JsonDocument.Parse(body);
    }

    private static async Task ExecuteAsync(NpgsqlConnection conn, string sql, params object[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var parameter in parameters)
        {
            cmd.Parameters.AddWithValue(parameter);
        }

        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<T> MySqlScalarAsync<T>(MySqlTestDatabase mysql, string sql, params (string Name, object Value)[] parameters)
    {
        await using var conn = await mysql.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var (name, value) in parameters)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        return (T)Convert.ChangeType((await cmd.ExecuteScalarAsync())!, typeof(T));
    }

    private static async Task MySqlExecuteAsync(MySqlTestDatabase mysql, string sql)
    {
        await using var conn = await mysql.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }
}
