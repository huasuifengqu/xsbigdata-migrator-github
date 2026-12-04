using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed class JobHealthTests
{
    [Fact]
    public async Task HealthHonorsPerJobExpectationsAndDeduplicatesAndResolvesAlertsAcrossWorkers()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        var owner = await CliCommandTests.PrepareAsync(pg);
        var worker = new ControlDatabase(new NpgsqlConnectionStringBuilder(pg.ConnectionString)
            { Options = "-c role=migrator_worker" }.ConnectionString);
        var t0 = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 10);
        var clock = new TestClock(t0.AddMinutes(4));
        var now = clock.GetUtcNow();
        var options = new ControlOptions
        {
            ConnectionString = worker.ConnectionString,
            ExpectedUpdateSeconds = new Dictionary<string, int> { ["$sensorReadings"] = 30 },
        };
        var healthy = await JobAsync(owner, "mirror/steady", true, t0);
        var stopped = await JobAsync(owner, "mirror/stopped", true, t0);
        var lagging = await JobAsync(owner, "mirror/lagging", true, t0);
        var failures = await JobAsync(owner, "mirror/failing", true, t0);
        var live = await JobAsync(owner, "$sensorReadings", true, t0, "sensor-pipeline");
        var canceled = await JobAsync(owner, "$map", false, t0, "map");
        var retrying = await JobAsync(owner, "$replay-quarantine", false, t0, "replay-quarantine");
        await JobAsync(owner, "mirror/future", true, now.AddMinutes(1));
        await JobAsync(owner, "mirror/disabled", false, t0);
        await using var conn = await pg.OpenAsync();
        await SeedCheckpointAsync(conn, healthy, 5);
        var material = await SeedRunAsync(conn, healthy, t0, "succeeded", 5);
        await RecordChangedBatchAsync(conn, healthy, material, 5, t0);
        var current = await SeedRunAsync(conn, healthy, now.AddSeconds(-10), "succeeded", 5);
        await SeedRunAsync(conn, stopped, t0, "succeeded");
        await SeedRunAsync(conn, lagging, now.AddSeconds(-10), "succeeded", 70);
        await SeedCheckpointAsync(conn, lagging, 30);
        await SeedRunAsync(conn, failures, now.AddSeconds(-10), "failed", error: "Password=fixture-value");
        await SeedRunAsync(conn, live, t0, "succeeded");
        await SeedRunAsync(conn, live, now.AddSeconds(-10), "succeeded");
        await SeedRunAsync(conn, canceled, now.AddSeconds(-8), "canceled", error: "cancel requested");
        await SeedRunAsync(conn, retrying, now.AddSeconds(-30), "queued", error: "temporary");
        await SeedRunAsync(conn, retrying, now.AddSeconds(-20), "queued");
        await ExecuteAsync(conn, """
            INSERT INTO control.worker_instance (instance_id, kind, heartbeat_at)
            VALUES ('test-worker','etl',$1), ('test-relay','relay',$2)
            """, now, t0);

        var service = new JobHealthService(worker, options, clock);
        var report = await service.ProbeAsync(includeJobs: true);
        Assert.True(report.DatabaseReady);
        Assert.Equal("degraded", report.Status);
        var states = report.Jobs.ToDictionary(job => job.JobKey);
        Assert.Equal("idle", states[healthy.JobKey].State);
        Assert.Equal(current.Request, states[healthy.JobKey].LastRequestId);
        Assert.Equal(now.AddSeconds(-10), states[healthy.JobKey].LastSuccessAt);
        Assert.Equal(t0, states[healthy.JobKey].LastChangedAt);
        Assert.Equal("5", states[healthy.JobKey].SourcePosition);
        Assert.Equal("default: 5", states[healthy.JobKey].Checkpoint);
        Assert.Equal("overdue", states[stopped.JobKey].State);
        Assert.Equal("lagging", states[lagging.JobKey].State);
        Assert.Equal(40L, states[lagging.JobKey].Backlog);
        Assert.Equal("source-stale", states[live.JobKey].State);
        Assert.Equal("failed", states[failures.JobKey].State);
        Assert.Equal("Password=***", states[failures.JobKey].LastError);
        Assert.Equal("canceled", states[canceled.JobKey].State);
        Assert.Null(states[canceled.JobKey].Issue);
        Assert.Equal("retrying", states[retrying.JobKey].State);
        Assert.Equal(now.AddSeconds(-30), states[retrying.JobKey].OldestQueuedAt);
        Assert.Equal("never-run", states["mirror/future"].State);
        Assert.Equal("disabled", states["mirror/disabled"].State);
        Assert.Equal("healthy", report.Workers.Single(w => w.Kind == "etl").Status);
        Assert.Equal("stale", report.Workers.Single(w => w.Kind == "relay").Status);
        Assert.True((await service.ProbeAsync(includeJobs: false)).DatabaseReady);

        var first = new JobHealthAlerts(worker, service, clock);
        var second = new JobHealthAlerts(worker, service, clock);
        await Task.WhenAll(first.ScanAsync(), second.ScanAsync());
        await first.ScanAsync();
        Assert.Equal(4L, await ScalarAsync<long>(conn, "SELECT count(*) FROM public.alert_events WHERE resolved_at IS NULL"));
        Assert.Equal(4L, await ScalarAsync<long>(conn, "SELECT count(DISTINCT job_id) FROM control.job_health_incident WHERE resolved_at IS NULL"));

        clock.Now = now.AddSeconds(5);
        foreach (var job in new[] { stopped, lagging, failures, live })
        {
            var completion = await SeedRunAsync(conn, job, now.AddSeconds(2), "succeeded", job == lagging ? 70 : null);
            if (job == lagging)
            {
                await SeedCheckpointAsync(conn, lagging, 70);
            }
            if (job == live)
            {
                await RecordChangedBatchAsync(conn, live, completion, 1, now.AddSeconds(2));
            }
        }

        await Task.WhenAll(first.ScanAsync(), second.ScanAsync());
        await second.ScanAsync();
        Assert.Equal(0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.job_health_incident WHERE resolved_at IS NULL"));
        Assert.Equal(4L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.job_health_incident WHERE recovery_alert_id IS NOT NULL"));
        Assert.Equal(4L, await ScalarAsync<long>(conn, "SELECT count(*) FROM public.alert_events WHERE content LIKE '%【已恢复】%'"));
        Assert.Equal(8L, await ScalarAsync<long>(conn, "SELECT count(*) FROM public.alert_events WHERE resolved_at IS NOT NULL AND NOT is_read"));
    }

    [Fact]
    public async Task WebPreservesAnonymousSummaryAndSeparatesLivenessReadinessAndAuthenticatedDetails()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        var db = await CliCommandTests.PrepareAsync(pg);
        var stamp = DateTimeOffset.UtcNow.AddMinutes(-5);
        var job = await JobAsync(db, "mirror/visible-on-auth", true, stamp);
        await using (var conn = await pg.OpenAsync())
        {
            await SeedRunAsync(conn, job, stamp, "failed", error: "fixture failure");
        }
        await new ControlAccounts(db).InitializeAsync("operator", "Health test", "fixture-Health-2026", CancellationToken.None);

        var keys = Directory.CreateTempSubdirectory("xsb-health-keys-").FullName;
        try
        {
            var port = FreePort();
            var web = new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Options = "-c role=migrator_web" };
            await using var server = StartWeb(web.ConnectionString, port, keys);
            using var http = Client(port);
            await WaitForWebAsync(http, server);
            using var raw = await ReadJsonAsync(http, "/health", HttpStatusCode.OK);
            Assert.Equal("degraded", raw.RootElement.GetProperty("status").GetString());
            Assert.Equal(ControlContract.Current, raw.RootElement.GetProperty("contract").GetInt32());
            Assert.Empty(raw.RootElement.GetProperty("checks").EnumerateArray());
            Assert.False(raw.RootElement.TryGetProperty("jobs", out _));
            using var ready = await ReadJsonAsync(http, "/health/ready", HttpStatusCode.OK);
            Assert.Equal("healthy", ready.RootElement.GetProperty("status").GetString());
            using var anonymousPage = await http.GetAsync("/operations/health");
            Assert.Equal(HttpStatusCode.Redirect, anonymousPage.StatusCode);

            using var key = new HttpRequestMessage(HttpMethod.Get, "/health");
            key.Headers.Add("X-Api-Key", "fixture-health-view-key");
            using var authorized = await http.SendAsync(key);
            using var details = JsonDocument.Parse(await authorized.Content.ReadAsStringAsync());
            Assert.Equal("control-database", details.RootElement.GetProperty("checks")[0].GetProperty("name").GetString());
            var visible = Assert.Single(details.RootElement.GetProperty("jobs").EnumerateArray());
            Assert.Equal("mirror/visible-on-auth", visible.GetProperty("jobKey").GetString());
            Assert.Equal("failed", visible.GetProperty("state").GetString());

            var login = await http.GetStringAsync("/login");
            var csrf = WebUtility.HtmlDecode(Regex.Match(login, "name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"").Groups[1].Value);
            Assert.NotEmpty(csrf);
            using var form = new FormUrlEncodedContent(new Dictionary<string, string>
            {
                ["username"] = "operator", ["password"] = "fixture-Health-2026", ["__RequestVerificationToken"] = csrf,
            });
            using var signed = await http.PostAsync("/auth/login", form);
            Assert.Equal(HttpStatusCode.Redirect, signed.StatusCode);
            var page = WebUtility.HtmlDecode(await http.GetStringAsync("/operations/health"));
            Assert.Contains("mirror/visible-on-auth", page);
            Assert.Contains("最近实质变化", page);

            var unavailablePort = FreePort();
            var noDb = new NpgsqlConnectionStringBuilder(web.ConnectionString) { Port = FreePort(), Timeout = 1 };
            await using var offline = StartWeb(noDb.ConnectionString, unavailablePort, keys);
            using var offlineHttp = Client(unavailablePort);
            await WaitForWebAsync(offlineHttp, offline);
            using var live = await ReadJsonAsync(offlineHttp, "/health/live", HttpStatusCode.OK);
            using var down = await ReadJsonAsync(offlineHttp, "/health", HttpStatusCode.ServiceUnavailable);
            using var unready = await ReadJsonAsync(offlineHttp, "/health/ready", HttpStatusCode.ServiceUnavailable);
            Assert.Equal("healthy", live.RootElement.GetProperty("status").GetString());
            Assert.Equal("unhealthy", unready.RootElement.GetProperty("status").GetString());
            Assert.Empty(down.RootElement.GetProperty("checks").EnumerateArray());
        }
        finally
        {
            Directory.Delete(keys, recursive: true);
        }
    }

    private static async Task<JobSnapshot> JobAsync(ControlDatabase db, string key, bool enabled, DateTimeOffset due, string kind = "mirror")
    {
        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition(key, kind, enabled, 60, "incremental",
            kind == "mirror" ? key.Split('/')[1] : null, null, NextDueAt: due), "health-test");
        return (await store.GetActiveJobAsync(key))!;
    }

    private static async Task<(Guid Request, Guid Attempt)> SeedRunAsync(NpgsqlConnection conn, JobSnapshot job,
        DateTimeOffset time, string status, long? upper = null, string? error = null)
    {
        var id = RequestId.New();
        var attempt = RequestId.New();
        await ExecuteAsync(conn, """
            WITH seeded AS (
                INSERT INTO control.request (request_id, job_id, revision_id, trigger_source, caller_id, idempotency_key,
                    parameter_fingerprint, status, created_at, started_at, finished_at, scan_upper, last_error)
                VALUES ($1,$2,$3,'cli','health-fixture',$1::uuid::text,'fixture',$4,$5,$5,
                    CASE WHEN $4='queued' THEN NULL ELSE $5 END,$6,$7)
                RETURNING request_id
            )
            INSERT INTO control.attempt (attempt_id, request_id, attempt_no, worker_instance, status, started_at, finished_at, last_error)
            SELECT $8,request_id,1,'health-test',CASE WHEN $4='queued' THEN 'interrupted' ELSE $4 END,$5,$5,$7 FROM seeded
            """, id, job.JobId, job.RevisionId, status, time,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)upper ?? DBNull.Value },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)error ?? DBNull.Value }, attempt);
        return (id, attempt);
    }

    private static Task SeedCheckpointAsync(NpgsqlConnection conn, JobSnapshot job, long cursor)
    {
        var key = ControlStore.CheckpointOf(job);
        return ExecuteAsync(conn, """
            INSERT INTO control.checkpoint (checkpoint_key,job_id,source_epoch,segment,projection,cursor_value)
            VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (checkpoint_key) DO UPDATE SET cursor_value=EXCLUDED.cursor_value
            """, key.Key, job.JobId, job.SourceEpoch, key.Segment, key.Projection, cursor);
    }

    private static Task RecordChangedBatchAsync(NpgsqlConnection conn, JobSnapshot job, (Guid Request, Guid Attempt) run,
        long cursor, DateTimeOffset time)
    {
        var key = ControlStore.CheckpointOf(job);
        return ExecuteAsync(conn, """
            WITH planned AS (
                INSERT INTO control.batch_plan (batch_id,request_id,attempt_id,step_no,seq_no,source_epoch,checkpoint_key,
                    segment,projection,input_from,input_to,conversion_version,resource_generations)
                VALUES ($1,$2,$3,1,1,$4,$5,$6,$7,0,$8,'fixture','{}') RETURNING batch_id
            )
            INSERT INTO control.batch_commit (batch_id,attempt_id,resource_generations,scanned_rows,inserted_rows,updated_rows,
                unchanged_rows,quarantined_rows,checkpoint_after,source_max,committed_at)
            SELECT batch_id,$3,'{}',1,1,0,0,0,$8,$8,$9 FROM planned
            """, RequestId.New(), run.Request, run.Attempt, job.SourceEpoch, key.Key, key.Segment, key.Projection, cursor, time);
    }

    private static async Task ExecuteAsync(NpgsqlConnection conn, string sql, params object[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var parameter in parameters)
        {
            if (parameter is NpgsqlParameter typed)
            {
                cmd.Parameters.Add(typed);
            }
            else
            {
                cmd.Parameters.AddWithValue(parameter);
            }
        }
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }

    private static HttpClient Client(int port) => new(new HttpClientHandler { AllowAutoRedirect = false })
        { BaseAddress = new Uri($"http://127.0.0.1:{port}"), Timeout = TimeSpan.FromSeconds(10) };

    private static WorkerProcessHarness StartWeb(string connection, int port, string keyFolder)
    {
        var worker = new FileInfo(WorkerEndToEndTests.LocateWorker());
        var dll = Path.GetFullPath(Path.Combine(worker.DirectoryName!, "../../../../XsBigData.Migrator.Web/bin",
            worker.Directory!.Parent!.Name, "net10.0/XsBigData.Migrator.Web.dll"));
        return WorkerProcessHarness.Start(dll, $"health-web-{port}", new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = connection,
            ["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}",
            ["Control__MigrateOnStart"] = "false",
            ["Control__Health__ProbeTimeoutSeconds"] = "1",
            ["Control__Web__KeyPath"] = keyFolder,
            ["Control__ApiKeys__0__Key"] = "fixture-health-view-key",
            ["Control__ApiKeys__0__Role"] = "Viewer",
            ["Migrator__CookieSecure"] = "none",
        });
    }

    private static async Task WaitForWebAsync(HttpClient http, WorkerProcessHarness process)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(18));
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
        using var response = await http.GetAsync(path);
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.StatusCode == expected, $"{path}: {response.StatusCode}: {body}");
        return JsonDocument.Parse(body);
    }

    private sealed class TestClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = now;
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
