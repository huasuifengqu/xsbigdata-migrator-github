using System.Data.Common;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

[Collection("S2-09 capacity and shadow")]
public sealed partial class Phase2ShadowAcceptanceTests
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(45);
    private static readonly DateTime SeedTime = new(2026, 12, 1, 8, 0, 0);
    private static string LegacyDll => Environment.GetEnvironmentVariable("XSBIGDATA_S209_LEGACY_DLL") ?? "";
    public static bool Configured => File.Exists(LegacyDll) &&
        Directory.Exists(Environment.GetEnvironmentVariable("XSBIGDATA_S209_EVIDENCE"));

    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Incremental_ClosedRangeMatchesLegacyAndSourceAfterTakeover()
    {
        const string table = "s209_incremental";
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await source.CreateMirrorTableAsync(table);
        await using var mysql = await source.OpenAsync();
        await SampleData.InsertMirrorRowsAsync(mysql, table, Enumerable.Range(1, 100)
            .Select(i => new SampleData.MirrorRow(i, $"源|{i}", -i, (ulong)i, null)));
        await SampleData.InsertMirrorRowsAsync(mysql, table,
            SampleData.BadPageThenGoodRow().Select(row => row with { ReportTime = null }));
        var db = await CliCommandTests.PrepareAsync(shadow);
        await LegacyAsync(legacy, source, "run", table, "--mode", "incremental");
        var id = await QueueAsync(shadow, source, "run", table, "--mode", "incremental", "--key", "s209-incremental");
        var service = new RequestService(db, new ControlStore(db));
        var fault = Directory.CreateTempSubdirectory("xsb-s209-fault-");
        try
        {
            await using var first = StartWorker(shadow, source, "s209-incremental-a", batchSize: 3,
                faultPoint: "after-commit", faultDir: fault.FullName);
            await UntilAsync(() => Task.FromResult(File.Exists(Path.Combine(fault.FullName, "after-commit.ready"))),
                first.ReadLog);
            Assert.Single((await service.GetAsync(id))!.Batches);
            var killedAt = DateTimeOffset.UtcNow;
            var takeOver = Stopwatch.StartNew();
            first.Kill();
            await using var second = StartWorker(shadow, source, "s209-incremental-b", batchSize: 3);
            var done = await SuccessAsync(service, id);
            var killToTerminalMs = takeOver.Elapsed.TotalMilliseconds;
            Assert.Equal(["interrupted", "succeeded"], done.Attempts.Select(a => a.Status));
            Assert.Equal(104L, done.Batches.Sum(b => b.ScannedRows));
            Assert.Equal(101L, done.Batches.Sum(b => b.InsertedRows));
            Assert.Equal(3L, done.Batches.Sum(b => b.QuarantinedRows));
            Assert.Equal(104L, done.Batches.Max(b => b.CheckpointAfter));
            var queried = await CliCommandTests.CliAsync(shadow, source, "result", id.ToString("D"));
            Assert.True(queried.ExitCode == 0, queried.Error);
            Assert.Equal(id, JsonSerializer.Deserialize<RequestView>(queried.Output, ControlContract.Json)!.RequestId);

            await using var oldPg = await legacy.OpenAsync();
            await using var newPg = await shadow.OpenAsync();
            var segments = await CompareMirrorAsync(mysql, oldPg, newPg, table, 104, 25);
            const string badSql = """
                SELECT source_pk, lower(failed_column), reason
                FROM legacy_mirror.mirror_bad_rows WHERE source_table='s209_incremental'
                ORDER BY source_pk
                """;
            var oldBad = await TextRowsAsync(oldPg, badSql);
            var newBad = await TextRowsAsync(newPg, badSql);
            var sourceBad = await TextRowsAsync(mysql, """
                SELECT CAST(ID AS CHAR), 'flag' FROM s209_incremental
                WHERE ID <= 104 AND Flag > 9223372036854775807 ORDER BY ID
                """);
            Assert.Equal(sourceBad, newBad.Select(r => JsonSerializer.Serialize(JsonSerializer.Deserialize<string[]>(r)![..2])));
            Assert.Equal(oldBad, newBad);
            var oldWatermark = await SampleData.ScalarAsync(oldPg, """
                SELECT last_id FROM legacy_mirror.etl_sync_state WHERE job_key='mirror/s209_incremental'
                """);
            var newWatermark = await SampleData.ScalarAsync(newPg, """
                SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key='mirror/s209_incremental/default'
                """);
            Assert.Equal(104L, oldWatermark);
            Assert.Equal(oldWatermark, newWatermark);
            Evidence("incremental", new
            {
                sourceRows = 104, segments, quarantine = newBad, oldWatermark, newWatermark,
                killToTerminalMs,
                killToSecondAttemptMs = (done.Attempts[1].StartedAt - killedAt).TotalMilliseconds,
                request = Ledger(done),
            });
        }
        finally
        {
            foreach (var file in fault.EnumerateFiles()) { file.Delete(); }
            fault.Delete();
        }
    }

    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task FullSnapshot_BrowserThenSchedule_PublishesSameValuesAfterLockWait()
    {
        const string table = "s209_full";
        const string job = "mirror/" + table;
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await source.CreateMirrorTableAsync(table);
        await using var mysql = await source.OpenAsync();
        await SampleData.InsertMirrorRowsAsync(mysql, table,
            [new(1, "旧值", 1, 1, null), new(2, "删除", 2, 2, null)]);
        var db = await CliCommandTests.PrepareAsync(shadow);
        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition(job, "mirror", true, 3600, "full", table, null,
            NextDueAt: DateTimeOffset.UtcNow.AddHours(1)), "s209");
        var accounts = new ControlAccounts(db);
        const string password = "Disposable-fixture-2!09";
        var apiKey = Guid.NewGuid().ToString("N");
        await accounts.InitializeAsync("s209operator", "S2-09", password, CancellationToken.None);
        await LegacyAsync(legacy, source, "run", table, "--mode", "full");

        var keyDir = Directory.CreateTempSubdirectory("xsb-s209-web-");
        try
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var origin = $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";
            listener.Stop();
            var configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
            var webHost = Path.Combine(AppContext.BaseDirectory, "../../../../../src/XsBigData.Migrator.Web/bin",
                configuration, "net10.0", "XsBigData.Migrator.Web.dll");
            await using var web = WorkerProcessHarness.Start(Path.GetFullPath(webHost), "s209-web",
                new Dictionary<string, string>
                {
                    ["ConnectionStrings__Default"] = Scoped(shadow, "migrator_web"),
                    ["ASPNETCORE_URLS"] = origin,
                    ["Control__MigrateOnStart"] = "false",
                    ["Control__Web__KeyPath"] = keyDir.FullName,
                    ["Migrator__CookieSecure"] = "none",
                    ["Control__ApiKeys__0__Key"] = apiKey,
                    ["Control__ApiKeys__0__Role"] = "Operator",
                });
            using var http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false })
            {
                BaseAddress = new Uri(origin), Timeout = TimeSpan.FromSeconds(5),
            };
            await UntilAsync(async () =>
            {
                try { using var response = await http.GetAsync("/health/live"); return response.IsSuccessStatusCode; }
                catch (HttpRequestException) when (!web.HasExited) { return false; }
            }, web.ReadLog);
            var login = await http.GetStringAsync("/login");
            using var signedIn = await http.PostAsync("/auth/login", new FormUrlEncodedContent(new Dictionary<string, string>
            {
                ["username"] = "s209operator", ["password"] = password,
                ["__RequestVerificationToken"] = Hidden(login, "__RequestVerificationToken"),
            }));
            Assert.Equal(HttpStatusCode.Redirect, signedIn.StatusCode);
            var overview = await http.GetStringAsync("/");
            Assert.Contains("立即同步", overview);
            http.DefaultRequestHeaders.Add("X-Api-Key", apiKey);
            var submission = new SubmitRequest(job, RequestId.New().ToString("D"));
            using var submitted = await http.PostAsJsonAsync("/api/requests", submission);
            Assert.Equal(HttpStatusCode.Accepted, submitted.StatusCode);
            var accepted = await submitted.Content.ReadFromJsonAsync<RequestAccepted>();
            Assert.NotNull(accepted);

            using var duplicate = await http.PostAsJsonAsync("/api/requests", submission);
            Assert.Equal(HttpStatusCode.Accepted, duplicate.StatusCode);
            var replayed = await duplicate.Content.ReadFromJsonAsync<RequestAccepted>();
            Assert.NotNull(replayed);
            Assert.Equal(accepted.RequestId, replayed.RequestId);

            var webId = accepted.RequestId;
            var detail = $"/requests/{webId:D}";
            await using var worker = StartWorker(shadow, source, "s209-full");
            var service = new RequestService(db, store);
            var initial = await SuccessAsync(service, webId);
            Assert.Equal("web", initial.TriggerSource);
            Assert.Contains(webId.ToString("D"), await http.GetStringAsync(detail));
            await using var oldPg = await legacy.OpenAsync();
            await using var newPg = await shadow.OpenAsync();
            var initialSegments = await CompareMirrorAsync(mysql, oldPg, newPg, table, 3, 2);

            await ExecuteAsync(mysql, """
                START TRANSACTION;
                UPDATE s209_full SET Name='新值', Amount=-9.12 WHERE ID=1;
                DELETE FROM s209_full WHERE ID=2;
                INSERT INTO s209_full (ID,Name) VALUES (3,'新增');
                COMMIT;
                """);
            await LegacyAsync(legacy, source, "run", table, "--mode", "full");
            await using var locker = await shadow.OpenAsync();
            await using var held = await locker.BeginTransactionAsync();
            await ExecuteAsync(locker, "LOCK TABLE legacy_mirror.s209_full IN SHARE ROW EXCLUSIVE MODE");
            var publishTimer = Stopwatch.StartNew();
            await ExecuteAsync(newPg, "UPDATE control.schedule_pointer SET next_due_at=now()-interval '1 second'");
            await UntilAsync(async () => await SampleData.ScalarAsync(newPg, """
                SELECT count(*) FROM pg_locks
                WHERE relation='legacy_mirror.s209_full'::regclass AND NOT granted
                """) == 1, worker.ReadLog);
            var firstLockObservationMs = publishTimer.Elapsed.TotalMilliseconds;
            var visibleWhileLocked = await TextRowsAsync(newPg,
                "SELECT id::text,name FROM legacy_mirror.s209_full ORDER BY id");
            Assert.Equal(new[] { new[] { "1", "旧值" }, new[] { "2", "删除" } },
                visibleWhileLocked.Select(row => JsonSerializer.Deserialize<string[]>(row)!));
            // Give pg_locks a known observation window while an ordinary reader still sees the complete old version.
            await Task.Delay(300);
            var lockWaitObservedMs = publishTimer.Elapsed.TotalMilliseconds;
            await held.CommitAsync();
            var unlockedAt = publishTimer.Elapsed.TotalMilliseconds;
            await UntilAsync(async () => await SampleData.ScalarAsync(newPg, """
                SELECT count(*) FROM legacy_mirror.s209_full WHERE id=3 AND name='新增'
                """) == 1, worker.ReadLog);
            var visibleMs = publishTimer.Elapsed.TotalMilliseconds;
            var scheduledId = Guid.Parse(Assert.Single(await TextRowsAsync(newPg,
                "SELECT request_id::text FROM control.request WHERE trigger_source='schedule'")).Trim('[', ']', '"'));
            var scheduled = await SuccessAsync(service, scheduledId);
            Assert.Equal("schedule", scheduled.TriggerSource);
            var finalSegments = await CompareMirrorAsync(mysql, oldPg, newPg, table, 3, 2);
            Evidence("full-schedule", new
            {
                initialSegments, finalSegments, scheduleDueToVisibleMs = visibleMs,
                observedLockWaitMs = lockWaitObservedMs - firstLockObservationMs,
                releaseToReaderVisibleMs = visibleMs - unlockedAt,
                web = Ledger(initial), schedule = Ledger(scheduled),
            });
        }
        finally
        {
            keyDir.Delete(recursive: true);
        }
    }

    private static async Task LegacyAsync(PgTestDatabase pg, MySqlTestDatabase source, params string[] args)
    {
        var (exit, log) = await LegacyResultAsync(pg, source, args);
        Assert.True(exit == 0, log);
    }

    private static async Task<(int ExitCode, string Log)> LegacyResultAsync(
        PgTestDatabase pg, MySqlTestDatabase source, params string[] args)
    {
        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = pg.ConnectionString,
            ["ConnectionStrings__LegacyMySql"] = source.ConnectionString,
            ["Migrator__BatchSize"] = "3",
            ["Migrator__OtlpEndpoint"] = "",
            ["Migrator__JobsPath"] = Path.Combine(Path.GetDirectoryName(LegacyDll)!, "s209-empty-jobs.json"),
        };
        await using var legacy = WorkerProcessHarness.Start(LegacyDll, $"s209-legacy-{pg.DatabaseName}", env, ["--cli", .. args]);
        await legacy.WaitForExitAsync(Deadline);
        return (legacy.ExitCode, legacy.ReadLog());
    }

    private static WorkerProcessHarness StartWorker(PgTestDatabase pg, MySqlTestDatabase source, string instance,
        int batchSize = 500, string? faultPoint = null, string? faultDir = null, bool cdc = false,
        IReadOnlyDictionary<string, string>? settings = null)
    {
        var env = WorkerEndToEndTests.WorkerEnv(pg, source, instance, faultPoint, faultDir);
        env["ConnectionStrings__Default"] = Scoped(pg, "migrator_worker");
        env["Control__BatchSize"] = batchSize.ToString(System.Globalization.CultureInfo.InvariantCulture);
        env["Control__LegacyReadSlots"] = "1";
        env["Control__Cdc__ConnectionString"] = cdc ? source.ConnectionString : "";
        if (faultPoint is null)
        {
            env["Control__LeaseSeconds"] = "30";
        }
        if (settings is not null)
        {
            foreach (var (key, value) in settings) { env[key] = value; }
        }
        return WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), instance, env);
    }

    private static string Scoped(PgTestDatabase pg, string role) =>
        new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Options = $"-c role={role}" }.ConnectionString;

    private static async Task<Guid> QueueAsync(PgTestDatabase pg, MySqlTestDatabase source, params string[] args)
    {
        var cli = await CliCommandTests.CliAsync(pg, source, [.. args, "--no-wait", "--json"]);
        Assert.True(cli.ExitCode == 0, cli.Error);
        return JsonSerializer.Deserialize<RequestAccepted>(cli.Output, ControlContract.Json)!.RequestId;
    }

    private static async Task<RequestView> SuccessAsync(RequestService service, Guid id)
    {
        var view = await WorkerEndToEndTests.WaitTerminalAsync(service, id, Deadline);
        Assert.True(view.Status == "succeeded", $"{id}: {view.Status} {view.LastError}");
        return view;
    }

    private static async Task UntilAsync(Func<Task<bool>> ready, Func<string> describe)
    {
        var timer = Stopwatch.StartNew();
        while (timer.Elapsed < Deadline)
        {
            if (await ready()) { return; }
            await Task.Delay(50);
        }
        Assert.Fail(describe());
    }

    private static async Task ExecuteAsync(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed record MirrorValue(long Id, string? Name, decimal? Amount, long? Flag, DateTime? ReportTime);
    private sealed record Segment(long FromId, long ToId, int Count, string Sha256);

    private static async Task<List<MirrorValue>> MirrorRowsAsync(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await using var reader = await cmd.ExecuteReaderAsync();
        var rows = new List<MirrorValue>();
        while (await reader.ReadAsync())
        {
            rows.Add(new(reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetDecimal(2), reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Unspecified)));
        }
        return rows;
    }

    private static async Task<IReadOnlyList<Segment>> CompareMirrorAsync(DbConnection mysql, DbConnection legacy,
        DbConnection shadow, string table, int high, int segmentSize)
    {
        var source = await MirrorRowsAsync(mysql, $"""
            SELECT ID,Name,Amount,Flag,ReportTime FROM `{table}`
            WHERE ID BETWEEN 1 AND {high} AND (Flag IS NULL OR Flag <= 9223372036854775807) ORDER BY ID
            """);
        var pgSql = $"""SELECT id,name,amount,flag,reporttime FROM legacy_mirror."{table}" ORDER BY id""";
        var oldRows = await MirrorRowsAsync(legacy, pgSql);
        var newRows = await MirrorRowsAsync(shadow, pgSql);
        Assert.Equal(source.Select(r => r.Id), oldRows.Select(r => r.Id));
        Assert.Equal(source.Select(r => r.Id), newRows.Select(r => r.Id));
        Assert.Equal(source, oldRows);
        Assert.Equal(source, newRows);
        var segments = new List<Segment>();
        for (var from = 1; from <= high; from += segmentSize)
        {
            var to = Math.Min(high, from + segmentSize - 1);
            var values = source.Where(r => r.Id >= from && r.Id <= to).ToArray();
            var digest = Digest(values);
            Assert.Equal(digest, Digest(oldRows.Where(r => r.Id >= from && r.Id <= to)));
            Assert.Equal(digest, Digest(newRows.Where(r => r.Id >= from && r.Id <= to)));
            segments.Add(new(from, to, values.Length, digest));
        }
        return segments;
    }

    private static string Digest(IEnumerable<MirrorValue> rows) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(rows))));

    private static string HashRows(IReadOnlyList<string> rows) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', rows))));

    private static async Task<List<string>> TextRowsAsync(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await using var reader = await cmd.ExecuteReaderAsync();
        var rows = new List<string>();
        while (await reader.ReadAsync())
        {
            rows.Add(JsonSerializer.Serialize(Enumerable.Range(0, reader.FieldCount)
                .Select(i => reader.IsDBNull(i) ? null : reader.GetString(i))));
        }
        return rows;
    }

    private static string Hidden(string html, string name)
    {
        var field = Regex.Match(html, $"name=\"{Regex.Escape(name)}\"[^>]*value=\"([^\"]+)\"");
        Assert.True(field.Success, $"Missing form field: {name}");
        return WebUtility.HtmlDecode(field.Groups[1].Value);
    }

    private static object Ledger(RequestView request) => new
    {
        request.RequestId, request.JobKey, request.TriggerSource, request.Status, request.Attempts, request.Batches,
    };

    private static void Evidence(string name, object result) =>
        File.WriteAllText(Path.Combine(Environment.GetEnvironmentVariable("XSBIGDATA_S209_EVIDENCE")!, name + ".json"),
            JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true }));
}

[CollectionDefinition("S2-09 capacity and shadow", DisableParallelization = true)]
public sealed class Phase2ShadowAcceptanceCollection;
