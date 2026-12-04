using System.Text.Json;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed class MirrorSnapshotTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(45);
    private const string CreateKeyed = """
        CREATE TABLE src (ID bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY,
            name varchar(30) NOT NULL, flag bigint unsigned NOT NULL, payload JSON) ENGINE=InnoDB
        """;

    [Fact]
    public async Task FullSnapshot_PreservesDependencies_AndRequiresNewEpochAfterSourceRebuild()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await my.OpenAsync();
        await MysqlAsync(mysql, CreateKeyed);
        await MysqlAsync(mysql, """
            INSERT INTO src VALUES (1,'new',5,'{"n":1.0}'), (2,'same',6,'{"n":1.00}'),
                (100001,'added',7,NULL), (200001,'bad',18446744073709551615,NULL)
            """);
        await using var conn = await pg.OpenAsync();
        await PgAsync(conn, """
            CREATE TABLE legacy_mirror.src (id bigint PRIMARY KEY, name varchar(30), flag bigint, payload jsonb);
            INSERT INTO legacy_mirror.src VALUES (1,'old',5,'{"n":1}'), (2,'same',6,'{"n":1}'), (3,'removed',8,NULL);
            CREATE TABLE legacy_mirror.child (id bigint REFERENCES legacy_mirror.src(id));
            INSERT INTO legacy_mirror.child VALUES (1);
            CREATE VIEW legacy_mirror.active_src AS SELECT * FROM legacy_mirror.src;
            CREATE INDEX src_name_idx ON legacy_mirror.src(name);
            GRANT SELECT ON legacy_mirror.src TO PUBLIC;
            """);
        var oid = await ScalarAsync<uint>(conn, "SELECT 'legacy_mirror.src'::regclass::oid");
        var db = await CliCommandTests.PrepareAsync(pg);
        var requests = new RequestService(db, new ControlStore(db));
        var env = WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-keyed", null, null);
        env["ConnectionStrings__Default"] = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
        {
            Options = "-c role=migrator_worker",
        }.ConnectionString;
        await using var worker = WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), "snapshot-keyed", env);

        var first = await RunAsync(pg, my, requests, "full", "first");
        Assert.Equal("succeeded", first.Status);
        var batch = Assert.Single(first.Batches);
        Assert.Equal(4, batch.ScannedRows);
        Assert.Equal(1, batch.InsertedRows);
        Assert.Equal(1, batch.UpdatedRows);
        Assert.Equal(1, batch.UnchangedRows);
        Assert.Equal(1, batch.QuarantinedRows);
        Assert.Equal("1:new,2:same,100001:added", await DataAsync(conn));
        Assert.Equal(oid, await ScalarAsync<uint>(conn, "SELECT 'legacy_mirror.src'::regclass::oid"));
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.child"));
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.mirror_snapshot_bad_row"));

        var cli = await CliCommandTests.CliAsync(pg, my, "snapshot-result", batch.BatchId.ToString("D"));
        Assert.Equal(0, cli.ExitCode);
        using var report = JsonDocument.Parse(cli.Output);
        var details = report.RootElement;
        Assert.Equal(1, details.GetProperty("deleted").GetInt32());
        var dependencies = details.GetProperty("targetDependencies");
        Assert.Contains("active_src", dependencies.GetProperty("views").GetRawText());
        Assert.Contains("child", dependencies.GetProperty("foreignKeys").GetRawText());
        Assert.Contains("src_name_idx", dependencies.GetProperty("indexes").GetRawText());
        Assert.Contains("=r/", dependencies.GetProperty("acl").GetRawText());
        Assert.All(details.GetProperty("segments").EnumerateArray(), segment => Assert.True(segment.GetProperty("matched").GetBoolean()));

        await MysqlAsync(mysql, "DROP TABLE src");
        await MysqlAsync(mysql, CreateKeyed);
        await MysqlAsync(mysql, "INSERT INTO src VALUES (1,'rebuilt',10,NULL)");
        var refused = await RunAsync(pg, my, requests, "full", "changed-generation");
        Assert.Equal("failed", refused.Status);
        Assert.Contains("源签名", refused.LastError);
        Assert.Empty(refused.Batches);
        Assert.Equal("1:new,2:same,100001:added", await DataAsync(conn));

        var approve = await CliCommandTests.CliAsync(pg, my, "select", "add", "src", "--mode", "full", "--new-source-epoch");
        Assert.Equal(0, approve.ExitCode);
        var rebuilt = await RunAsync(pg, my, requests, "full", "new-generation");
        Assert.Equal("succeeded", rebuilt.Status);
        Assert.Equal("1:rebuilt", await DataAsync(conn));
        Assert.Equal(2, await ScalarAsync<int>(conn, "SELECT max(source_epoch) FROM control.mirror_snapshot"));
    }

    [Fact]
    public async Task NoPrimaryKey_PreservesDuplicateMultiplicity_AndPublishesAnEmptySnapshot()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await my.OpenAsync();
        await MysqlAsync(mysql, """
            CREATE TABLE src (name varchar(30), note JSON) ENGINE=InnoDB;
            INSERT INTO src VALUES ('duplicate','{"n":1.0}'), ('duplicate','{"n":1.0}'), (NULL,NULL), ('old',NULL)
            """);
        var db = await CliCommandTests.PrepareAsync(pg);
        var requests = new RequestService(db, new ControlStore(db));
        await using var worker = WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), "snapshot-no-key",
            WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-no-key", null, null));
        await using var conn = await pg.OpenAsync();

        var first = await RunAsync(pg, my, requests, "full", "first");
        Assert.Equal("succeeded", first.Status);
        Assert.Equal(4, Assert.Single(first.Batches).InsertedRows);
        Assert.Equal(2L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.src WHERE name = 'duplicate'"));
        await MysqlAsync(mysql, "DELETE FROM src WHERE name = 'duplicate' LIMIT 1");
        await MysqlAsync(mysql, "DELETE FROM src WHERE name = 'old'");
        await MysqlAsync(mysql, "INSERT INTO src VALUES ('new',NULL)");
        var changed = await RunAsync(pg, my, requests, "full", "changed");
        Assert.Equal("succeeded", changed.Status);
        Assert.Equal(1, Assert.Single(changed.Batches).InsertedRows);
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.src WHERE name = 'duplicate'"));

        await MysqlAsync(mysql, "DELETE FROM src");
        var empty = await RunAsync(pg, my, requests, "full", "empty");
        Assert.Equal("succeeded", empty.Status);
        Assert.Equal(0, Assert.Single(empty.Batches).ScannedRows);
        Assert.Equal(0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.src"));
        Assert.Equal(0L, await ScalarAsync<long>(conn, """
            SELECT count(*) FROM control.mirror_snapshot_segment WHERE source_digest <> after_digest
            """));
    }

    [Fact]
    public async Task Reconcile_FillsOnlyRequestedMissingKeys_BeyondOverlap_AndRecordsResidualDrift()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await my.OpenAsync();
        await MysqlAsync(mysql, CreateKeyed);
        await MysqlAsync(mysql, "INSERT INTO src VALUES (1,'initial',1,NULL),(200001,'original',1,NULL),(300001,'latest',1,NULL)");
        var db = await CliCommandTests.PrepareAsync(pg);
        var requests = new RequestService(db, new ControlStore(db));
        await using var worker = WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), "snapshot-reconcile",
            WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-reconcile", null, null));
        await using var conn = await pg.OpenAsync();

        Assert.Equal("succeeded", (await RunAsync(pg, my, requests, "incremental", "inc")).Status);
        await MysqlAsync(mysql, "INSERT INTO src VALUES (2,'late',1,NULL),(100001,'later',1,NULL)");
        await MysqlAsync(mysql, "UPDATE src SET name='upstream-changed' WHERE ID=200001");
        Assert.Equal("succeeded", (await RunAsync(pg, my, requests, "incremental", "inc-again")).Status);
        Assert.Equal("1:initial,200001:original,300001:latest", await DataAsync(conn));

        var first = await RunAsync(pg, my, requests, "reconcile", "first-range", "--from-id", "1", "--to-id", "99999");
        Assert.Equal("succeeded", first.Status);
        Assert.Equal(1, Assert.Single(first.Batches).InsertedRows);
        Assert.Equal("1:initial,2:late,200001:original,300001:latest", await DataAsync(conn));
        var second = await RunAsync(pg, my, requests, "reconcile", "second-range", "--from-id", "100000", "--to-id", "299999");
        Assert.Equal("succeeded", second.Status);
        Assert.Equal(1, Assert.Single(second.Batches).InsertedRows);
        Assert.Equal("1:initial,2:late,100001:later,200001:original,300001:latest", await DataAsync(conn));
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.mirror_snapshot_segment WHERE source_digest <> after_digest"));
        Assert.Equal(300001L, await ScalarAsync<long>(conn, """
            SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key = 'mirror/src/default'
            """));
    }

    [Fact]
    public async Task SourceWritesDuringLoad_AppearInTheNextSnapshotOnly()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await my.OpenAsync();
        await MysqlAsync(mysql, CreateKeyed);
        await MysqlAsync(mysql, "INSERT INTO src VALUES (1,'first',1,NULL),(2,'second',1,NULL),(3,'third',1,NULL)");
        var db = await CliCommandTests.PrepareAsync(pg);
        var requests = new RequestService(db, new ControlStore(db));
        var accepted = await SubmitAsync(pg, my, "full", "consistent-before");
        using var faults = new TemporaryFaultDirectory();
        var env = WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-source-writes", "snapshot-load", faults.Path);
        await using var worker = WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), "snapshot-source-writes", env);
        await faults.WaitAsync("snapshot-load", worker);

        await MysqlAsync(mysql, "UPDATE src SET name='changed' WHERE ID=3");
        await MysqlAsync(mysql, "INSERT INTO src VALUES (4,'added',1,NULL)");
        await File.WriteAllTextAsync(System.IO.Path.Combine(faults.Path, "snapshot-load.go"), "");
        var first = await WorkerEndToEndTests.WaitTerminalAsync(requests, accepted.RequestId, Timeout);
        Assert.True(first.Status == "succeeded", first.LastError);
        await using var conn = await pg.OpenAsync();
        Assert.Equal("1:first,2:second,3:third", await DataAsync(conn));

        var second = await RunAsync(pg, my, requests, "full", "consistent-after");
        Assert.Equal(1, Assert.Single(second.Batches).UpdatedRows);
        Assert.Equal(1, Assert.Single(second.Batches).InsertedRows);
        Assert.Equal("1:first,2:second,3:changed,4:added", await DataAsync(conn));
    }

    [Theory]
    [InlineData("snapshot-load")]
    [InlineData("before-commit")]
    [InlineData("after-commit")]
    public async Task Snapshot_InterruptedAtFaultPoint_RecoversOnePublicationAndPrivateEvidence(string point)
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await my.OpenAsync();
        await MysqlAsync(mysql, CreateKeyed);
        await MysqlAsync(mysql, "INSERT INTO src VALUES (1,'old',1,NULL)");
        var db = await CliCommandTests.PrepareAsync(pg);
        var requests = new RequestService(db, new ControlStore(db));
        var workerPath = WorkerEndToEndTests.LocateWorker();

        await using (var seed = WorkerProcessHarness.Start(workerPath, "snapshot-seed",
            WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-seed", null, null)))
        {
            Assert.Equal("succeeded", (await RunAsync(pg, my, requests, "full", "published")).Status);
        }

        await MysqlAsync(mysql, "UPDATE src SET name='new'");
        await MysqlAsync(mysql, "INSERT INTO src VALUES (2,'bad',18446744073709551615,NULL),(3,'newer',2,NULL)");
        var accepted = await SubmitAsync(pg, my, "full", "recover");
        using var faults = new TemporaryFaultDirectory();
        var env = WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-first", point, faults.Path);
        await using var first = WorkerProcessHarness.Start(workerPath, "snapshot-first", env);
        await faults.WaitAsync(point, first);

        await using var conn = await pg.OpenAsync();
        var committed = point == "after-commit";
        Assert.Equal(committed ? "1:new,3:newer" : "1:old", await DataAsync(conn));
        Assert.Equal(committed ? 1L : 0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.mirror_bad_rows"));
        Assert.Equal(committed ? 2L : 1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.mirror_snapshot"));
        first.Kill();

        // 发布成功后断连，即使源已变化也应通过批次账本收敛，不应创建另一版快照。
        if (committed)
        {
            await MysqlAsync(mysql, "UPDATE src SET name='must-not-reread' WHERE ID=1");
        }

        await using var second = WorkerProcessHarness.Start(workerPath, "snapshot-next",
            WorkerEndToEndTests.WorkerEnv(pg, my, "snapshot-next", null, null));
        var view = await WorkerEndToEndTests.WaitTerminalAsync(requests, accepted.RequestId, Timeout);
        Assert.Equal("succeeded", view.Status);
        Assert.Equal(new[] { "interrupted", "succeeded" }, view.Attempts.Select(attempt => attempt.Status));
        Assert.Single(view.Batches);
        Assert.Equal("1:new,3:newer", await DataAsync(conn));
        Assert.Equal(2L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.mirror_snapshot"));
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM control.mirror_snapshot_bad_row"));
        Assert.Equal(0L, await ScalarAsync<long>(conn, """
            SELECT count(*) FROM pg_tables WHERE schemaname LIKE 'pg_temp_%' AND tablename = 'mirror_snapshot_rows'
            """));
    }

    private static async Task<RequestAccepted> SubmitAsync(PgTestDatabase pg, MySqlTestDatabase my, string mode, string key, params string[] options)
    {
        var cli = await CliCommandTests.CliAsync(pg, my, ["run", "src", "--mode", mode, "--key", key, "--no-wait", "--json", ..options]);
        Assert.True(cli.ExitCode == 0, cli.Error);
        return JsonSerializer.Deserialize<RequestAccepted>(cli.Output, ControlContract.Json)!;
    }

    private static async Task<RequestView> RunAsync(PgTestDatabase pg, MySqlTestDatabase my, RequestService requests,
        string mode, string key, params string[] options)
    {
        var accepted = await SubmitAsync(pg, my, mode, key, options);
        var view = await WorkerEndToEndTests.WaitTerminalAsync(requests, accepted.RequestId, Timeout);
        if (key != "changed-generation")
        {
            Assert.True(view.Status == "succeeded", view.LastError);
        }

        return view;
    }

    private static Task<string> DataAsync(NpgsqlConnection conn) => ScalarAsync<string>(conn,
        "SELECT string_agg(id || ':' || name, ',' ORDER BY id) FROM legacy_mirror.src");

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task PgAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task MysqlAsync(MySqlConnection conn, string sql)
    {
        await using var cmd = new MySqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed class TemporaryFaultDirectory : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory("xsb-snapshot-").FullName;

        public async Task WaitAsync(string point, WorkerProcessHarness worker)
        {
            using var timeout = new CancellationTokenSource(Timeout);
            try
            {
                while (!File.Exists(System.IO.Path.Combine(Path, point + ".ready")) && !worker.HasExited)
                {
                    await Task.Delay(100, timeout.Token);
                }

                Assert.False(worker.HasExited, worker.ReadLog());
            }
            catch (OperationCanceledException)
            {
                throw new TimeoutException(worker.ReadLog());
            }
        }

        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
