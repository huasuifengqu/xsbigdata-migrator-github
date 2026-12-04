using System.Text.Json;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

[CollectionDefinition("MySQL 5.7 binlog", DisableParallelization = true)]
public sealed class MySqlBinlogCollection;

[Collection("MySQL 5.7 binlog")]
public sealed class MirrorCdcTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(45);

    [Fact]
    public async Task AnchorAllowsConcurrentWrite_AndAppliesTheTwoTablesInOneSourceTransaction()
    {
        await using var fixture = await Fixture.OpenAsync();
        await fixture.SeedAsync();
        var accepted = await fixture.SubmitAsync("initial");
        using var fault = new FaultDirectory("snapshot-load");
        await using var worker = fixture.Worker("cdc-anchor", fault);
        await fault.WaitAsync(worker);
        Assert.Equal(0L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit"));
        await fixture.UpdateAsync("""
            START TRANSACTION;
            UPDATE cdc_a SET v='after' WHERE id=1;
            DELETE FROM cdc_a WHERE id=2;
            INSERT INTO cdc_b VALUES (2,'new');
            UPDATE cdc_b SET v='changed' WHERE id=1;
            COMMIT;
            """);
        fault.Release();
        var view = await fixture.TerminalAsync(accepted, worker);
        Assert.True(view.Status == "succeeded", view.LastError);
        Assert.Equal("1:after", await fixture.TableAsync("cdc_a"));
        Assert.Equal("1:changed,2:new", await fixture.TableAsync("cdc_b"));
        Assert.Equal(1L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='baseline'"));
        Assert.Equal(1L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='transaction' AND jsonb_array_length(table_results)=2"));
        Assert.Equal(1L, await fixture.Pg<long>("SELECT (counts->>'deleted')::bigint FROM control.mirror_cdc_commit WHERE operation='transaction'"));
        Assert.Equal(0L, await fixture.Pg<long>("SELECT remaining_bytes FROM control.mirror_cdc_state"));
    }

    [Fact]
    public async Task TransactionCommitLossAfterRotation_RecoversAtTheSamePositionExactlyOnce()
    {
        await using var fixture = await Fixture.OpenAsync();
        await fixture.SeedAsync();
        await fixture.RunAsync("initial");
        await fixture.UpdateAsync("FLUSH BINARY LOGS");
        await fixture.UpdateAsync("""
            START TRANSACTION;
            UPDATE cdc_a SET v='rotated' WHERE id=1;
            DELETE FROM cdc_b WHERE id=1;
            COMMIT;
            """);
        var accepted = await fixture.SubmitAsync("rotate");
        using var fault = new FaultDirectory("after-commit");
        await using var first = fixture.Worker("cdc-commit-lost", fault);
        await fault.WaitAsync(first);
        Assert.Equal("1:rotated,2:drop", await fixture.TableAsync("cdc_a"));
        Assert.Equal("", await fixture.TableAsync("cdc_b"));
        first.Kill();
        var cursor = await fixture.Pg<string>("SELECT log_file || ':' || log_position FROM control.mirror_cdc_state");
        await using var next = fixture.Worker("cdc-recover");
        var view = await fixture.TerminalAsync(accepted, next);
        Assert.True(view.Status == "succeeded", view.LastError);
        Assert.Equal(new[] { "interrupted", "succeeded" }, view.Attempts.Select(attempt => attempt.Status));
        Assert.Equal(cursor, await fixture.Pg<string>("SELECT log_file || ':' || log_position FROM control.mirror_cdc_state"));
        Assert.Equal(1L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='transaction'"));
    }

    [Fact]
    public async Task TransactionsOutsideTheGroup_AdvanceInOneBoundaryWithoutPublishing()
    {
        await using var fixture = await Fixture.OpenAsync();
        await fixture.SeedAsync();
        await fixture.RunAsync("initial");
        var before = await fixture.Pg<long>("SELECT log_position FROM control.mirror_cdc_state");
        await fixture.UpdateAsync("UPDATE cdc_other SET v='one'; UPDATE cdc_other SET v='two'");

        var result = await fixture.RunAsync("skip-unrelated");
        Assert.True(result.Status == "succeeded", result.LastError);
        Assert.Equal("1:before,2:drop", await fixture.TableAsync("cdc_a"));
        Assert.Equal("1:old", await fixture.TableAsync("cdc_b"));
        Assert.Equal(0L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='transaction'"));
        Assert.Equal(1L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='boundary'"));
        Assert.True(await fixture.Pg<long>("SELECT log_position FROM control.mirror_cdc_state") > before);
        Assert.Equal(0L, await fixture.Pg<long>("SELECT remaining_bytes FROM control.mirror_cdc_state"));
    }

    [Theory]
    [InlineData("gap")]
    [InlineData("source")]
    [InlineData("ddl")]
    [InlineData("drop")]
    [InlineData("minimal")]
    public async Task UnsafeSource_PausesWithoutPublishingOrAdvancing(string reason)
    {
        await using var fixture = await Fixture.OpenAsync();
        await fixture.SeedAsync();
        await fixture.RunAsync("initial");
        switch (reason)
        {
            case "gap":
                await fixture.UpdatePgAsync("UPDATE control.mirror_cdc_state SET log_file='mysql-bin.999999'");
                break;
            case "source":
                await fixture.UpdatePgAsync("UPDATE control.mirror_cdc_state SET source_uuid='different-fixture-uuid'");
                break;
            case "ddl":
                await fixture.UpdateAsync("ALTER TABLE cdc_a ADD COLUMN extra int");
                break;
            case "drop":
                await fixture.UpdateAsync("DROP TABLE cdc_a");
                break;
            case "minimal":
                await fixture.UpdateAsync("UPDATE cdc_other SET v='unrelated'; SET SESSION binlog_row_image='MINIMAL'; UPDATE cdc_a SET v='minimal' WHERE id=1");
                break;
        }

        if (reason is "gap" or "source")
        {
            await fixture.UpdateAsync("UPDATE cdc_a SET v='not-published' WHERE id=1");
        }

        var before = await fixture.Pg<string>("SELECT log_file || ':' || log_position FROM control.mirror_cdc_state");
        var failed = await fixture.RunAsync("pause");
        Assert.Equal("failed", failed.Status);
        Assert.Contains(reason switch
        {
            "gap" => "断档",
            "source" => "UUID",
            "ddl" or "drop" => "结构",
            _ => "完整镜像",
        }, failed.LastError);
        Assert.Equal("paused", await fixture.Pg<string>("SELECT policy FROM control.mirror_cdc_state"));
        Assert.Equal(before, await fixture.Pg<string>("SELECT log_file || ':' || log_position FROM control.mirror_cdc_state"));
        Assert.True(await fixture.Pg<bool>("SELECT remaining_bytes IS NULL FROM control.mirror_cdc_state"));
        Assert.Equal("1:before,2:drop", await fixture.TableAsync("cdc_a"));
        Assert.Equal(0L, await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='transaction'"));
    }

    [Fact]
    public async Task MissingReplicationConnection_UsesPeriodicSnapshotAndReportsTheReason()
    {
        await using var fixture = await Fixture.OpenAsync();
        await fixture.SeedAsync();
        var accepted = await fixture.SubmitAsync("fallback", "--every", "1h");
        await using var worker = fixture.Worker("cdc-fallback", enableCdc: false);
        var first = await fixture.TerminalAsync(accepted, worker);
        Assert.True(first.Status == "succeeded", first.LastError);

        await fixture.UpdateAsync("DELETE FROM cdc_a WHERE id=2; UPDATE cdc_b SET v='fallback' WHERE id=1");
        await fixture.UpdatePgAsync("UPDATE control.schedule_pointer SET next_due_at = now() - interval '1 second'");
        using var stop = new CancellationTokenSource(Timeout);
        while (await fixture.Pg<long>("SELECT count(*) FROM control.mirror_cdc_commit WHERE operation='snapshot-fallback'") < 2)
        {
            await Task.Delay(100, stop.Token);
        }

        var status = await CliCommandTests.CliAsync(fixture.PgDb, fixture.MyDb, "cdc-status");
        Assert.Equal(0, status.ExitCode);
        using var json = JsonDocument.Parse(status.Output);
        var state = Assert.Single(json.RootElement.EnumerateArray());
        Assert.Equal("snapshot-fallback", state.GetProperty("policy").GetString());
        Assert.Contains("未配置", state.GetProperty("reason").GetString());
        Assert.Equal(JsonValueKind.Null, state.GetProperty("position").ValueKind);
        Assert.Equal("1:before", await fixture.TableAsync("cdc_a"));
        Assert.Equal("1:fallback", await fixture.TableAsync("cdc_b"));
    }

    private sealed class Fixture : IAsyncDisposable
    {
        public PgTestDatabase PgDb { get; }
        public MySqlTestDatabase MyDb { get; }
        private readonly ControlDatabase control;
        private readonly MySqlConnection mysql;
        private readonly NpgsqlConnection pg;

        private Fixture(PgTestDatabase postgres, MySqlTestDatabase legacy, ControlDatabase db,
            MySqlConnection source, NpgsqlConnection target)
        {
            PgDb = postgres;
            MyDb = legacy;
            control = db;
            mysql = source;
            pg = target;
        }

        public static async Task<Fixture> OpenAsync()
        {
            var pg = await PgTestDatabase.CreateAsync();
            var my = await MySqlTestDatabase.CreateAsync();
            var db = await CliCommandTests.PrepareAsync(pg);
            return new Fixture(pg, my, db, await my.OpenAsync(), await pg.OpenAsync());
        }

        public Task SeedAsync() => UpdateAsync("""
            CREATE TABLE cdc_a (id int NOT NULL PRIMARY KEY, v varchar(30) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            CREATE TABLE cdc_b LIKE cdc_a;
            CREATE TABLE cdc_other LIKE cdc_a;
            INSERT INTO cdc_a VALUES (1,'before'),(2,'drop');
            INSERT INTO cdc_b VALUES (1,'old');
            INSERT INTO cdc_other VALUES (1,'ignored');
            """);

        public WorkerProcessHarness Worker(string name, FaultDirectory? fault = null, bool enableCdc = true)
        {
            var env = WorkerEndToEndTests.WorkerEnv(PgDb, MyDb, name, fault?.Point, fault?.Path);
            env["Control__Cdc__ConnectionString"] = enableCdc ? MyDb.ConnectionString : "";
            return WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), name, env);
        }

        public async Task<RequestAccepted> SubmitAsync(string key, params string[] options)
        {
            var cli = await CliCommandTests.CliAsync(PgDb, MyDb, ["cdc", "cdc_a", "cdc_b", "--key", key, "--no-wait", ..options]);
            Assert.True(cli.ExitCode == 0, cli.Error);
            return JsonSerializer.Deserialize<RequestAccepted>(cli.Output, ControlContract.Json)!;
        }

        public async Task<RequestView> RunAsync(string key)
        {
            var accepted = await SubmitAsync(key);
            await using var worker = Worker(key);
            return await TerminalAsync(accepted, worker);
        }

        public async Task<RequestView> TerminalAsync(RequestAccepted accepted, WorkerProcessHarness worker)
        {
            try
            {
                return await WorkerEndToEndTests.WaitTerminalAsync(new RequestService(control, new ControlStore(control)),
                    accepted.RequestId, Timeout);
            }
            catch (TimeoutException ex)
            {
                throw new TimeoutException(worker.ReadLog(), ex);
            }
        }

        public async Task UpdateAsync(string sql)
        {
            await using var cmd = new MySqlCommand(sql, mysql);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task UpdatePgAsync(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql, pg);
            await cmd.ExecuteNonQueryAsync();
        }

        public async Task<T> Pg<T>(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql, pg);
            return (T)(await cmd.ExecuteScalarAsync())!;
        }

        public Task<string> TableAsync(string name) => Pg<string>(
            $"SELECT COALESCE(string_agg(id || ':' || v, ',' ORDER BY id),'') FROM legacy_mirror.{name}");

        public async ValueTask DisposeAsync()
        {
            await pg.DisposeAsync();
            await mysql.DisposeAsync();
            await MyDb.DisposeAsync();
            await PgDb.DisposeAsync();
        }
    }

    private sealed class FaultDirectory(string point) : IDisposable
    {
        public string Point { get; } = point;
        public string Path { get; } = Directory.CreateTempSubdirectory("xsb-cdc-").FullName;

        public async Task WaitAsync(WorkerProcessHarness worker)
        {
            using var stop = new CancellationTokenSource(Timeout);
            try
            {
                while (!File.Exists(System.IO.Path.Combine(Path, Point + ".ready")) && !worker.HasExited)
                {
                    await Task.Delay(100, stop.Token);
                }
                Assert.False(worker.HasExited, worker.ReadLog());
            }
            catch (OperationCanceledException ex)
            {
                throw new TimeoutException(worker.ReadLog(), ex);
            }
        }

        public void Release() => File.WriteAllText(System.IO.Path.Combine(Path, Point + ".go"), "");
        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
