using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class Phase2ShadowAcceptanceTests
{
    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Cdc_FrozenPositionMatchesLegacyFullAndSourceAfterWorkerLoss()
    {
        const string a = "s209_cdc_a";
        const string b = "s209_cdc_b";
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await ExecuteAsync(mysql, """
            CREATE TABLE s209_cdc_a (id int PRIMARY KEY, name varchar(64)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            CREATE TABLE s209_cdc_b LIKE s209_cdc_a;
            INSERT INTO s209_cdc_a VALUES (1,'before'),(2,'remove');
            INSERT INTO s209_cdc_b VALUES (1,'before');
            """);
        var db = await CliCommandTests.PrepareAsync(shadow);
        var service = new RequestService(db, new ControlStore(db));
        var initialId = await QueueAsync(shadow, source, "cdc", a, b, "--key", "s209-cdc-initial");
        await using (var initialWorker = StartWorker(shadow, source, "s209-cdc-initial", cdc: true))
        {
            await SuccessAsync(service, initialId);
        }

        await ExecuteAsync(mysql, """
            START TRANSACTION;
            UPDATE s209_cdc_a SET Name='updated' WHERE ID=1;
            DELETE FROM s209_cdc_a WHERE ID=2;
            INSERT INTO s209_cdc_b (ID,Name) VALUES (2,'inserted');
            COMMIT;
            """);
        await using var masterStatus = mysql.CreateCommand();
        masterStatus.CommandText = "SHOW MASTER STATUS";
        string position;
        await using (var reader = await masterStatus.ExecuteReaderAsync())
        {
            Assert.True(await reader.ReadAsync());
            position = $"{reader.GetString(0)}:{reader.GetInt64(1)}";
        }
        var updateId = await QueueAsync(shadow, source, "cdc", a, b, "--key", "s209-cdc-update");
        var fault = Directory.CreateTempSubdirectory("xsb-s209-cdc-");
        try
        {
            await using var first = StartWorker(shadow, source, "s209-cdc-old-worker",
                faultPoint: "after-commit", faultDir: fault.FullName, cdc: true);
            await UntilAsync(() => Task.FromResult(File.Exists(Path.Combine(fault.FullName, "after-commit.ready"))),
                first.ReadLog);
            first.Kill();
            await using var second = StartWorker(shadow, source, "s209-cdc-new-worker", cdc: true);
            var update = await SuccessAsync(service, updateId);
            Assert.Equal(["interrupted", "succeeded"], update.Attempts.Select(x => x.Status));
            await using var newPg = await shadow.OpenAsync();
            var committed = Assert.Single(await TextRowsAsync(newPg,
                "SELECT log_file || ':' || log_position FROM control.mirror_cdc_state"));
            Assert.Equal(position, Assert.Single(System.Text.Json.JsonSerializer.Deserialize<string[]>(committed)!));
            Assert.Equal(1L, await SampleData.ScalarAsync(newPg, """
                SELECT count(*) FROM control.mirror_cdc_commit
                WHERE operation='transaction' AND jsonb_array_length(table_results)=2
                """));
            await LegacyAsync(legacy, source, "run", a, b, "--mode", "full");
            await using var oldPg = await legacy.OpenAsync();
            var comparison = new Dictionary<string, object>();
            foreach (var table in new[] { a, b })
            {
                var expected = await TextRowsAsync(mysql, $"SELECT CAST(id AS CHAR),name FROM {table} ORDER BY id");
                var targetSql = $"SELECT id::text,name FROM legacy_mirror.{table} ORDER BY id";
                Assert.Equal(expected, await TextRowsAsync(oldPg, targetSql));
                Assert.Equal(expected, await TextRowsAsync(newPg, targetSql));
                comparison[table] = new { rows = expected, sha256 = HashRows(expected) };
            }
            Evidence("cdc", new { position, comparison, request = Ledger(update) });
        }
        finally
        {
            foreach (var file in fault.EnumerateFiles()) { file.Delete(); }
            fault.Delete();
        }
    }

    [Theory(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    [InlineData("incremental")]
    [InlineData("full")]
    public async Task DatedMirror_OldCliRejectsValidTimestamp_ShadowMatchesSource(string mode)
    {
        const string table = "s209_dated";
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await source.CreateMirrorTableAsync(table);
        await using var mysql = await source.OpenAsync();
        await SampleData.InsertMirrorRowsAsync(mysql, table, [new(1, "有效日期", 1.21m, 1, SeedTime)]);
        var db = await CliCommandTests.PrepareAsync(shadow);
        var prior = await LegacyResultAsync(legacy, source, "run", table, "--mode", mode);
        Assert.Equal(1, prior.ExitCode);
        Assert.Contains("Writing values of 'MySqlConnector.MySqlDateTime'", prior.Log, StringComparison.Ordinal);
        var id = await QueueAsync(shadow, source, "run", table, "--mode", mode, "--key", "s209-dates");
        await using var worker = StartWorker(shadow, source, "s209-dated-" + mode);
        var successful = await SuccessAsync(new RequestService(db, new ControlStore(db)), id);
        await using var newPg = await shadow.OpenAsync();
        var expected = await MirrorRowsAsync(mysql, "SELECT ID,Name,Amount,Flag,ReportTime FROM s209_dated");
        var observed = await MirrorRowsAsync(newPg, "SELECT id,name,amount,flag,reporttime FROM legacy_mirror.s209_dated");
        Assert.Equal(expected, observed);
        Assert.Equal(SeedTime, Assert.Single(observed).ReportTime);
        Evidence("dated-" + mode, new { legacyExit = prior.ExitCode, legacyError = "MySqlDateTime -> Npgsql Timestamp",
            fixtureSource = expected, shadow = observed, request = Ledger(successful) });
    }
}
