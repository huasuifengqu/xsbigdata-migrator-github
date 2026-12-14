using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed class SensorMigrationTests
{
    private static readonly ActorContext Operator = new("sensor-test", ActorRole.Operator);
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(50);

    [Fact]
    public async Task MapSplitsSharedCodesByLegacyIdAndRepairsOnlyAutomaticLinks()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await using (var seed = mysql.CreateCommand())
        {
            seed.CommandText = """
                CREATE TABLE yw_d_sensor_tbl (ID bigint PRIMARY KEY, Code varchar(60));
                INSERT INTO yw_d_sensor_tbl VALUES (395,'A'),(396,'a'),(397,'A'),(398,'A');
                """;
            await seed.ExecuteNonQueryAsync();
        }

        var db = await CliCommandTests.PrepareAsync(pg);
        await using var conn = await pg.OpenAsync();
        await ExecuteAsync(conn, """
            INSERT INTO sensors (id, code, legacy_id) VALUES (1,'A',395),(2,'a-L396',396),(3,'B',397);
            INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id, sensor_id, source)
            VALUES (396,1,'auto'),(397,1,'manual'),(398,1,'auto');
            """);
        await using var worker = Start(pg, source, "map-split");
        await SubmitAsync(pg, db, "map", "split");
        var repeat = Assert.Single((await SubmitAsync(pg, db, "map", "repeat")).Batches);
        Assert.Equal(0L, repeat.InsertedRows + repeat.UpdatedRows);
        Assert.Equal("395:1:auto,396:2:auto,397:1:manual", await ScalarAsync<string>(conn, """
            SELECT string_agg(legacy_device_id || ':' || sensor_id || ':' || source, ',' ORDER BY legacy_device_id)
            FROM legacy_mirror.legacy_device_map
            """));
    }

    [Fact]
    public async Task MapIsIdempotentAndKeepsManualAndAmbiguousMappings()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await using (var seed = mysql.CreateCommand())
        {
            seed.CommandText = """
                CREATE TABLE yw_d_sensor_tbl (ID bigint PRIMARY KEY, Code varchar(60));
                INSERT INTO yw_d_sensor_tbl VALUES (9001,'  S-1 '),(9002,'s-1'),(9003,'s-1'),(9004,'mixed'),(9005,'miss');
                """;
            await seed.ExecuteNonQueryAsync();
        }

        var db = await CliCommandTests.PrepareAsync(pg);
        await using var conn = await pg.OpenAsync();
        await ExecuteAsync(conn, """
            INSERT INTO sensors (id, code) VALUES (1,'s-1'),(2,'manual'),(3,'Mixed'),(4,'MIXED');
            INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id, sensor_id, source, mapped_at)
            VALUES (9002,2,'manual',timestamp '2025-01-01');
            """);
        await using var worker = Start(pg, source, "sensor-map");
        var first = await SubmitAsync(pg, db, "map", "map-first");
        Assert.Equal(2L, Assert.Single(first.Batches).InsertedRows);
        var second = await SubmitAsync(pg, db, "map", "map-second");
        var repeated = Assert.Single(second.Batches);
        Assert.Equal(0L, repeated.InsertedRows);
        Assert.Equal(0L, repeated.UpdatedRows);
        Assert.Equal(3L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.legacy_device_map"));
        Assert.Equal(1L, await ScalarAsync<long>(conn, """
            SELECT count(*) FROM legacy_mirror.legacy_device_map
            WHERE legacy_device_id=9002 AND sensor_id=2 AND source='manual' AND mapped_at=timestamp '2025-01-01'
            """));
    }

    [Fact]
    public async Task HistoryBudgetSurvivesRollbackAndLostResponseAcrossBothSegments()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var front = await MySqlTestDatabase.CreateAsync();
        await using var archive = await MySqlTestDatabase.CreateAsync();
        var db = await CliCommandTests.PrepareAsync(pg);
        await front.CreateSensorTableAsync();
        const string archiveTable = "yw_c_sensordata_tbl_copy2";
        await archive.CreateSensorTableAsync(archiveTable);
        var first = new DateTime(2025, 7, 1);
        await using (var old = await front.OpenAsync())
        await using (var newer = await archive.OpenAsync())
        {
            await SampleData.InsertSensorRowsAsync(old, "yw_c_sensordata_tbl",
            [
                (1, 9001, "S-9001", first, "1"),
                (2, 9001, "S-9001", first, "2"),
                (3, 9001, "S-9001", first.AddDays(1), "bad"),
            ]);
            await SampleData.InsertSensorRowsAsync(newer, archiveTable,
            [
                (1, 9001, "S-9001", first, "1"),
                (2, 9001, "S-9001", first.AddDays(2), "3"),
                (3, 9001, "S-9001", first.AddDays(3), "4"),
            ]);
        }

        await pg.EnsureSensorPartitionAsync(first);
        await using var conn = await pg.OpenAsync();
        await SampleData.SeedSensorAsync(conn);
        await SampleData.SeedDeviceMapAsync(conn);
        var store = new ControlStore(db);
        var requests = new RequestService(db, store);
        var accepted = await QueueAsync(pg, "history", "history-limit", "--limit", "3");
        var faultDir = Directory.CreateTempSubdirectory("xsb-history-").FullName;
        try
        {
            await using (var before = Start(pg, archive, "history-before", front, "before-commit", faultDir))
            {
                await WaitForFaultAsync(before, faultDir, "before-commit");
                Assert.Equal(0L, await ScalarAsync<long>(conn, "SELECT count(*) FROM sensor_readings"));
                before.Kill();
            }

            await using (var after = Start(pg, archive, "history-after", front, "before-finalize", faultDir))
            {
                await WaitForFaultAsync(after, faultDir, "before-finalize");
                Assert.Equal(2L, await ScalarAsync<long>(conn, "SELECT count(*) FROM sensor_readings"));
                Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.quarantine_readings WHERE reason='bad-value'"));
                await store.EnsureJobAsync(new JobDefinition("$sensorReadings", "sensor-pipeline", true, 60,
                    "incremental", null, null, NextDueAt: DateTimeOffset.UtcNow.AddDays(1)), Operator.CallerId);
                var live = await requests.SubmitAsync(Operator, new SubmitRequest("$sensorReadings", "shared-resource"), TriggerSource.Cli);
                var competitor = new WorkerLease(db, store, new ControlOptions { ConnectionString = pg.ConnectionString });
                Assert.Null(await competitor.ClaimAsync());
                await requests.CancelAsync(Operator, live.RequestId);
                after.Kill();
            }

            await using var final = Start(pg, archive, "history-final", front);
            var completed = await AwaitAsync(db, accepted);
            Assert.Equal(["interrupted", "interrupted", "succeeded"], completed.Attempts.Select(attempt => attempt.Status));
            Assert.Equal(3L, completed.Batches.Sum(batch => batch.InsertedRows + batch.QuarantinedRows));
            Assert.Equal(5L, completed.Batches.Sum(batch => batch.ScannedRows));
            Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM legacy_mirror.sensor_conflict_evidence WHERE existing_value=1 AND incoming_value=2"));
            Assert.Equal(3L, await ScalarAsync<long>(conn, "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key='$history/front/default'"));
            Assert.Equal(2L, await ScalarAsync<long>(conn, "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key='$history/copy2/default'"));

            var next = await SubmitAsync(pg, db, "history", "history-continue", "--limit", "1");
            Assert.Equal(1L, next.Batches.Sum(batch => batch.InsertedRows + batch.QuarantinedRows));
            Assert.Equal(3L, await ScalarAsync<long>(conn, "SELECT count(*) FROM sensor_readings"));
        }
        finally
        {
            Directory.Delete(faultDir, recursive: true);
        }
    }

    [Fact]
    public async Task ReplayNeedsOnlyPostgresAndKeepsClaimedBadAndConflictingRowsAuditable()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var source = await MySqlTestDatabase.CreateAsync();
        var db = await CliCommandTests.PrepareAsync(pg);
        await pg.EnsureSensorPartitionAsync(new DateTime(2025, 7, 1));
        await using var conn = await pg.OpenAsync();
        await SampleData.SeedSensorAsync(conn);
        await SampleData.SeedDeviceMapAsync(conn);
        await ExecuteAsync(conn, """
            INSERT INTO legacy_mirror.quarantine_readings
              (legacy_table, legacy_id, device_id, report_time, report_value, reason, status, claimed_by)
            VALUES
              ('front',1,9001,'2025-07-01 00:00','10','unmapped-device','pending',NULL),
              ('front',2,9001,'2025-07-01 00:00','20','unmapped-device','pending',NULL),
              ('front',3,9001,'2025-07-01 00:00','1e999','unmapped-device','pending',NULL),
              ('front',4,9001,'2025-07-02 00:00','30','unmapped-device','claimed','operator'),
              ('front',5,9999,'2025-07-03 00:00','40','unmapped-device','pending',NULL),
              ('front',6,9001,NULL,'40','unmapped-device','pending',NULL);
            """);
        await using var worker = Start(pg, source, "sensor-replay", withoutMysql: true);
        var result = await SubmitAsync(pg, db, "replay-quarantine", "replay-first");
        Assert.Equal(1L, result.Batches.Sum(batch => batch.InsertedRows));
        Assert.Equal(3L, result.Batches.Sum(batch => batch.UpdatedRows));
        Assert.Equal(1L, await ScalarAsync<long>(conn, "SELECT count(*) FROM sensor_readings WHERE value=10"));
        Assert.Equal(1L, await ScalarAsync<long>(conn, """
            SELECT count(*) FROM legacy_mirror.sensor_conflict_evidence WHERE legacy_id=2 AND existing_value=10 AND incoming_value=20
            """));
        Assert.Equal("replayed:replayed:bad-value:claimed:pending:time-out-of-range", await ScalarAsync<string>(conn, """
            SELECT string_agg(CASE WHEN legacy_id IN (3,6) THEN reason ELSE status END, ':' ORDER BY legacy_id)
            FROM legacy_mirror.quarantine_readings
            """));
        var repeated = await SubmitAsync(pg, db, "replay-quarantine", "replay-second");
        Assert.Equal(0L, repeated.Batches.Sum(batch => batch.ScannedRows));
    }

    private static WorkerProcessHarness Start(PgTestDatabase pg, MySqlTestDatabase mysql, string name,
        MySqlTestDatabase? front = null, string? fault = null, string? folder = null, bool withoutMysql = false)
    {
        var env = WorkerEndToEndTests.WorkerEnv(pg, mysql, name, fault, folder);
        env["ConnectionStrings__Default"] =
            new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Options = "-c role=migrator_worker" }.ConnectionString;
        if (front is not null)
        {
            env["Control__LegacyHistoryFrontDatabase"] = front.DatabaseName;
        }
        if (withoutMysql)
        {
            env["Control__LegacyMySqlConnectionString"] = "";
        }

        return WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), name, env);
    }

    private static async Task<Guid> QueueAsync(PgTestDatabase pg, string verb, string key, params string[] options)
    {
        var result = await CliCommandTests.CliAsync(pg, null, [verb, "--key", key, "--no-wait", ..options]);
        Assert.True(result.ExitCode == 0, result.Error);
        var id = System.Text.RegularExpressions.Regex.Match(result.Error, @"[0-9a-f-]{36}").Value;
        return Guid.Parse(id);
    }

    private static async Task<RequestView> SubmitAsync(PgTestDatabase pg, ControlDatabase db, string verb,
        string key, params string[] options) => await AwaitAsync(db, await QueueAsync(pg, verb, key, options));

    private static async Task<RequestView> AwaitAsync(ControlDatabase db, Guid id)
    {
        var view = await WorkerEndToEndTests.WaitTerminalAsync(new RequestService(db, new ControlStore(db)), id, Timeout);
        Assert.True(view.Status == "succeeded", view.LastError);
        return view;
    }

    private static async Task WaitForFaultAsync(WorkerProcessHarness worker, string dir, string point)
    {
        using var stop = new CancellationTokenSource(Timeout);
        while (!File.Exists(Path.Combine(dir, point + ".ready")) && !worker.HasExited)
        {
            await Task.Delay(100, stop.Token);
        }
        Assert.False(worker.HasExited, worker.ReadLog());
    }

    private static async Task ExecuteAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }
}
