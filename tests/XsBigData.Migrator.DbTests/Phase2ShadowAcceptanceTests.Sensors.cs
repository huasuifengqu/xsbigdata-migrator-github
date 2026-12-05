using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class Phase2ShadowAcceptanceTests
{
    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Sensors_MapLiveHistoryAndReplayMatchFrozenInputsAfterRetry()
    {
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await using var oldPg = await legacy.OpenAsync();
        await using var newPg = await shadow.OpenAsync();
        var db = await CliCommandTests.PrepareAsync(shadow);
        var service = new RequestService(db, new ControlStore(db));
        var created = new List<string>();
        try
        {
            // The pinned legacy pipeline uses these fixed schemas. Use only schemas created by this case.
            foreach (var database in new[] { "kyzhty_new", "kyzhty" })
            {
                await ExecuteAsync(mysql, $"CREATE DATABASE {database} CHARACTER SET utf8mb4");
                created.Add(database);
            }
            await ExecuteAsync(mysql, """
                CREATE TABLE kyzhty_new.yw_d_sensor_tbl (ID bigint PRIMARY KEY, Code varchar(60));
                INSERT INTO kyzhty_new.yw_d_sensor_tbl VALUES (9001,' S-9001 '),(9002,'unmapped');
                CREATE TABLE kyzhty_new.yw_c_sensordata_tbl
                   (ID bigint PRIMARY KEY, Device_ID bigint, Device_Code text, ReportTime datetime, ReportValue text);
                CREATE TABLE kyzhty.yw_c_sensordata_tbl LIKE kyzhty_new.yw_c_sensordata_tbl;
                CREATE TABLE kyzhty_new.yw_c_sensordata_tbl_copy2 LIKE kyzhty_new.yw_c_sensordata_tbl;
                INSERT INTO kyzhty_new.yw_c_sensordata_tbl VALUES
                    (1,9001,'S-9001','2026-12-01 08:00:00','12.5'),
                    (2,9002,'unmapped','2026-12-01 08:01:00','14.5');
                INSERT INTO kyzhty.yw_c_sensordata_tbl VALUES (1,9001,'S-9001','2025-07-01 08:00:00','1.5');
                INSERT INTO kyzhty_new.yw_c_sensordata_tbl_copy2 VALUES (1,9001,'S-9001','2025-07-02 08:00:00','2.5');
                """);
            foreach (var target in new[] { legacy, shadow })
            {
                await target.EnsureSensorPartitionAsync(new DateTime(2025, 7, 1));
            }
            await SampleData.SeedSensorAsync(oldPg);
            await SampleData.SeedSensorAsync(newPg);
            var settings = new Dictionary<string, string>
            {
                ["Control__LegacySensorDatabase"] = "kyzhty_new",
                ["Control__LegacyHistoryFrontDatabase"] = "kyzhty",
            };

            await LegacyAsync(legacy, source, "map");
            var mapped = await RecoverCommittedAsync(shadow, source, service, "s209-map", settings, "map");
            const string mapSql = """
                SELECT legacy_device_id::text, sensor_id::text, legacy_code, source
                FROM legacy_mirror.legacy_device_map ORDER BY legacy_device_id
                """;
            var mapRows = await TextRowsAsync(newPg, mapSql);
            Assert.Equal(await TextRowsAsync(oldPg, mapSql), mapRows);
            Assert.Equal(await TextRowsAsync(mysql, """
                SELECT CAST(ID AS CHAR), '1', TRIM(Code), 'auto' FROM kyzhty_new.yw_d_sensor_tbl WHERE ID=9001
                """), mapRows);

            await LegacyAsync(legacy, source, "run", "$sensorReadings");
            var live = await RecoverCommittedAsync(shadow, source, service, "s209-live", settings, "run", "$sensorReadings");
            const string readings = """
                SELECT sensor_id::text, to_char(recorded_at, 'YYYY-MM-DD HH24:MI:SS'), value::text
                FROM sensor_readings ORDER BY recorded_at,sensor_id
                """;
            const string quarantine = """
                SELECT legacy_id::text, device_id::text, report_value, reason, status
                FROM legacy_mirror.quarantine_readings ORDER BY legacy_id
                """;
            var bad = await TextRowsAsync(newPg, quarantine);
            Assert.Equal(await TextRowsAsync(oldPg, quarantine), bad);
            Assert.Equal(await TextRowsAsync(mysql, """
                SELECT CAST(ID AS CHAR), CAST(Device_ID AS CHAR), ReportValue, 'unmapped-device', 'pending'
                FROM kyzhty_new.yw_c_sensordata_tbl WHERE ID=2
                """), bad);
            Assert.Equal(2L, await SampleData.ScalarAsync(newPg, """
                SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key='$sensorReadings/live/default'
                """));
            Assert.Equal(2L, await SampleData.ScalarAsync(oldPg, """
                SELECT last_id FROM legacy_mirror.etl_sync_state WHERE job_key='$sensorReadings'
                """));

            await LegacyAsync(legacy, source, "history", "--limit", "2");
            var historyId = await QueueAsync(shadow, source, "history", "--limit", "2", "--key", "s209-history");
            await using (var worker = StartWorker(shadow, source, "s209-history", settings: settings))
            {
                await SuccessAsync(service, historyId);
            }
            var historicalWatermarks = await TextRowsAsync(newPg, """
                SELECT segment, cursor_value::text FROM control.checkpoint
                WHERE checkpoint_key IN ('$history/front/default','$history/copy2/default') ORDER BY segment
                """);
            Assert.Equal(await TextRowsAsync(oldPg, """
                SELECT split_part(job_key,'/',2), last_id::text FROM legacy_mirror.etl_sync_state
                WHERE job_key IN ('$history/front','$history/copy2') ORDER BY job_key
                """), historicalWatermarks);
            Assert.Equal(2, historicalWatermarks.Count);
            Assert.Equal(await TextRowsAsync(oldPg, readings), await TextRowsAsync(newPg, readings));

            foreach (var conn in new[] { oldPg, newPg })
            {
                await SampleData.SeedSensorAsync(conn, 2, "map-9002");
                await ExecuteAsync(conn, """
                    INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id,sensor_id,source)
                    VALUES (9002,2,'manual')
                    """);
            }
            var oldReplay = await LegacyResultAsync(legacy, source, "replay-quarantine");
            Assert.Equal(1, oldReplay.ExitCode);
            Assert.Contains("42P01", oldReplay.Log, StringComparison.Ordinal);
            Assert.Contains("invalid reference to FROM-clause entry for table \"q\"", oldReplay.Log, StringComparison.Ordinal);
            var replayed = await RecoverCommittedAsync(shadow, source, service, "s209-replay", settings, "replay-quarantine");
            var observed = await TextRowsAsync(newPg, readings);
            var expected = await TextRowsAsync(mysql, """
                SELECT sensor, DATE_FORMAT(ReportTime,'%Y-%m-%d %H:%i:%s'), ReportValue
                FROM (
                    SELECT CASE Device_ID WHEN 9001 THEN '1' ELSE '2' END AS sensor, ReportTime,ReportValue
                    FROM kyzhty_new.yw_c_sensordata_tbl
                    UNION ALL SELECT '1',ReportTime,ReportValue FROM kyzhty.yw_c_sensordata_tbl
                    UNION ALL SELECT '1',ReportTime,ReportValue FROM kyzhty_new.yw_c_sensordata_tbl_copy2
                ) input ORDER BY ReportTime,sensor
                """);
            Assert.Equal(expected, observed);
            Assert.Equal(expected.Take(3), await TextRowsAsync(oldPg, readings));
            var replayState = await TextRowsAsync(newPg, quarantine);
            Assert.Equal(bad, await TextRowsAsync(oldPg, quarantine));
            Assert.Equal("replayed", System.Text.Json.JsonSerializer.Deserialize<string[]>(Assert.Single(replayState))![4]);
            Evidence("sensors", new
            {
                sourceRows = expected, shadowRows = observed, mapRows, liveQuarantined = bad, replayState,
                historicalWatermarks, map = Ledger(mapped), replay = Ledger(replayed),
                legacyReplay = new { oldReplay.ExitCode, sqlState = "42P01", quarantine = bad },
                live = Ledger(live), history = Ledger((await service.GetAsync(historyId))!),
            });
        }
        finally
        {
            foreach (var database in created) { await ExecuteAsync(mysql, $"DROP DATABASE {database}"); }
        }
    }

    private static async Task<RequestView> RecoverCommittedAsync(PgTestDatabase pg, MySqlTestDatabase source,
        RequestService service, string key, IReadOnlyDictionary<string, string>? settings, params string[] args)
    {
        var id = await QueueAsync(pg, source, [.. args, "--key", key]);
        var fault = Directory.CreateTempSubdirectory("xsb-s209-commit-");
        try
        {
            await using var first = StartWorker(pg, source, key + "-a",
                faultPoint: "after-commit", faultDir: fault.FullName, settings: settings);
            await UntilAsync(() => Task.FromResult(File.Exists(Path.Combine(fault.FullName, "after-commit.ready"))),
                first.ReadLog);
            first.Kill();
            await using var second = StartWorker(pg, source, key + "-b", settings: settings);
            var view = await SuccessAsync(service, id);
            Assert.Equal(["interrupted", "succeeded"], view.Attempts.Select(a => a.Status));
            return view;
        }
        finally
        {
            foreach (var file in fault.EnumerateFiles()) { file.Delete(); }
            fault.Delete();
        }
    }
}
