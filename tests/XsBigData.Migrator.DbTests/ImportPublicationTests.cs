using System.Data.Common;
using System.Text.RegularExpressions;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed class ImportPublicationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(50);

    [Fact]
    public async Task CatalogSeedsAllNineTargetsWithAnExplicitOwnershipBoundary()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var conn = await pg.OpenAsync();
        await ExecuteAsync(conn, await FixtureSqlAsync("PublicationTargets"));
        await ExecuteAsync(conn, await FixtureSqlAsync("CatalogSources"));
        await ExecuteAsync(conn, """
            INSERT INTO bases (name, state, sort_order, create_time, legacy_id)
            VALUES ('already-mapped outside base', true, 0, '2020-01-01', 99);
            UPDATE legacy_mirror.yw_d_commnication_tbl SET longitude='120.48', latitude='31.66' WHERE id=51;
            UPDATE legacy_mirror.yw_d_camera_tbl SET longitude='NaN', latitude='31.50' WHERE id=91;
            UPDATE legacy_mirror.yw_d_controller_tbl SET longitude='0', latitude='0' WHERE id=81;
            """);
        var db = await CliCommandTests.PrepareAsync(pg);
        await using var worker = Start(pg, source: null, "catalog");
        var first = await SuccessAsync(db, await QueueAsync(pg, "seed-catalog", "first"));
        Assert.Equal(13L, Assert.Single(first.Batches).InsertedRows);
        Assert.Equal("V-1/11:v-1-L82/18", await ReadAsync<string>(conn, """
            SELECT string_agg(d.code || '/' || b.legacy_id, ':' ORDER BY d.legacy_id)
            FROM control_devices d JOIN bases b ON b.id = d.source_base_id
            """));
        Assert.Equal("S-1:s-1-L72", await ReadAsync<string>(conn, """
            SELECT string_agg(code, ':' ORDER BY legacy_id) FROM sensors WHERE legacy_id IN (71,72)
            """));
        Assert.Equal(9L, await ReadAsync<long>(conn, "SELECT count(DISTINCT target_table) FROM control.import_publication_step"));
        Assert.True(await ReadAsync<bool>(conn, """
            SELECT (SELECT longitude=120.48 AND latitude=31.66 FROM comm_devices WHERE legacy_id=51)
              AND (SELECT longitude IS NULL AND latitude IS NULL FROM cameras WHERE legacy_id=91)
              AND (SELECT longitude IS NULL AND latitude IS NULL FROM control_devices WHERE legacy_id=81)
            """));
        var identity = await ReadAsync<string>(conn, CatalogIds);
        Assert.Equal(0L, await ReadAsync<long>(conn, """
            SELECT count(*) FROM (SELECT legacy_id FROM plots UNION ALL SELECT legacy_id FROM comm_devices
                UNION ALL SELECT legacy_id FROM dvrs UNION ALL SELECT legacy_id FROM sensors
                UNION ALL SELECT legacy_id FROM cameras UNION ALL SELECT legacy_id FROM control_devices) t
            WHERE legacy_id IN (22,52,62,73,80,83,92)
            """));
        Assert.Equal(0L, await ReadAsync<long>(conn, "SELECT count(*) FROM bases WHERE legacy_id=24"));
        Assert.Equal("Water(32):Water:disabled-model:camera-disabled", await ReadAsync<string>(conn, """
            SELECT child.name || ':' || parent.name || ':' ||
                   CASE WHEN dm.state THEN 'enabled-model' ELSE 'disabled-model' END || ':' ||
                   CASE WHEN cam.state THEN 'camera-enabled' ELSE 'camera-disabled' END
            FROM device_classes child JOIN device_classes parent ON parent.id=child.parent_id
            JOIN device_models dm ON dm.class_id=child.id JOIN cameras cam ON cam.model_id=dm.id
            WHERE child.legacy_id=32
            """));
        Assert.True(await ReadAsync<bool>(conn, "SELECT password_enc IS NULL FROM dvrs WHERE legacy_id=61"));
        Assert.True(await ReadAsync<bool>(conn, "SELECT center_lng IS NULL AND center_lat=31.5 FROM plots WHERE legacy_id=21"));

        await ExecuteAsync(conn, """
            UPDATE bases SET industry='manual-industry', creator_id=7, create_time='2000-01-01' WHERE legacy_id=11;
            UPDATE dvrs SET password_enc='manual-encrypted' WHERE legacy_id=61;
            UPDATE sensors SET alert_enabled=false WHERE legacy_id=71;
            UPDATE cameras SET latitude=31.4 WHERE legacy_id=91;
            UPDATE legacy_mirror.yw_d_camera_tbl SET longitude='120.55', latitude='31.50' WHERE id=91;
            UPDATE legacy_mirror.yo_companyinfo_tbl SET name='renamed-base' WHERE id=11;
            UPDATE legacy_mirror.yw_d_sensor_tbl SET name='renamed-sensor' WHERE id=71;
            """);
        var second = await SuccessAsync(db, await QueueAsync(pg, "seed-catalog", "repeat"));
        Assert.Equal(0L, Assert.Single(second.Batches).InsertedRows);
        Assert.Equal(2L, Assert.Single(second.Batches).UpdatedRows);
        Assert.Equal(identity, await ReadAsync<string>(conn, CatalogIds));
        Assert.True(await ReadAsync<bool>(conn, """
            SELECT (SELECT name='renamed-base' AND industry='manual-industry' AND creator_id=7
                           AND create_time='2000-01-01' FROM bases WHERE legacy_id=11)
               AND (SELECT password_enc='manual-encrypted' FROM dvrs WHERE legacy_id=61)
               AND (SELECT name='renamed-sensor' AND NOT alert_enabled FROM sensors WHERE legacy_id=71)
               AND (SELECT latitude=31.4 AND longitude IS NULL FROM cameras WHERE legacy_id=91)
            """));
        var unchanged = Assert.Single((await SuccessAsync(db, await QueueAsync(pg, "seed-catalog", "same-input"))).Batches);
        Assert.Equal(0L, unchanged.InsertedRows + unchanged.UpdatedRows);
        Assert.Equal(identity, await ReadAsync<string>(conn, CatalogIds));
        await ExecuteAsync(conn, """
            UPDATE legacy_mirror.yw_d_controller_tbl SET isonline=1, onoff='0' WHERE id=81;
            UPDATE legacy_mirror.yw_d_sensor_tbl SET isonline=1 WHERE id=72;
            """);
        await using var tx = await conn.BeginTransactionAsync();
        Assert.Equal(1, await CatalogSeeder.RefreshOnlineStateAsync(conn, tx, "yw_d_controller_tbl", default));
        Assert.Equal(0, await CatalogSeeder.RefreshOnlineStateAsync(conn, tx, "yw_d_controller_tbl", default));
        Assert.Equal(1, await CatalogSeeder.RefreshOnlineStateAsync(conn, tx, "yw_d_sensor_tbl", default));
        await tx.CommitAsync();
        Assert.True(await ReadAsync<bool>(conn, """
            SELECT (SELECT online_state=1 AND on_off FROM control_devices WHERE legacy_id=81)
               AND (SELECT online_state=3 FROM control_devices WHERE legacy_id=82)
               AND (SELECT online_state=1 FROM sensors WHERE legacy_id=72)
            """));
    }

    [Fact]
    public async Task CensusPublishesAsAGroupAndReusesFrozenInputsAfterWorkerLoss()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var conn = await pg.OpenAsync();
        await using var mysql = await source.OpenAsync();
        await ExecuteAsync(conn, await FixtureSqlAsync("PublicationTargets"));
        await ExecuteAsync(mysql, await FixtureSqlAsync("CensusSources"));
        var db = await CliCommandTests.PrepareAsync(pg);

        var snapshotFault = Directory.CreateTempSubdirectory("xsb-census-load-").FullName;
        string identity;
        try
        {
            await using var first = Start(pg, source, "census-initial", snapshotFault, "snapshot-load");
            var initial = await QueueAsync(pg, "census", "initial");
            await WaitForFaultAsync(db, initial, first, snapshotFault, "snapshot-load");
            await ExecuteAsync(mysql, "UPDATE yf_plant_item_tbl SET piname='updated-during-read' WHERE id=31");
            await File.WriteAllTextAsync(Path.Combine(snapshotFault, "snapshot-load.go"), "");
            var published = await SuccessAsync(db, initial);
            Assert.Equal(17L, Assert.Single(published.Batches).InsertedRows);
            Assert.Equal("old-child:old-plant:old-region:old-kg", await ReadAsync<string>(conn, CensusValues));
            identity = await ReadAsync<string>(conn, CensusIds);
            await ExecuteAsync(mysql, "UPDATE yf_plant_item_tbl SET piname='old-plant' WHERE id=31");
            await ExecuteAsync(conn, "UPDATE census_plant_items SET creator_id=42 WHERE legacy_id=31");
            var repeat = await SuccessAsync(db, await QueueAsync(pg, "census", "same-input"));
            Assert.Equal(0L, Assert.Single(repeat.Batches).InsertedRows);
            Assert.Equal(0L, Assert.Single(repeat.Batches).UpdatedRows);
            Assert.Equal(identity, await ReadAsync<string>(conn, CensusIds));
        }
        finally
        {
            Directory.Delete(snapshotFault, recursive: true);
        }

        await ExecuteAsync(mysql, """
            START TRANSACTION;
            UPDATE yf_item_category_tbl SET icname='frozen-child' WHERE id=11;
            UPDATE yf_plant_item_tbl SET piname='frozen-plant' WHERE id=31;
            UPDATE yf_geographyinfo_tbl SET geographyname='frozen-region' WHERE id=10;
            UPDATE ys_parameter_tbl SET parameter_value='frozen-kg' WHERE id IN (1,2);
            COMMIT;
            """);
        var faultDir = Directory.CreateTempSubdirectory("xsb-census-").FullName;
        var accepted = await QueueAsync(pg, "census", "frozen");
        try
        {
            await using (var first = Start(pg, source, "census-frozen", faultDir))
            {
                await WaitForFaultAsync(db, accepted, first, faultDir, "census-step");
                Assert.Equal("old-child:old-plant:old-region:old-kg", await ReadAsync<string>(conn, CensusValues));
                Assert.Equal(10L, await ReadAsync<long>(conn, "SELECT count(*) FROM control.census_input_table WHERE request_id=$1", accepted));
                Assert.Equal(0L, await AuditRowsAsync(conn, accepted));

                await ExecuteAsync(mysql, """
                    START TRANSACTION;
                    UPDATE yf_item_category_tbl SET icname='newer-child' WHERE id=11;
                    UPDATE yf_plant_item_tbl SET piname='newer-plant' WHERE id=31;
                    UPDATE yf_geographyinfo_tbl SET geographyname='newer-region' WHERE id=10;
                    UPDATE ys_parameter_tbl SET parameter_value='newer-kg' WHERE id IN (1,2);
                    COMMIT;
                    """);
                first.Kill();
            }

            Assert.Equal("old-child:old-plant:old-region:old-kg", await ReadAsync<string>(conn, CensusValues));
            await using var resumed = Start(pg, source, "census-resumed");
            var result = await SuccessAsync(db, accepted);
            Assert.Equal(["interrupted", "succeeded"], result.Attempts.Select(attempt => attempt.Status));
            Assert.Equal("frozen-child:frozen-plant:frozen-region:frozen-kg", await ReadAsync<string>(conn, CensusValues));
            Assert.Equal(identity, await ReadAsync<string>(conn, CensusIds));
            Assert.Equal(42, await ReadAsync<int>(conn, "SELECT creator_id FROM census_plant_items WHERE legacy_id=31"));
            Assert.Equal(11L, await AuditRowsAsync(conn, accepted));
            Assert.Equal(0L, await ReadAsync<long>(conn, "SELECT count(*) FROM control.census_input_row WHERE request_id=$1", accepted));
            Assert.True(await ReadAsync<bool>(conn, """
                SELECT (SELECT c.parent_id=p.id FROM census_plant_categories c CROSS JOIN census_plant_categories p
                        WHERE c.legacy_id=11 AND p.legacy_id=22)
                   AND (SELECT i.category_id=c.id FROM census_plant_items i CROSS JOIN census_plant_categories c
                        WHERE i.legacy_id=31 AND c.legacy_id=11)
                   AND (SELECT d.parent_id=g.id AND g.parent_id IS NULL FROM census_geographies d CROSS JOIN census_geographies g
                        WHERE d.legacy_id=20 AND g.legacy_id=10)
                   AND (SELECT annual.geography_id=g.id FROM census_annual_stats annual CROSS JOIN census_geographies g
                        WHERE annual.legacy_id=51 AND g.legacy_id=20)
                   AND (SELECT area.geography_id=g.id FROM census_industrial_areas area CROSS JOIN census_geographies g
                        WHERE area.legacy_id=61 AND g.legacy_id=10)
                   AND (SELECT e.geography_id=g.id AND e.product_yield_unit='MISSING' AND e.seed_sale_num_unit='DUP'
                        FROM census_entities e CROSS JOIN census_geographies g WHERE e.legacy_id=41 AND g.legacy_id=10)
                   AND (SELECT v.geography_id=g.id AND v.plant_item_id=i.id FROM census_variety_surveys v
                        CROSS JOIN census_geographies g CROSS JOIN census_plant_items i
                        WHERE v.legacy_id=71 AND g.legacy_id=20 AND i.legacy_id=31)
                   AND (SELECT geography_id IS NULL AND plant_item_id IS NULL FROM census_variety_surveys WHERE legacy_id=72)
                """));
            Assert.Equal(1L, await ReadAsync<long>(conn, """
                SELECT count(*) FROM control.import_publication_step s
                JOIN control.batch_plan b USING(batch_id)
                JOIN control.census_input i ON i.request_id=b.request_id AND i.generation_id=s.input_generation
                WHERE i.request_id=$1 AND s.target_table='census_entities' AND i.mapping_version=s.mapping_version
                   AND s.diagnostics @> '{"geography_null":2,"geography_source_null":1,"geography_unresolved":1,
                       "dictionary_missing":1,"dictionary_ambiguous":1}'::jsonb
                """, accepted));
            Assert.Equal(1L, await ReadAsync<long>(conn, """
                SELECT count(*) FROM control.import_publication_step s JOIN control.batch_plan b USING(batch_id)
                WHERE b.request_id=$1 AND s.target_table='census_plant_items'
                  AND s.diagnostics @> '{"category_null":2,"category_source_null":1,"category_unresolved":1}'::jsonb
                """, accepted));

            await SuccessAsync(db, await QueueAsync(pg, "census", "newer"));
            Assert.Equal("newer-child:newer-plant:newer-region:newer-kg", await ReadAsync<string>(conn, CensusValues));
            Assert.Equal(identity, await ReadAsync<string>(conn, CensusIds));

            await ExecuteAsync(conn, "ALTER TABLE census_output_rankings ADD CHECK (output_value >= 0)");
            await ExecuteAsync(mysql, """
                START TRANSACTION;
                UPDATE yf_item_category_tbl SET icname='unpublished-child' WHERE id=11;
                UPDATE yf_industrialoutputranking_tbl SET outputvalue=-1 WHERE id=91;
                COMMIT;
                """);
            var rejected = await QueueAsync(pg, "census", "constraint-failure");
            var failed = await WorkerEndToEndTests.WaitTerminalAsync(
                new RequestService(db, new ControlStore(db)), rejected, Timeout);
            Assert.Equal("failed", failed.Status);
            Assert.Contains("23514", failed.LastError);
            Assert.Equal("newer-child:newer-plant:newer-region:newer-kg", await ReadAsync<string>(conn, CensusValues));
            Assert.Equal(100L, await ReadAsync<long>(conn, "SELECT output_value FROM census_output_rankings WHERE legacy_id=91"));
            Assert.Equal(0L, await AuditRowsAsync(conn, rejected));
        }
        finally
        {
            Directory.Delete(faultDir, recursive: true);
        }
    }

    private const string CatalogIds = """
        SELECT (SELECT string_agg(id::text, ',' ORDER BY legacy_id) FROM bases) || ':' ||
        (SELECT id FROM plots WHERE legacy_id=21) || ':' ||
        (SELECT string_agg(id::text, ',' ORDER BY legacy_id) FROM device_classes) || ':' ||
        (SELECT id FROM device_models WHERE legacy_id=41) || ':' ||
        (SELECT id FROM comm_devices WHERE legacy_id=51) || ':' ||
        (SELECT id FROM dvrs WHERE legacy_id=61) || ':' ||
        (SELECT id FROM sensors WHERE legacy_id=71) || ':' ||
        (SELECT id FROM control_devices WHERE legacy_id=81) || ':' || (SELECT id FROM cameras WHERE legacy_id=91)
        """;

    private const string CensusValues = """
        SELECT c.name || ':' || p.name || ':' || g.name || ':' || e.seed_yield_unit
        FROM census_plant_categories c CROSS JOIN census_plant_items p CROSS JOIN census_geographies g CROSS JOIN census_entities e
        WHERE c.legacy_id=11 AND p.legacy_id=31 AND g.legacy_id=10 AND e.legacy_id=41
        """;

    private const string CensusIds = """
        SELECT string_agg(table_name || ':' || legacy_id || '=' || id, ',' ORDER BY table_name, legacy_id)
        FROM (SELECT 'category' AS table_name,id,legacy_id FROM census_plant_categories UNION ALL
              SELECT 'plant',id,legacy_id FROM census_plant_items UNION ALL
              SELECT 'geo',id,legacy_id FROM census_geographies UNION ALL
              SELECT 'entity',id,legacy_id FROM census_entities UNION ALL
              SELECT 'annual',id,legacy_id FROM census_annual_stats UNION ALL
              SELECT 'area',id,legacy_id FROM census_industrial_areas UNION ALL
              SELECT 'survey',id,legacy_id FROM census_variety_surveys UNION ALL
              SELECT 'land',id,legacy_id FROM census_land_proportions UNION ALL
              SELECT 'ranking',id,legacy_id FROM census_output_rankings) rows
        """;

    private static WorkerProcessHarness Start(PgTestDatabase pg, MySqlTestDatabase? source, string name,
        string? fault = null, string point = "census-step")
    {
        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = new NpgsqlConnectionStringBuilder(pg.ConnectionString)
                { Options = "-c role=migrator_worker" }.ConnectionString,
            ["Control__LegacyMySqlConnectionString"] = source?.ConnectionString ?? "",
            ["Control__WorkerInstanceId"] = name,
            ["Control__LeaseSeconds"] = "4",
            ["Control__HeartbeatSeconds"] = "1",
            ["Control__ClaimPollSeconds"] = "1",
            ["Control__MigrateOnStart"] = "false",
            ["Control__BatchSize"] = "2",
        };
        if (fault is not null)
        {
            env["XSBIGDATA_TEST_FAULT_POINT"] = point;
            env["XSBIGDATA_TEST_FAULT_MODE"] = "pause";
            env["XSBIGDATA_TEST_FAULT_DIR"] = fault;
        }

        return WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), name, env);
    }

    private static async Task<Guid> QueueAsync(PgTestDatabase pg, string command, string key)
    {
        var queued = await CliCommandTests.CliAsync(pg, null, command, "--key", key, "--no-wait");
        Assert.True(queued.ExitCode == 0, queued.Error);
        return Guid.Parse(Regex.Match(queued.Error, @"[0-9a-f-]{36}").Value);
    }

    private static async Task<RequestView> SuccessAsync(ControlDatabase db, Guid request)
    {
        var result = await WorkerEndToEndTests.WaitTerminalAsync(new RequestService(db, new ControlStore(db)), request, Timeout);
        Assert.True(result.Status == "succeeded", result.LastError);
        return result;
    }

    private static async Task WaitForFaultAsync(ControlDatabase db, Guid request, WorkerProcessHarness worker,
        string folder, string point)
    {
        using var stop = new CancellationTokenSource(Timeout);
        var requests = new RequestService(db, new ControlStore(db));
        while (!File.Exists(Path.Combine(folder, point + ".ready")) && !worker.HasExited)
        {
            var result = await requests.GetAsync(request, stop.Token);
            Assert.False(result?.Status == "failed", result?.LastError);
            await Task.Delay(100, stop.Token);
        }
        Assert.False(worker.HasExited, worker.ReadLog());
    }

    private static async Task<string> FixtureSqlAsync(string name)
    {
        using var reader = new StreamReader(typeof(ImportPublicationTests).Assembly.GetManifestResourceStream(
            $"XsBigData.Migrator.DbTests.Sql.{name}.sql")!);
        return await reader.ReadToEndAsync();
    }

    private static async Task ExecuteAsync(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ReadAsync<T>(NpgsqlConnection conn, string sql, Guid? request = null)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        if (request is { } id)
        {
            cmd.Parameters.AddWithValue(id);
        }
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static Task<long> AuditRowsAsync(NpgsqlConnection conn, Guid request) => ReadAsync<long>(conn, """
        SELECT count(*) FROM control.import_publication_step s
        JOIN control.batch_plan b USING(batch_id) WHERE b.request_id=$1
        """, request);
}
