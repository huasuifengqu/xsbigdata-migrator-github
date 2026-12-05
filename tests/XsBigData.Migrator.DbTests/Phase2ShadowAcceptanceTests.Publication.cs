using System.Reflection;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class Phase2ShadowAcceptanceTests
{
    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Catalog_ApprovedKeysMatchAndOldWhitelistLeakIsAccountedForAfterTakeover()
    {
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await using var oldPg = await legacy.OpenAsync();
        await using var newPg = await shadow.OpenAsync();
        var seed = await ReadFixtureAsync("CatalogSources");
        var schema = await ReadFixtureAsync("PublicationTargets");
        foreach (var conn in new[] { oldPg, newPg })
        {
            await ExecuteAsync(conn, schema);
            await ExecuteAsync(conn, seed);
            await ExecuteAsync(conn, """
                INSERT INTO bases (name, state, sort_order, create_time, legacy_id)
                VALUES ('existing outside base', true, 0, '2020-01-01', 99)
                """);
        }
        var db = await CliCommandTests.PrepareAsync(shadow);
        var service = new RequestService(db, new ControlStore(db));
        await LegacyAsync(legacy, source, "seed-catalog");
        var request = await RecoverCommittedAsync(shadow, source, service, "s209-catalog", null, "seed-catalog");
        var keys = new Dictionary<string, string[]>
        {
            ["bases"] = ["11", "18", "99"], ["plots"] = ["21"], ["device_classes"] = ["31", "32"],
            ["device_models"] = ["41"], ["comm_devices"] = ["51"], ["dvrs"] = ["61"],
            ["sensors"] = ["71"], ["control_devices"] = ["81"], ["cameras"] = ["91"],
        };
        var expectedValues = new Dictionary<string, string[]>
        {
            ["bases"] = ["base-one", "base-disabled", "existing outside base"], ["plots"] = ["plot"],
            ["device_classes"] = ["Water", "Water(32)"], ["device_models"] = ["model-with-deleted-state"],
            ["comm_devices"] = ["gateway"], ["dvrs"] = ["dvr"], ["sensors"] = ["sensor"],
            ["control_devices"] = ["controller"], ["cameras"] = ["camera"],
        };
        var comparison = new Dictionary<string, object>();
        var historicalExtras = new Dictionary<string, string[]>
        {
            ["plots"] = ["22", "excluded plot"], ["comm_devices"] = ["52", "excluded gateway"], ["dvrs"] = ["62", "excluded dvr"],
        };
        foreach (var (table, expectedKeys) in keys)
        {
            var sql = $"SELECT legacy_id::text,name FROM public.{table} ORDER BY legacy_id";
            var oldRows = await TextRowsAsync(oldPg, sql);
            var newRows = await TextRowsAsync(newPg, sql);
            var decoded = newRows.Select(row => System.Text.Json.JsonSerializer.Deserialize<string[]>(row)!).ToArray();
            Assert.Equal(expectedKeys, decoded.Select(row => row[0]));
            Assert.Equal(expectedValues[table], decoded.Select(row => row[1]));
            var outsideWhitelist = oldRows.Except(newRows).ToArray();
            if (historicalExtras.TryGetValue(table, out var extra))
            {
                Assert.Equal(extra, System.Text.Json.JsonSerializer.Deserialize<string[]>(Assert.Single(outsideWhitelist)));
            }
            else
            {
                Assert.Empty(outsideWhitelist);
            }
            Assert.Equal(newRows, oldRows.Except(outsideWhitelist));
            comparison[table] = new { legacyRows = oldRows.Count, shadowRows = newRows.Count,
                commonSha256 = HashRows(newRows), outsideWhitelist };
        }
        Assert.Equal(9L, await SampleData.ScalarAsync(newPg, "SELECT count(DISTINCT target_table) FROM control.import_publication_step"));
        Evidence("catalog", new { comparison, request = Ledger(request) });
    }

    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Census_PublishesFrozenKeysAndReferences_OldCliRejectsTimestamp()
    {
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var legacy = await PgTestDatabase.CreateAsync();
        await using var shadow = await PgTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await using var oldPg = await legacy.OpenAsync();
        await using var newPg = await shadow.OpenAsync();
        var schema = await ReadFixtureAsync("PublicationTargets");
        await ExecuteAsync(oldPg, schema);
        await ExecuteAsync(newPg, schema);
        await ExecuteAsync(mysql, await ReadFixtureAsync("CensusSources"));
        var prior = await LegacyResultAsync(legacy, source, "census");
        Assert.Equal(1, prior.ExitCode);
        Assert.Contains("Writing values of 'MySqlConnector.MySqlDateTime'", prior.Log, StringComparison.Ordinal);
        Assert.Equal(0L, await SampleData.ScalarAsync(oldPg, "SELECT count(*) FROM census_plant_categories"));
        var db = await CliCommandTests.PrepareAsync(shadow);
        var service = new RequestService(db, new ControlStore(db));
        var request = await RecoverCommittedAsync(shadow, source, service, "s209-census", null, "census");
        // Expected keys are derived from the source fixture, including the excluded invalid annual year.
        var keys = new Dictionary<string, string[]>
        {
            ["census_plant_categories"] = ["11", "22"], ["census_plant_items"] = ["31", "32", "33"],
            ["census_geographies"] = ["10", "20", "30"], ["census_entities"] = ["41", "42", "43"],
            ["census_annual_stats"] = ["51"], ["census_industrial_areas"] = ["61"],
            ["census_variety_surveys"] = ["71", "72"], ["census_land_proportions"] = ["81"],
            ["census_output_rankings"] = ["91"],
        };
        var comparison = new Dictionary<string, object>();
        foreach (var (table, expected) in keys)
        {
            var ids = await TextRowsAsync(newPg, $"SELECT legacy_id::text FROM public.{table} ORDER BY legacy_id");
            Assert.Equal(expected, ids.Select(row => System.Text.Json.JsonSerializer.Deserialize<string[]>(row)![0]));
            comparison[table] = new { rows = ids.Count, sha256 = HashRows(ids) };
        }
        var references = await TextRowsAsync(newPg, """
            SELECT p.name, parent.legacy_id::text, g.name, e.seed_yield_unit, region.legacy_id::text
            FROM census_plant_items p
            JOIN census_plant_categories c ON c.id=p.category_id
            JOIN census_plant_categories parent ON parent.id=c.parent_id
            JOIN census_entities e ON e.legacy_id=41
            JOIN census_geographies g ON g.id=e.geography_id
            JOIN census_geographies region ON region.id=g.id
            WHERE p.legacy_id=31
            """);
        Assert.Equal(new[] { "old-plant", "22", "old-region", "old-kg", "10" },
            System.Text.Json.JsonSerializer.Deserialize<string[]>(Assert.Single(references)));
        Evidence("census", new { legacyExit = prior.ExitCode, legacyError = "MySqlDateTime -> Npgsql Timestamp",
            comparison, references, request = Ledger(request) });
    }

    private static async Task<string> ReadFixtureAsync(string name)
    {
        await using var resource = Assembly.GetExecutingAssembly()
            .GetManifestResourceStream($"XsBigData.Migrator.DbTests.Sql.{name}.sql")!;
        using var reader = new StreamReader(resource);
        return await reader.ReadToEndAsync();
    }
}
