using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator;
using XsBigData.Migrator.DbTests.Infrastructure;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S0-04 回归:整批坏行不再卡死水位;坏行与水位同事务;重扫稳定身份;重叠回读不制造虚假更新;
/// 提交前终止整体回滚;源键不可解析时停在已提交边界。
/// </summary>
public sealed class MirrorIncrementalRegressionTests
{
    private static readonly DateTime At = new(2026, 12, 1, 8, 0, 0);
    private static readonly LegacyTableInfo MirrorInfo = new("t", 104, 0m, "ID", new[] { "ID" });

    private static MirrorSync NewMirror(int batchSize = 3) => new(
        Options.Create(new MigratorOptions { BatchSize = batchSize, FullRefreshRowLimit = 50_000 }),
        NullLogger<MirrorSync>.Instance);

    private static async Task SeedRowsAsync(MySqlConnection conn, IEnumerable<SampleData.MirrorRow> rows) =>
        await SampleData.InsertMirrorRowsAsync(conn, "t", rows);

    private static async Task<long> WatermarkAsync(NpgsqlConnection conn) =>
        await SampleData.ScalarAsync(conn, "SELECT last_id FROM legacy_mirror.etl_sync_state WHERE job_key = 'mirror/t'");

    private static async Task<long> BadRowCountAsync(NpgsqlConnection conn) =>
        await SampleData.ScalarAsync(conn, "SELECT count(*) FROM legacy_mirror.mirror_bad_rows WHERE source_table = 't'");

    [Fact]
    public async Task AllBadPage_AdvancesWatermark_AndContinuesToGoodRow()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        var mirror = NewMirror();
        // 第一阶段:先把 1–100 正常入库,形成目标基线与已提交水位(等价于存量部署)
        await SeedRowsAsync(mc, Enumerable.Range(1, 100)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, At)));
        await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        // 第二阶段:整页坏行 101–103 + 好行 104
        await SeedRowsAsync(mc, SampleData.BadPageThenGoodRow());
        var result = await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        Assert.Equal(104L, await WatermarkAsync(pc));
        Assert.Equal(104L, await SampleData.ScalarAsync(pc, "SELECT max(\"id\") FROM legacy_mirror.\"t\""));
        Assert.Equal(101L, await SampleData.ScalarAsync(pc, "SELECT count(*) FROM legacy_mirror.\"t\""));
        Assert.Equal(3L, await BadRowCountAsync(pc));
        Assert.Equal(1L, await SampleData.ScalarAsync(pc, "SELECT min(occurrence_count) FROM legacy_mirror.mirror_bad_rows"));
        Assert.True(result.Rows == 1L, "104 是新行;1–100 为相同值重叠回读,不计虚假更新");
    }

    [Fact]
    public async Task Rerun_DoesNotDuplicateBadRows_OrFakeUpdates()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        var rows = Enumerable.Range(1, 100)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, At)).ToList();
        rows.AddRange(SampleData.BadPageThenGoodRow());
        await SeedRowsAsync(mc, rows);
        await EtlStateStore.UpsertRunAsync(pc, null, "mirror/t", 100, TimeSpan.Zero, 0, default);

        var mirror = NewMirror();
        await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");
        var second = await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        Assert.Equal(104L, await WatermarkAsync(pc));
        Assert.Equal(3L, await BadRowCountAsync(pc));
        Assert.Equal(2L, await SampleData.ScalarAsync(pc, "SELECT min(occurrence_count) FROM legacy_mirror.mirror_bad_rows"));
        Assert.True(second.Rows == 0L, "重复运行无实质变更");
    }

    [Fact]
    public async Task BadRowAtPageTail_StillAdvancesToFollowingGoodRows()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        var rows = Enumerable.Range(1, 9)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, i == 6 ? ulong.MaxValue : (ulong)i, At))
            .ToList();
        await SeedRowsAsync(mc, rows);

        await NewMirror().ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        Assert.Equal(9L, await WatermarkAsync(pc));
        Assert.Equal(8L, await SampleData.ScalarAsync(pc, "SELECT count(*) FROM legacy_mirror.\"t\""));
        Assert.Equal(1L, await BadRowCountAsync(pc));
    }

    [Fact]
    public async Task OverlapLargerThanPageSize_ReadsAllPages_WithoutFakeUpdates()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        var rows = Enumerable.Range(1, 6)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, At)).ToList();
        await SeedRowsAsync(mc, rows);

        var mirror = NewMirror(batchSize: 2);
        var first = await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");
        var second = await mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        Assert.Equal(6L, first.Rows);
        Assert.Equal(0L, second.Rows);
        Assert.Equal(6L, await WatermarkAsync(pc));
        Assert.Equal(6L, await SampleData.ScalarAsync(pc, "SELECT count(*) FROM legacy_mirror.\"t\""));
    }

    [Fact]
    public async Task TerminationBeforeCommit_RollsBackDataBadRowsAndWatermark()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        var rows = Enumerable.Range(1, 100)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, At)).ToList();
        rows.AddRange(SampleData.BadPageThenGoodRow());
        await SeedRowsAsync(mc, rows);
        await EtlStateStore.UpsertRunAsync(pc, null, "mirror/t", 100, TimeSpan.Zero, 0, default);

        var mirror = NewMirror();
        mirror.BeforeBatchCommitHook = _ => throw new InvalidOperationException("模拟提交前进程终止");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            mirror.ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental"));

        Assert.Equal(100L, await WatermarkAsync(pc));
        Assert.Equal(0L, await SampleData.ScalarAsync(pc, "SELECT count(*) FROM legacy_mirror.\"t\""));
        Assert.Equal(0L, await BadRowCountAsync(pc));
    }

    [Fact]
    public async Task UnparseableSourceKey_StopsAtCommittedBoundary_AndRecordsLocation()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var my = await MySqlTestDatabase.CreateAsync();
        await my.CreateMirrorTableAsync("t");
        await using var mc = await my.OpenAsync();
        await using var pc = await pg.OpenAsync();
        await EtlStateStore.EnsureSchemaAsync(pc, default);

        await SeedRowsAsync(mc, Enumerable.Range(1, 3)
            .Select(i => new SampleData.MirrorRow(i, $"n{i}", i, (ulong)i, At)));
        await using (var cmd = mc.CreateCommand())
        {
            cmd.CommandText = """
                INSERT INTO `t` (`ID`, `Name`, `Amount`, `Flag`, `ReportTime`)
                VALUES (18446744073709551615, 'overflow-key', 1.00, 1, '2026-12-01 08:00:00')
                """;
            await cmd.ExecuteNonQueryAsync();
        }

        await NewMirror().ExecuteAsync(mc, pc, my.DatabaseName, MirrorInfo, "incremental");

        Assert.Equal(3L, await WatermarkAsync(pc));
        Assert.Equal(3L, await SampleData.ScalarAsync(pc, "SELECT count(*) FROM legacy_mirror.\"t\""));
        Assert.Equal(1L, await SampleData.ScalarAsync(pc,
            "SELECT count(*) FROM legacy_mirror.mirror_bad_rows WHERE reason LIKE 'unparseable-source-key%'"));
    }
}
