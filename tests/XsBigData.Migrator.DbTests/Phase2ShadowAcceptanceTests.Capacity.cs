using System.Diagnostics;
using MySqlConnector;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class Phase2ShadowAcceptanceTests
{
    [Fact(SkipUnless = nameof(Configured), Skip = "Run scripts/test-db/s2-09.ps1")]
    public async Task Capacity_DrainsTwoClosedBacklogsWithOneAndTwoWorkers()
    {
        const int rowsPerTable = 30_000;
        string[] tables = ["s209_capacity_a", "s209_capacity_b"];
        await using var source = await MySqlTestDatabase.CreateAsync();
        await using var mysql = await source.OpenAsync();
        await ExecuteAsync(mysql, """
            CREATE TABLE s209_digit (n int PRIMARY KEY);
            INSERT INTO s209_digit VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
            """);
        foreach (var table in tables)
        {
            await source.CreateMirrorTableAsync(table);
            await ExecuteAsync(mysql, $"""
                INSERT INTO {table} (ID, Name, Amount, Flag, ReportTime)
                SELECT i, RPAD(CONCAT('row-',i),64,'x'), MOD(i,1000), i, '2026-12-01 08:00:00'
                FROM (SELECT 1 + a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n AS i
                      FROM s209_digit a CROSS JOIN s209_digit b CROSS JOIN s209_digit c
                      CROSS JOIN s209_digit d CROSS JOIN s209_digit e) src
                WHERE i <= {rowsPerTable}
                """);
        }
        await ExecuteAsync(mysql, "DROP TABLE s209_digit");

        // The same indexed source query is issued on the same connection in idle and under load.
        await ProbeSourceAsync(mysql);
        var idle = new List<double>();
        for (var i = 0; i < 30; i++)
        {
            idle.Add(await ProbeSourceAsync(mysql));
            await Task.Delay(20);
        }
        var measurements = new List<object>();
        foreach (var workerCount in new[] { 1, 2 })
        {
            await using var shadow = await PgTestDatabase.CreateAsync();
            var db = await CliCommandTests.PrepareAsync(shadow);
            var service = new RequestService(db, new ControlStore(db));
            var ids = new List<Guid>();
            foreach (var table in tables)
            {
                ids.Add(await QueueAsync(shadow, source, "run", table, "--mode", "incremental", "--key", table));
            }

            var timer = Stopwatch.StartNew();
            await using var first = StartWorker(shadow, source, $"s209-capacity-{workerCount}-a", batchSize: 1_000);
            await using var second = workerCount == 2
                ? StartWorker(shadow, source, "s209-capacity-2-b", batchSize: 1_000)
                : null;
            using var processA = Process.GetProcessById(first.Id);
            using var processB = second is null ? null : Process.GetProcessById(second.Id);
            Process[] processes = processB is null ? [processA] : [processA, processB];
            var peakBytes = new long[processes.Length];
            var peakSumBytes = 0L;
            var loaded = new List<double>();
            var results = Task.WhenAll(ids.Select(id => SuccessAsync(service, id)));
            do
            {
                loaded.Add(await ProbeSourceAsync(mysql));
                var sum = 0L;
                for (var i = 0; i < processes.Length; i++)
                {
                    processes[i].Refresh();
                    var rss = processes[i].WorkingSet64;
                    peakBytes[i] = Math.Max(peakBytes[i], rss);
                    sum += rss;
                }
                peakSumBytes = Math.Max(peakSumBytes, sum);
                await Task.WhenAny(results, Task.Delay(50));
            }
            while (!results.IsCompleted);

            var cases = await results;
            var drainMs = timer.Elapsed.TotalMilliseconds;
            Assert.All(cases, run =>
            {
                Assert.Equal(rowsPerTable, run.Batches.Sum(b => b.InsertedRows));
                Assert.Equal(rowsPerTable, run.Batches.Max(b => b.CheckpointAfter));
                Assert.Equal(0, run.Batches.Sum(b => b.QuarantinedRows));
            });
            var usedWorkers = cases.SelectMany(run => run.Attempts).Select(a => a.WorkerInstance).Distinct().Count();
            Assert.Equal(workerCount, usedWorkers);
            await using var target = await shadow.OpenAsync();
            var keyCount = 0;
            foreach (var table in tables)
            {
                var sourceRows = await MirrorRowsAsync(mysql, $"SELECT ID,Name,Amount,Flag,ReportTime FROM {table} ORDER BY ID");
                var targetRows = await MirrorRowsAsync(target,
                    $"SELECT id,name,amount,flag,reporttime FROM legacy_mirror.{table} ORDER BY id");
                Assert.Equal(sourceRows, targetRows);
                keyCount += targetRows.Count;
            }
            Assert.Equal(rowsPerTable * tables.Length, keyCount);
            measurements.Add(new
            {
                workers = usedWorkers, slotsPerWorker = 1, batchSize = 1_000,
                rows = keyCount, drainMs, rowsPerSecond = keyCount / (drainMs / 1000),
                sourceQuery = Latency(loaded), peakBytes, peakSumBytes, requests = cases.Select(Ledger).ToArray(),
            });
        }
        Evidence("capacity", new { rowsPerTable, tables, idleSourceQuery = Latency(idle), measurements });
    }

    private static async Task<double> ProbeSourceAsync(MySqlConnection source)
    {
        await using var query = source.CreateCommand();
        query.CommandText = "SELECT SUM(Amount) FROM s209_capacity_a WHERE ID BETWEEN 101 AND 500";
        var timer = Stopwatch.StartNew();
        var sum = await query.ExecuteScalarAsync();
        Assert.Equal(120200m, Convert.ToDecimal(sum));
        return timer.Elapsed.TotalMilliseconds;
    }

    private static object Latency(List<double> samples)
    {
        samples.Sort();
        return new { samples = samples.Count, p50Ms = samples[(samples.Count - 1) / 2],
            p95Ms = samples[(int)Math.Ceiling(samples.Count * 0.95) - 1], maxMs = samples[^1] };
    }
}
