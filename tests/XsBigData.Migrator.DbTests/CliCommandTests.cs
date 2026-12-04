using System.Diagnostics;
using System.Text.Json;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed class CliCommandTests
{
    [Fact]
    public async Task LegacySelection_PreservesOutputAndHistory_WithScopedDatabaseRoles()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        await using var mysql = await MySqlTestDatabase.CreateAsync();
        await mysql.CreateMirrorTableAsync("mirror_test");
        await PrepareAsync(pg);

        var unknown = await CliAsync(pg, mysql, "--cli", "unknown-verb");
        Assert.Equal(0, unknown.ExitCode);
        Assert.Contains("select show", unknown.Output);
        Assert.Empty(unknown.Error);
        var empty = await CliAsync(pg, mysql, "run");
        Assert.Equal(0, empty.ExitCode);
        Assert.Contains("作业库为空", empty.Output);
        Assert.Empty(empty.Error);

        var list = await CliAsync(pg, mysql, "list", "--db", mysql.DatabaseName);
        Assert.Equal(0, list.ExitCode);
        Assert.Contains("mirror_test", list.Output);
        Assert.Empty(list.Error);
        var add = await CliAsync(pg, mysql, "select", "add", "1", "--mode", "incremental");
        Assert.Equal(0, add.ExitCode);
        Assert.Contains("+ mirror_test 周期 (仅手动) 模式 incremental", add.Output);
        Assert.Empty(add.Error);
        var show = await CliAsync(pg, mysql, "select", "show");
        Assert.Equal(0, show.ExitCode);
        Assert.Contains("模式 incremental", show.Output);
        Assert.Contains("共 1 条", show.Output);

        var queued = await CliAsync(pg, mysql, "run", "--no-wait", "--key", "selection", "--json");
        Assert.Equal(0, queued.ExitCode);
        var request = Decode<RequestAccepted>(queued.Output);
        var remove = await CliAsync(pg, mysql, "select", "remove", "mirror_test");
        Assert.Equal(0, remove.ExitCode);
        Assert.Contains("- mirror_test", remove.Output);
        var removed = await CliAsync(pg, mysql, "select", "show");
        Assert.Contains("作业库为空", removed.Output);
        var result = await CliAsync(pg, mysql, "result", request.RequestId.ToString("D"));
        Assert.Equal(3, result.ExitCode);
        Assert.Equal("mirror/mirror_test", Decode<RequestView>(result.Output).JobKey);
        Assert.Equal(1, (await CliAsync(pg, mysql, "select", "add")).ExitCode);
    }

    [Fact]
    public async Task CliGroup_ClaimsInInputOrder_AndStopsAfterFailedChild_WithDurableResult()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        var db = await PrepareAsync(pg);
        var store = new ControlStore(db);
        var worker = new WorkerLease(db, store, new ControlOptions { ConnectionString = pg.ConnectionString });
        string[] args = ["run", "second", "first", "third", "--json", "--key", "group-1", "--mode", "incremental"];

        var timedOut = await CliAsync(pg, null, [.. args, "--wait", "0"]);
        Assert.Equal(3, timedOut.ExitCode);
        Assert.Contains("wait-timeout", timedOut.Error);
        var accepted = Decode<RequestAccepted>(timedOut.Output);
        var replay = await CliAsync(pg, null, [.. args, "--no-wait"]);
        Assert.Equal(0, replay.ExitCode);
        Assert.Equal(accepted.RequestId, Decode<RequestAccepted>(replay.Output).RequestId);
        var conflict = await CliAsync(pg, null, "run", "first", "second", "--key", "group-1", "--json", "--no-wait");
        Assert.Equal(2, conflict.ExitCode);

        var first = Assert.IsType<ClaimedRequest>(await worker.ClaimAsync());
        Assert.Equal("mirror/second", first.JobKey);
        Assert.Equal("incremental", first.Mode);
        Assert.Null(await worker.ClaimAsync());
        Assert.True(await worker.FinishAsync(first, AttemptStatus.Succeeded, null));
        var second = Assert.IsType<ClaimedRequest>(await worker.ClaimAsync());
        Assert.Equal("mirror/first", second.JobKey);
        Assert.True(await worker.FinishAsync(second, AttemptStatus.Failed, "fixture rejected"));
        Assert.Null(await worker.ClaimAsync());

        var result = await CliAsync(pg, null, "result", accepted.RequestId.ToString("D"));
        Assert.Equal(1, result.ExitCode);
        Assert.Empty(result.Error);
        var group = Decode<RequestGroupView>(result.Output);
        Assert.Equal(new[] { "mirror/second", "mirror/first", "mirror/third" }, group.Children.Select(child => child.JobKey));
        Assert.Equal(new[] { "succeeded", "failed", "canceled" }, group.Children.Select(child => child.Status));
        Assert.Contains("fixture rejected", group.Children[1].LastError);
    }

    [Theory]
    [InlineData("map", "$map")]
    [InlineData("seed-catalog", "$seed-catalog")]
    [InlineData("replay-quarantine", "$replay-quarantine")]
    [InlineData("history", "$history")]
    [InlineData("census", "$census")]
    public async Task BuiltIns_SubmitThroughCli_AndReachWorkerLease(string command, string key)
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        var db = await PrepareAsync(pg);
        var result = command == "history"
            ? await CliAsync(pg, null, command, "--limit", "12", "--no-wait")
            : await CliAsync(pg, null, command, "--no-wait");
        Assert.Equal(0, result.ExitCode);
        Assert.Empty(result.Output);
        Assert.Contains("请求编号", result.Error);
        var worker = new WorkerLease(db, new ControlStore(db), new ControlOptions { ConnectionString = pg.ConnectionString });
        var claim = Assert.IsType<ClaimedRequest>(await worker.ClaimAsync());
        Assert.Equal(key, claim.JobKey);
        if (command == "history")
        {
            Assert.Equal(12, claim.Parameters.GetProperty("limit").GetInt64());
            Assert.Equal(2, (await CliAsync(pg, null, command, "--limit", "abc")).ExitCode);
        }
    }

    internal static async Task<ControlDatabase> PrepareAsync(PgTestDatabase pg)
    {
        var db = new ControlDatabase(pg.ConnectionString);
        await db.MigrateAsync();
        await using var conn = await pg.OpenAsync();
        await using var roles = new NpgsqlCommand(
            await File.ReadAllTextAsync(Path.Combine(RepoRoot(), "scripts", "control", "roles.sql")), conn);
        await roles.ExecuteNonQueryAsync();
        return db;
    }

    internal static async Task<(int ExitCode, string Output, string Error)> CliAsync(
        PgTestDatabase pg, MySqlTestDatabase? mysql, params string[] args)
    {
        var configuration = Directory.GetParent(AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar))!.Name;
        var path = Path.Combine(RepoRoot(), "src", "XsBigData.Migrator.Cli", "bin", configuration, "net10.0", "XsBigData.Migrator.Cli.dll");
        var info = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        info.ArgumentList.Add(path);
        foreach (var arg in args)
        {
            info.ArgumentList.Add(arg);
        }

        info.Environment["Control__ConnectionString"] = "test CLI must use its scoped connection";
        info.Environment["Control__Cli__Actor"] = "s202-test";
        info.Environment["Control__Cli__QueryConnectionString"] =
            new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Options = "-c role=migrator_query" }.ConnectionString;
        info.Environment["Control__Cli__WriteConnectionString"] =
            new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Options = "-c role=migrator_cli" }.ConnectionString;
        info.Environment["Control__LegacyMySqlConnectionString"] = mysql?.ConnectionString ?? "";
        using var process = Process.Start(info)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        try
        {
            await process.WaitForExitAsync(timeout.Token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
            throw;
        }
        return (process.ExitCode, await output, await error);
    }

    private static T Decode<T>(string output) => JsonSerializer.Deserialize<T>(output, ControlContract.Json)!;

    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "XsBigData.Migrator.slnx")))
            {
                return dir.FullName;
            }
        }

        throw new DirectoryNotFoundException("找不到迁移器仓库");
    }
}
