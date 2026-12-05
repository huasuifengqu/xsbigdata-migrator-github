using System.Data.Common;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

[Collection("S3-01 replica")]
public sealed partial class EtlCutoverRehearsalTests
{
    private const string Old = "s301_legacy_etl";
    private const string Worker = "s301_worker";
    private const string Web = "s301_web";
    private const string Cli = "s301_cli";
    private const string Relay = "s301_transition";
    private const string OldPassword = "Sandbox-legacy-operator-S3!01";
    private static readonly string[] NewRoles = [Worker, Web, Cli];
    private static readonly string[] FrozenRoles = [Old, .. NewRoles];
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(60);
    private static readonly string Configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
    private static readonly string Repo = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../../.."));
    private static string Container => Environment.GetEnvironmentVariable("XSBIGDATA_S301_PG_CONTAINER") ?? "";
    private static string RollbackBinary => Environment.GetEnvironmentVariable("XSBIGDATA_S301_LEGACY_BIN") ?? "";
    public static bool IsConfigured => Container.StartsWith("xsb-s301-pg-", StringComparison.Ordinal) &&
        Directory.Exists(Environment.GetEnvironmentVariable("XSBIGDATA_S301_EVIDENCE")) && Directory.Exists(RollbackBinary);

    private sealed record CommandResult(int Exit, string Output, string Error)
    {
        public void RequireSuccess() => Assert.True(Exit == 0, $"{Output}\n{Error}");
    }

    private static async Task<CommandResult> CommandAsync(string file, IEnumerable<string> arguments,
        IReadOnlyDictionary<string, string>? environment = null)
    {
        var info = new ProcessStartInfo(file) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        foreach (var argument in arguments) { info.ArgumentList.Add(argument); }
        if (environment is not null)
        {
            foreach (var (key, value) in environment) { info.Environment[key] = value; }
        }
        using var process = Process.Start(info)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(Deadline);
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
        return new(process.ExitCode, await output, await error);
    }

    private static string HostDll(string name) =>
        Path.Combine(Repo, "src", $"XsBigData.Migrator.{name}", "bin", Configuration, "net10.0", $"XsBigData.Migrator.{name}.dll");

    private static string Login(string connection, string role, string password) =>
        new NpgsqlConnectionStringBuilder(connection) { Username = role, Password = password, Pooling = false }.ConnectionString;

    private static async Task CreateRolesAsync(NpgsqlConnection conn, string password)
    {
        foreach (var role in FrozenRoles.Append(Relay))
        {
            await ExecuteAsync(conn, $"DROP ROLE IF EXISTS {role}");
            await ExecuteAsync(conn, $"CREATE ROLE {role} {(role == Old || role == Relay ? "LOGIN" : "NOLOGIN")} PASSWORD '{password}'");
        }
        await ExecuteAsync(conn, $"""
            ALTER DATABASE "{conn.Database}" OWNER TO {Old};
            ALTER SCHEMA legacy_mirror OWNER TO {Old};
            ALTER TABLE public.alert_events OWNER TO {Old};
            GRANT SELECT, REFERENCES ON public.sensors TO {Old};
            GRANT SELECT, INSERT, UPDATE ON public.sensor_readings TO {Old};
            GRANT SELECT, UPDATE ON public.control_logs,public.control_devices TO {Relay};
            """);
    }

    private static async Task GrantNewRolesAsync(NpgsqlConnection conn)
    {
        await ExecuteAsync(conn, $"""
            GRANT migrator_worker TO {Worker};
            GRANT migrator_web TO {Web};
            GRANT migrator_cli, migrator_query TO {Cli};
            """);
    }

    private static string CopyLegacyHost(string dir, bool rollback = false)
    {
        Directory.CreateDirectory(dir);
        var compiled = rollback ? RollbackBinary : Path.Combine(Repo, "bin", Configuration, "net10.0");
        foreach (var file in Directory.EnumerateFiles(compiled).Where(file =>
            file.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) ||
            file.EndsWith(".deps.json", StringComparison.OrdinalIgnoreCase) ||
            file.EndsWith(".runtimeconfig.json", StringComparison.OrdinalIgnoreCase)))
        {
            File.Copy(file, Path.Combine(dir, Path.GetFileName(file)));
        }
        foreach (var file in Directory.EnumerateFiles(Path.Combine(compiled, "runtimes"), "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(dir, Path.GetRelativePath(compiled, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
        return Path.Combine(dir, "XsBigData.Migrator.dll");
    }

    private static Dictionary<string, string> LegacyEnvironment(string legacy, string pg, string mysql) => new()
    {
        ["ConnectionStrings__Default"] = pg, ["ConnectionStrings__LegacyMySql"] = mysql,
        ["Migrator__BatchSize"] = "2", ["Migrator__OtlpEndpoint"] = "",
        ["Migrator__JobsPath"] = Path.Combine(Path.GetDirectoryName(legacy)!, "fixture-no-seed.json"),
    };

    private static async Task LegacyAsync(string host, string pg, string mysql, params string[] args)
    {
        var result = await CommandAsync("dotnet", [host, "--cli", .. args], LegacyEnvironment(host, pg, mysql));
        result.RequireSuccess();
    }

    private static async Task<CommandResult> CliAsync(string pg, string mysql, params string[] args)
    {
        return await CommandAsync("dotnet", [HostDll("Cli"), .. args], new Dictionary<string, string>
        {
            ["Control__ConnectionString"] = pg, ["Control__LegacyMySqlConnectionString"] = mysql,
            ["Control__Cli__WriteConnectionString"] = "", ["Control__Cli__QueryConnectionString"] = "",
            ["Control__Cli__Actor"] = "s301-operator",
        });
    }

    private static async Task<Guid> QueueAsync(string pg, string mysql, params string[] args)
    {
        var result = await CliAsync(pg, mysql, [.. args, "--json", "--no-wait"]);
        result.RequireSuccess();
        return JsonSerializer.Deserialize<RequestAccepted>(result.Output, ControlContract.Json)!.RequestId;
    }

    private static WorkerProcessHarness StartWorker(string pg, MySqlTestDatabase mysql, string name,
        string? faultDir = null, bool cdc = false, string? sourceConnection = null)
    {
        var env = new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = pg,
            ["Control__LegacyMySqlConnectionString"] = sourceConnection ?? mysql.ConnectionString,
            ["Control__LegacySensorDatabase"] = mysql.DatabaseName,
            ["Control__Cdc__ConnectionString"] = cdc ? mysql.ConnectionString : "",
            ["Control__WorkerInstanceId"] = name,
            ["Control__MigrateOnStart"] = "false",
            ["Control__LeaseSeconds"] = faultDir is null ? "30" : "3",
            ["Control__HeartbeatSeconds"] = "1",
            ["Control__ClaimPollSeconds"] = "1",
            ["Control__BatchSize"] = "2",
            ["Control__OverlapIds"] = "0",
        };
        if (faultDir is not null)
        {
            env["XSBIGDATA_TEST_FAULT_POINT"] = "after-commit";
            env["XSBIGDATA_TEST_FAULT_MODE"] = "pause";
            env["XSBIGDATA_TEST_FAULT_DIR"] = faultDir;
        }
        return WorkerProcessHarness.Start(WorkerEndToEndTests.LocateWorker(), name, env);
    }

    private static async Task WriteAccessAsync(string db, string phase, bool expectedSuccess = true)
    {
        var result = await PsqlAsync(db, "etl-write-access.sql",
            $"db={db}", $"old_roles={Old}", $"new_roles={string.Join(',', NewRoles)}", $"phase={phase}");
        if (expectedSuccess) { result.RequireSuccess(); }
        else { Assert.NotEqual(0, result.Exit); }
    }

    private static async Task<CommandResult> PsqlAsync(string db, string file, params string[] variables)
    {
        Assert.True(IsConfigured);
        var sql = $"/tmp/s301-{file}";
        (await CommandAsync("docker", ["cp", Path.Combine(Repo, "deploy", "sql", file), $"{Container}:{sql}"])).RequireSuccess();
        return await CommandAsync("docker", ["exec", Container, "psql", "-X", "-U", "postgres", "-d", db,
            .. variables.SelectMany(value => new[] { "-v", value }), "-f", sql]);
    }

    private static string[] Fence(string db) => ["--database", db, "--roles", string.Join(',', FrozenRoles)];

    private static async Task<RequestView> SuccessAsync(RequestService service, Guid id)
    {
        var view = await WorkerEndToEndTests.WaitTerminalAsync(service, id, Deadline);
        Assert.True(view.Status == "succeeded", $"{view.Status} {view.LastError}");
        return view;
    }

    private static async Task WaitAsync(Func<Task<bool>> action, string error)
    {
        using var deadline = new CancellationTokenSource(Deadline);
        while (!await action())
        {
            Assert.False(deadline.IsCancellationRequested, error);
            await Task.Delay(100);
        }
    }

    private static async Task ExecuteAsync(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(DbConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task RejectLoginAsync(string connection)
    {
        await using var client = new NpgsqlConnection(connection);
        var rejected = await Assert.ThrowsAsync<PostgresException>(async () => await client.OpenAsync());
        Assert.Equal("28000", rejected.SqlState);
    }

    private static async Task<string> BackupAsync(string db, string privateDirectory, string name)
    {
        Assert.True(IsConfigured);
        var remote = $"/tmp/{name}-{Guid.NewGuid():N}.dump";
        var local = Path.Combine(privateDirectory, name + ".dump");
        (await CommandAsync("docker", ["exec", Container, "pg_dump", "-U", "postgres", "-Fc", "-d", db, "-f", remote])).RequireSuccess();
        (await CommandAsync("docker", ["cp", $"{Container}:{remote}", local])).RequireSuccess();
        Assert.True(new FileInfo(local).Length > 0);
        return local;
    }

    private static async Task RestoreAsync(string db, string file)
    {
        var remote = $"/tmp/xsb-restore-{Guid.NewGuid():N}.dump";
        (await CommandAsync("docker", ["cp", file, $"{Container}:{remote}"])).RequireSuccess();
        (await CommandAsync("docker", ["exec", Container, "pg_restore", "--exit-on-error", "-U", "postgres", "-d", db, remote])).RequireSuccess();
    }

    private static string Fingerprint(string file) => Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(file)));

    private static void Evidence(string name, object result) =>
        File.WriteAllText(Path.Combine(Environment.GetEnvironmentVariable("XSBIGDATA_S301_EVIDENCE")!, name + ".json"),
            JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true }));

    private static MigratorDbContext Sqlite(string path)
    {
        var builder = new SqliteConnectionStringBuilder { DataSource = path, Pooling = false, Mode = SqliteOpenMode.ReadWrite };
        return new MigratorDbContext(new DbContextOptionsBuilder<MigratorDbContext>().UseSqlite(builder.ConnectionString).Options);
    }

    private static async Task AddViewerAsync(NpgsqlConnection pg, Guid id)
    {
        await using var cmd = new NpgsqlCommand("""
            WITH account AS (
                INSERT INTO control.app_user (user_id,username,display_name,role,password_hash)
                VALUES ($1,'s301-viewer','接管后新增', 'viewer', $2)
                RETURNING user_id
            )
            INSERT INTO control.audit_log (user_id,action,detail)
            SELECT user_id,'S3-01 新增账号','合成验收记录' FROM account
            """, pg);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(BCrypt.Net.BCrypt.HashPassword("Sandbox-viewer-S3!01", workFactor: 4));
        await cmd.ExecuteNonQueryAsync();
    }
}

[CollectionDefinition("S3-01 replica", DisableParallelization = true)]
public sealed class EtlCutoverRehearsalCollection;
