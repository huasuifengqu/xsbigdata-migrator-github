using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;

// S1-02/S1-11 运维 CLI:与 Web 共用同一套应用命令;run 默认等待终态并保留原请求编号。
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();

await using var provider = new ServiceCollection()
    .AddLogging(b => b.AddSimpleConsole(o => o.SingleLine = true))
    .AddControlCore(configuration)
    .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

var db = provider.GetRequiredService<ControlDatabase>();
var requests = provider.GetRequiredService<RequestService>();
var importer = provider.GetRequiredService<LegacyImportService>();

var command = args.FirstOrDefault(a => !a.StartsWith('-')) ?? "help";
var flags = ParseFlags(args);
var positionals = Positionals(args, command);
var actor = new ActorContext(flags.GetValueOrDefault("--actor")
    ?? Environment.GetEnvironmentVariable("XSBIGDATA_ACTOR") ?? "cli", ActorRole.Operator);

try
{
    return command switch
    {
        "help" or "--help" => Help(),
        "migrate" => await MigrateAsync(),
        "import-legacy" => await ImportLegacyAsync(),
        "confirm-legacy-stop" => await ConfirmLegacyStopAsync(),
        "export-control" => await ExportControlAsync(),
        "run" => await RunAsync(),
        "result" => await ResultAsync(),
        "cancel" => await CancelAsync(),
        "list" => await ListAsync(),
        _ => Unknown(command),
    };
}
catch (ControlException ex)
{
    Console.Error.WriteLine(JsonSerializer.Serialize(new ControlProblem(ex.Code, ex.Message), ControlContract.Json));
    return ex.Code switch
    {
        ControlErrors.Forbidden or ControlErrors.Invalid or ControlErrors.Conflict => 2,
        ControlErrors.NotFound => 4,
        ControlErrors.Unavailable => 5,
        _ => 1,
    };
}
catch (Exception ex)
{
    Console.Error.WriteLine(JsonSerializer.Serialize(new ControlProblem("error", ex.Message), ControlContract.Json));
    return 1;
}

int Help()
{
    Console.WriteLine("""
        XsBigData.Migrator CLI(控制面)
          migrate                         执行控制库迁移并打印版本
          import-legacy --sqlite <路径> [--tables a,b]
                                          导入旧账号/审计/作业/水位/旧运行(幂等)
          confirm-legacy-stop             确认旧写入方退出,legacy-running → interrupted
          export-control --out <路径>     导出切换后配置/用户/待执行请求摘要(无凭据)
          run <作业键> [--key K] [--mode M] [--limit N] [--no-wait] [--wait 秒]
                                          提交并默认等待终态;输出请求编号
          result <请求号>                 按原编号查询尝试/批次/结果
          cancel <请求号>                 取消排队或请求批次边界取消
          list [--limit N]                最近请求
        连接:ConnectionStrings__Default / Control__LegacyMySqlConnectionString
        """);
    return 0;
}

async Task<int> MigrateAsync()
{
    var version = await db.MigrateAsync();
    Console.WriteLine(JsonSerializer.Serialize(new { migrated = true, version }, ControlContract.Json));
    return 0;
}

async Task<int> ImportLegacyAsync()
{
    var sqlite = flags.GetValueOrDefault("--sqlite")
        ?? throw new ControlException(ControlErrors.Invalid, "缺少 --sqlite <migrator.db>");
    var tables = flags.GetValueOrDefault("--tables")?.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    var report = await importer.ImportAsync(sqlite, tables);
    Console.WriteLine(JsonSerializer.Serialize(report, ControlContract.Json));
    return 0;
}

async Task<int> ConfirmLegacyStopAsync()
{
    var count = await importer.ConfirmLegacyStoppedAsync();
    Console.WriteLine(JsonSerializer.Serialize(new { interrupted = count }, ControlContract.Json));
    return 0;
}

async Task<int> ExportControlAsync()
{
    var output = flags.GetValueOrDefault("--out")
        ?? throw new ControlException(ControlErrors.Invalid, "缺少 --out <路径>");
    var report = await importer.ExportAsync();
    await File.WriteAllTextAsync(output, report.Json);
    Console.WriteLine(JsonSerializer.Serialize(new
    {
        report.Users, report.Jobs, report.Checkpoints, report.PendingRequests, output,
    }, ControlContract.Json));
    return 0;
}

async Task<int> RunAsync()
{
    var jobKey = positionals.FirstOrDefault()
        ?? throw new ControlException(ControlErrors.Invalid, "缺少作业键:run <作业键>");
    var key = flags.GetValueOrDefault("--key") ?? $"cli-{Guid.NewGuid():N}";
    long? limit = flags.TryGetValue("--limit", out var raw) && long.TryParse(raw, out var parsed) ? parsed : null;
    var accepted = await requests.SubmitAsync(actor, new SubmitRequest(
        jobKey, key,
        Mode: flags.GetValueOrDefault("--mode"),
        Limit: limit), TriggerSource.Cli);
    Console.WriteLine(JsonSerializer.Serialize(accepted, ControlContract.Json));
    if (flags.ContainsKey("--no-wait"))
    {
        return 0;
    }

    var waitSeconds = flags.TryGetValue("--wait", out var waitRaw) && int.TryParse(waitRaw, out var wait) ? wait : 300;
    var deadline = DateTime.UtcNow.AddSeconds(waitSeconds);
    while (DateTime.UtcNow < deadline)
    {
        var view = await requests.GetAsync(accepted.RequestId);
        if (view is null)
        {
            return 4;
        }

        if (view.Status is "succeeded" or "failed" or "canceled")
        {
            Console.WriteLine(JsonSerializer.Serialize(view, ControlContract.Json));
            return view.Status == "succeeded" ? 0 : 1;
        }

        await Task.Delay(500);
    }

    Console.Error.WriteLine(JsonSerializer.Serialize(new ControlProblem(
        "wait-timeout", $"等待超时,请求仍可通过 result {accepted.RequestId} 查询"), ControlContract.Json));
    return 3;
}

async Task<int> ResultAsync()
{
    var id = ParseRequestId();
    var view = await requests.GetAsync(id);
    if (view is null)
    {
        throw new ControlException(ControlErrors.NotFound, $"请求不存在:{id}");
    }

    Console.WriteLine(JsonSerializer.Serialize(view, ControlContract.Json));
    return view.Status switch { "succeeded" => 0, "failed" => 1, "canceled" => 1, _ => 3 };
}

async Task<int> CancelAsync()
{
    var result = await requests.CancelAsync(actor, ParseRequestId());
    Console.WriteLine(JsonSerializer.Serialize(result, ControlContract.Json));
    return 0;
}

async Task<int> ListAsync()
{
    var limit = flags.TryGetValue("--limit", out var raw) && int.TryParse(raw, out var parsed) ? parsed : 50;
    var items = await requests.ListRecentAsync(limit);
    Console.WriteLine(JsonSerializer.Serialize(items, ControlContract.Json));
    return 0;
}

Guid ParseRequestId() => Guid.TryParse(positionals.FirstOrDefault(), out var id)
    ? id
    : throw new ControlException(ControlErrors.Invalid, "缺少或非法的请求编号");

static int Unknown(string command)
{
    Console.Error.WriteLine($"未知命令:{command}(运行 help 查看用法)");
    return 2;
}

static Dictionary<string, string> ParseFlags(string[] args)
{
    var flags = new Dictionary<string, string>(StringComparer.Ordinal);
    for (var i = 0; i < args.Length; i++)
    {
        if (!args[i].StartsWith("--", StringComparison.Ordinal))
        {
            continue;
        }

        if (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
        {
            flags[args[i]] = args[i + 1];
            i++;
        }
        else
        {
            flags[args[i]] = "true";
        }
    }

    return flags;
}

static List<string> Positionals(string[] args, string command)
{
    var after = args.SkipWhile(a => a != command).Skip(1).ToList();
    var result = new List<string>();
    for (var i = 0; i < after.Count; i++)
    {
        if (after[i].StartsWith("--", StringComparison.Ordinal))
        {
            if (i + 1 < after.Count && !after[i + 1].StartsWith("--", StringComparison.Ordinal))
            {
                i++;
            }

            continue;
        }

        result.Add(after[i]);
    }

    return result;
}
