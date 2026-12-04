using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Hosting;
using MySqlConnector;
using XsBigData.Contracts.Control;
using XsBigData.Migrator;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Cli;
using XsBigData.Migrator.Security;

// S1-02/S1-11 运维 CLI:与 Web 共用同一套应用命令;run 默认等待终态并保留原请求编号。
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();

CliArguments input;
try
{
    input = CliArguments.Parse(args);
}
catch (ArgumentException ex)
{
    Console.Error.WriteLine(ex.Message);
    return 1;
}

var command = input.Command;
var flags = input.Flags;
var positionals = input.Targets;
var selectAction = positionals.FirstOrDefault() ?? "show";
var readOnly = command is "list" or "requests" or "result" or "snapshot-result" or "cdc-status" || (command == "select" && selectAction == "show");
var writes = command is "cdc" or "run" or "cancel" or "history" or "map" or "seed-catalog" or "replay-quarantine" or "census"
    || (command == "select" && selectAction is "add" or "remove");

var roleConnection = readOnly ? configuration["Control:Cli:QueryConnectionString"]
    : writes ? configuration["Control:Cli:WriteConnectionString"] : null;
if (!string.IsNullOrWhiteSpace(roleConnection))
{
    configuration["Control:ConnectionString"] = roleConnection;
}

var cliBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
cliBuilder.Services.AddLogging(b => b.AddSimpleConsole(o => o.SingleLine = true)
    .AddConsole(o => o.LogToStandardErrorThreshold = LogLevel.Trace));
cliBuilder.Services.AddControlCore(configuration);
cliBuilder.ConfigureContainer(new DefaultServiceProviderFactory(
    new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true }));
using var host = cliBuilder.Build();
var provider = host.Services;

var db = provider.GetRequiredService<ControlDatabase>();
var requests = provider.GetRequiredService<RequestService>();
var importer = provider.GetRequiredService<LegacyImportService>();
var jobs = provider.GetRequiredService<JobConfigurationService>();
var actor = new ActorContext(configuration["Control:Cli:Actor"]
    ?? flags.GetValueOrDefault("--actor") ?? Environment.GetEnvironmentVariable("XSBIGDATA_ACTOR") ?? "cli",
    writes ? ActorRole.Operator : ActorRole.Viewer);
var submissions = new SubmissionCommands(requests, jobs, actor, input);

try
{
    return command switch
    {
        "help" or "--help" => Help(),
        "migrate" => await MigrateAsync(),
        "import-legacy" => await ImportLegacyAsync(),
        "confirm-legacy-stop" => await ConfirmLegacyStopAsync(),
        "export-control" => await ExportControlAsync(),
        "cdc" or "run" or "map" or "history" or "seed-catalog" or "replay-quarantine" or "census" => await submissions.SubmitAsync(),
        "result" => await submissions.ResultAsync(ParseRequestId()),
        "snapshot-result" => await ReadSnapshotAsync(),
        "cdc-status" => await ReadCdcAsync(),
        "cancel" => await CancelAsync(),
        "list" when flags.ContainsKey("--limit") && !flags.ContainsKey("--db") => await ListRequestsAsync(),
        "list" => await ListSourceAsync(),
        "requests" => await ListRequestsAsync(),
        "select" when selectAction == "show" => await ShowSelectionAsync(),
        "select" when selectAction is "add" or "remove" => await ChangeSelectionAsync(selectAction),
        "select" => UnknownSelection(selectAction),
        _ => Help(),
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
    Console.Error.WriteLine(JsonSerializer.Serialize(new ControlProblem("error", ExceptionRedactor.Redact(ex.Message)), ControlContract.Json));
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
          run [<表或管道> ...] [--key K] [--mode M] [--no-wait] [--wait 秒] [--json]
                                          按输入顺序提交，缺省使用已选作业
          map | history [--limit N] | seed-catalog | replay-quarantine | census
                                          提交并默认等待终态
          run <表> --mode reconcile --from-id N --to-id N
                                          核对键区间并补齐目标缺行
          result <请求号>                 按原编号查询尝试/批次/结果
          snapshot-result <批次号>        查看快照或补读的依赖与分段对账
          cdc <表名> [<表名> ...] [--every 30s] [--new-source-epoch]
                                          提交同一 MySQL 源事务的多表镜像
          cdc-status [<作业键>]           查看实际策略、位点和积压
          cancel <请求号>                 取消排队或请求批次边界取消
          list [--db <库名>]               老库表目录
          select show                     当前作业清单
          select add <表或序号>[,...] [--every 30m] [--mode auto|full|incremental] [--new-source-epoch]
          select remove <表或序号>[,...]   移出清单并保留历史
          requests [--limit N]            最近请求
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

async Task<int> ReadCdcAsync()
{
    Console.WriteLine(await new MirrorCdcReports(db).GetAsync(positionals.FirstOrDefault()));
    return 0;
}

async Task<int> ReadSnapshotAsync()
{
    var id = ParseRequestId();
    var report = await new MirrorSnapshotReports(db).GetAsync(id)
        ?? throw new ControlException(ControlErrors.NotFound, $"找不到已提交的快照批次:{id:D}");
    Console.WriteLine(report);
    return 0;
}

async Task<int> CancelAsync()
{
    var result = await requests.CancelAsync(actor, ParseRequestId());
    Console.WriteLine(JsonSerializer.Serialize(result, ControlContract.Json));
    return 0;
}

async Task<int> ListSourceAsync()
{
    var (databaseName, primaryDatabase, tables) = await ReadSourceAsync(flags.GetValueOrDefault("--db"));
    var selected = string.Equals(databaseName, primaryDatabase, StringComparison.Ordinal)
        ? (await jobs.ListAsync()).Where(job => job.Kind == "mirror" && job.SourceTable is not null)
            .Select(job => job.SourceTable!).ToHashSet(StringComparer.Ordinal)
        : new HashSet<string>(StringComparer.Ordinal);
    Console.WriteLine($"\n老库 {databaseName} 表清单(共 {tables.Count} 张):\n");
    LegacyCatalog.Print(tables, selected);
    return 0;
}

async Task<(string Database, string PrimaryDatabase, List<LegacyTableInfo> Tables)> ReadSourceAsync(string? databaseOverride)
{
    var options = provider.GetRequiredService<ControlOptions>();
    if (string.IsNullOrWhiteSpace(options.LegacyMySqlConnectionString))
    {
        throw new ControlException(ControlErrors.Invalid, "缺少 MySQL 源目录连接串");
    }

    var connection = new MySqlConnectionStringBuilder(options.LegacyMySqlConnectionString);
    var primaryDatabase = string.IsNullOrEmpty(connection.Database) ? options.LegacySensorDatabase : connection.Database;
    var database = databaseOverride ?? primaryDatabase;
    if (string.IsNullOrWhiteSpace(database))
    {
        throw new ControlException(ControlErrors.Invalid, "请指定源库名: list --db <库名>");
    }

    await using var mysql = new MySqlConnection(connection.ConnectionString);
    await mysql.OpenAsync();
    return (database, primaryDatabase, await LegacyCatalog.ListTablesAsync(mysql, database));
}

async Task<int> ChangeSelectionAsync(string action)
{
    var targets = positionals.Skip(1)
        .SelectMany(token => token.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)).ToArray();
    if (targets.Length == 0)
    {
        Console.Error.WriteLine("缺少表名或序号:select add <序号或表名(逗号分隔)> [--every 30m]");
        return 1;
    }

    var selected = action == "add";
    var every = selected ? flags.GetValueOrDefault("--every") : null;
    var interval = every is null ? (int?)null : checked((int)Math.Max(1, SyncJobConfig.ParseEvery(every).TotalSeconds));
    var mode = flags.GetValueOrDefault("--mode") ?? "auto";
    if (mode is not ("auto" or "full" or "incremental"))
    {
        mode = "auto";
    }

    var catalogTargets = targets.Where(target => !SubmissionCommands.IsBuiltIn(target)).ToArray();
    var tables = CliNameResolver.NeedsCatalog(catalogTargets) ? (await ReadSourceAsync(null)).Tables : null;
    var spelling = CliNameResolver.Resolve(catalogTargets, tables);
    var index = 0;
    var names = targets.Select(target => SubmissionCommands.IsBuiltIn(target) ? target : spelling[index++]).ToArray();
    var definitions = names.Select(name => SubmissionCommands.Definition(name, mode, interval)).ToArray();
    for (var i = 0; i < definitions.Length; i++)
    {
        var changed = await jobs.SetSelectionAsync(actor, definitions[i], selected, interval, flags.ContainsKey("--new-source-epoch"));
        var name = names[i];
        Console.WriteLine(selected ? $"  + {name} 周期 {every ?? "(仅手动)"} 模式 {mode}"
            : changed ? $"  - {name}" : $"  = {name}(作业库中不存在,忽略)");
    }

    Console.WriteLine("已写入作业库(PostgreSQL):daemon 与网页「作业配置」页即时同源可见");
    return 0;
}

async Task<int> ShowSelectionAsync()
{
    var selected = await jobs.ListAsync();
    if (selected.Count == 0)
    {
        Console.WriteLine("作业库为空。用法:select add <序号或表名> [--every 30m] [--mode auto]");
        return 0;
    }

    foreach (var job in selected)
    {
        var every = job.Enabled ? $"{job.IntervalSeconds}s" : "(仅手动)";
        var table = job.Kind == "sensor-pipeline" ? job.JobKey : job.SourceTable ?? job.JobKey;
        Console.WriteLine($"  {table,-40} 周期 {every,-12} 模式 {job.Mode}{(job.Enabled ? "" : "  [停用]")}");
    }

    Console.WriteLine($"\n  共 {selected.Count} 条(真源:PostgreSQL 控制作业库)");
    return 0;
}

async Task<int> ListRequestsAsync()
{
    var limit = flags.TryGetValue("--limit", out var raw) && int.TryParse(raw, out var parsed) ? parsed : 50;
    var items = await requests.ListRecentAsync(limit);
    Console.WriteLine(JsonSerializer.Serialize(items, ControlContract.Json));
    return 0;
}

Guid ParseRequestId() => Guid.TryParse(positionals.FirstOrDefault(), out var id)
    ? id
    : throw new ControlException(ControlErrors.Invalid, "缺少或非法的请求编号");

static int UnknownSelection(string command)
{
    Console.Error.WriteLine($"未知子命令:{command}(支持 show / add / remove)");
    return 1;
}
