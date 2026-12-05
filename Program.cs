using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using XsBigData.Migrator;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Services;

// 老库 → PG18 迁移/定期同步服务(方案:document/Migrator-Blazor改造方案-2026-09-02.md)。
//
// 2026-12 内置 Web 控制台退役:网页已由 src/XsBigData.Migrator.Web(MudBlazor)承接,
// 根应用只保留两个入口:
//   --cli <动词>   无人值守 CLI(读写身份由连接串决定)
//   --relay-only  过渡版本:只运行旧阀门转发(不启动 ETL/手动队列/网页)
if (args.Any(arg => string.Equals(arg, "--relay-only", StringComparison.Ordinal)))
{
    var relayBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
    {
        Args = args.Where(arg => !string.Equals(arg, "--relay-only", StringComparison.Ordinal)).ToArray(),
        ContentRootPath = AppContext.BaseDirectory,
    });
    relayBuilder.Services.AddHostedService<ValveCommandRelayService>();
    using var relayHost = relayBuilder.Build();
    await relayHost.RunAsync();
    return;
}

// 仅用于加载配置(appsettings + 环境变量 + 命令行):本宿主不再构建 Web 应用。
var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;

var jobsPath = config["Migrator:JobsPath"] ?? SyncJobConfig.DefaultPath;

// ---- 动词分发(轻量手写解析:动词 + --flags) ----
// 审查 MIG-NET-09:显式处理 --cli 前缀(旧实现"verb == \"--cli\""是不可达死分支——
// --cli 本身以 - 开头不会成为 verb;--cli 单独运行会意外落入服务模式)
if (args.Length > 0 && args[0] == "--cli")
{
    args = [.. args.Skip(1)];
    if (args.All(a => a.StartsWith('-')))
    {
        Console.WriteLine("用法:--cli <动词> [--limit N](当前发行版无内置网页;动词示例:sync/cleanup 等见作业配置)");
        return;
    }
}

var verb = args.FirstOrDefault(a => !a.StartsWith('-'));
var flags = ParseFlags(args);

if (verb is not null and not "daemon")
{
    NpgsqlConnection? cliLock = null;
    try
    {
        // M-4:动词表化——分发、锁需求与帮助摘要收进 CliVerbs 单一真源,新增动词不再改本骨架
        var verbDef = CliVerbs.Find(verb);
        if (verbDef is null)
        {
            Environment.ExitCode = CliHandlers.PrintHelp();
            return;
        }

        // C-P1-2:写共享 PG 资源(map/history/run 等共用 staging 表与水位表)的动词,
        // 先取与 daemon/手动触发同一把会话级 advisory lock,防 CLI 与服务端并发 TRUNCATE staging
        if (verbDef.NeedsLock)
        {
            cliLock = await TryAcquireCliLockAsync();
            if (cliLock is null)
            {
                Console.Error.WriteLine("✗ 已有同步进程持有 advisory lock,为避免并发写共享表,本次 CLI 执行放弃");
                Environment.ExitCode = 1;
                return;
            }
        }

        // 审查 N-12(2026-09-09):CLI 与服务模式共用 AddMigratorCore 装配单源,不再各写一套;
        // ValidateScopes/ValidateOnBuild 使装配缺失/循环在 CLI 启动期硬失败
        var cliBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        cliBuilder.Services.AddLogging(b => b.AddSimpleConsole(o => o.SingleLine = true));
        cliBuilder.Services.AddMigratorCore(config);
        cliBuilder.ConfigureContainer(new DefaultServiceProviderFactory(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true }));
        using var cliHost = cliBuilder.Build();
        var cliServices = cliHost.Services;
        MigratorStartup.WireCrossProcessContracts(cliServices);

        // P-3:固定 schema 只在 CLI 动词开始时引导一次,不再在各动词/管道入口重复执行
        await using (var bootstrapPg = await Db.OpenPgAsync(config))
        {
            await SchemaBootstrap.EnsureAllAsync(
                bootstrapPg, default,
                cliServices.GetRequiredService<SensorReadingPipeline>(),
                cliServices.GetRequiredService<ILogger<SyncDaemonService>>());
        }

        // 技术债清单 3.1(B-9):CLI 作业配置与 daemon/网页同一真源(SQLite 作业表)
        await EnsureSqliteReadyAsync(cliServices.GetRequiredService<IDbContextFactory<MigratorDbContext>>());
        // 安全审查 M3 修正(2026-09-12):migrator.db 含旧账号 BCrypt 哈希与审计,
        // 建库后立即复检权限,首次生成即 fail-fast(网页退役不影响该落盘数据)。
        if (!OperatingSystem.IsWindows())
        {
            VerifyUnixSensitiveFilePermissions(builder.Environment);
        }

        var cliStore = cliServices.GetRequiredService<JobStore>();
        await cliStore.EnsureSeededAsync();

        Environment.ExitCode = await verbDef.Handler(new CliContext(
            config, args, jobsPath, flags, cliStore,
            cliServices.GetRequiredService<MirrorSync>(),
            cliServices.GetRequiredService<SensorReadingPipeline>(),
            cliServices.GetRequiredService<CensusImporter>(),
            cliServices.GetRequiredService<CatalogSeeder>(),
            cliServices.GetRequiredService<SyncDaemonService>()));
    }
    catch (Exception ex)
    {
        // C-P2-12:CLI 顶层不能只打 Message——输出完整异常(含 InnerException 链与堆栈)到控制台与本地日志,否则根因被吞
        var detail = FormatCliException(ex);
        Console.Error.WriteLine($"✗ {detail}");
        try
        {
            var logDir = Path.Combine(AppContext.BaseDirectory, "logs");
            Directory.CreateDirectory(logDir);
            File.WriteAllText(
                Path.Combine(logDir, $"cli-error-{XsBigData.Migrator.Infrastructure.BeijingClock.Now:yyyyMMdd-HHmmss}.log"),
                $"{XsBigData.Migrator.Infrastructure.BeijingClock.Now:yyyy-MM-dd HH:mm:ss} 动词 {verb}\n{detail}");
        }
        catch (Exception logEx)
        {
            Console.Error.WriteLine($"(错误日志写入失败:{logEx.Message})");
        }

        Environment.ExitCode = 1;
    }
    finally
    {
        // 会话锁随连接关闭自动释放
        if (cliLock is not null)
        {
            await cliLock.DisposeAsync();
        }
    }

    return;
}

// 无参数/daemon:内置 Web 已退役,不再启动常驻网页与定时 daemon。
Console.Error.WriteLine(
    "内置 Web 控制台已退役:根应用仅支持 --cli <动词> [--flags] 或 --relay-only(过渡阀门转发)。"
    + "网页请使用 XsBigData.Migrator.Web。");
Environment.ExitCode = 2;

// ---- 基础设施 ----
/// <summary>
/// 安全审查 M3(2026-09-12):非 Windows 部署的敏感文件权限校验(fail-fast,不带病运行)。
/// migrator.db(users 表 BCrypt 哈希 + audit_log)若对组/其他用户可读,本机任意账户即可拖库;
/// 判定收紧为"group/other 不得持有任何权限位"——可读=拖库,可写=篡改。Windows 走 ACL,不在此校验。
/// </summary>
static void VerifyUnixSensitiveFilePermissions(IWebHostEnvironment env)
{
    if (env.IsDevelopment())
    {
        return; // 开发机(如 WSL 本地调试)不做权限强制
    }

    var target = Path.Combine(AppContext.BaseDirectory, "migrator.db");
    var mode = File.Exists(target) ? File.GetUnixFileMode(target) : (UnixFileMode?)null;
    if (mode is not { } current)
    {
        return; // 尚未创建(首次部署的 migrator.db 由上面的 EnsureSqliteReadyAsync 生成后复检)
    }

    const UnixFileMode forbiddenToOthers =
        UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute
        | UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;
    if ((current & forbiddenToOthers) != 0)
    {
        throw new InvalidOperationException(
            $"敏感文件权限过宽:{target}(当前 {current})对组/其他用户开放了权限位。"
            + "请收敛权限后重启:chmod 600 migrator.db(属主限定服务账户)。");
    }
}

/// <summary>
/// SQLite 作业库就绪(CLI 模式):建库(幂等)/
/// S-5 幂等补"至多一个 operator"partial unique index/P-9 存量库幂等补 Mode 列/
/// C-P1-8 WAL + busy_timeout(journal_mode 持久化在库文件,设一次长期生效;busy_timeout 让
/// CLI 与运行中的 daemon 并发读写不再因写锁立即失败)。
/// </summary>
static async Task EnsureSqliteReadyAsync(IDbContextFactory<MigratorDbContext> factory)
{
    await using var db = await factory.CreateDbContextAsync();
    await db.Database.EnsureCreatedAsync();
    // 审查 S-5:EnsureCreated 只在建库时生成索引,已有库幂等补建同名 partial unique index,
    // 保证存量部署同样获得"至多一个 operator"的数据库级防线
    await db.Database.ExecuteSqlRawAsync(
        """CREATE UNIQUE INDEX IF NOT EXISTS "IX_user_Role" ON "user" ("Role") WHERE "Role" = 'operator'""");
    // 审查 P-9:存量库幂等补 Mode 列(SQLite 的 ADD COLUMN 无 IF NOT EXISTS,先查 pragma 再补)
    var conn = db.Database.GetDbConnection();
    if (conn.State != System.Data.ConnectionState.Open)
    {
        await conn.OpenAsync();
    }

    bool hasModeColumn;
    await using (var check = conn.CreateCommand())
    {
        check.CommandText = "SELECT COUNT(*) FROM pragma_table_info('sync_job') WHERE name = 'Mode'";
        hasModeColumn = Convert.ToInt64(await check.ExecuteScalarAsync()) > 0;
    }

    if (!hasModeColumn)
    {
        await db.Database.ExecuteSqlRawAsync(
            """ALTER TABLE "sync_job" ADD COLUMN "Mode" TEXT NOT NULL DEFAULT 'auto'""");
    }

    await using var pragma = conn.CreateCommand();
    pragma.CommandText = "PRAGMA journal_mode=WAL; PRAGMA busy_timeout=10000;";
    await pragma.ExecuteScalarAsync();
}

/// <summary>格式化 CLI 异常(C-P2-12):完整堆栈 + 显式展开 InnerException 链,避免根因藏在内层异常里被吞。
/// 输出前经 ExceptionRedactor 脱敏(S-7):连接串凭据不落盘/不上控制台。</summary>
static string FormatCliException(Exception ex)
{
    var lines = new List<string> { ex.ToString() }; // ToString 自带类型/消息/堆栈
    var inner = ex.InnerException;
    var depth = 1;
    while (inner is not null)
    {
        lines.Add($"  [内层异常 {depth}] {inner.GetType().FullName}: {inner.Message}\n  {inner.StackTrace}");
        inner = inner.InnerException;
        depth++;
    }

    return ExceptionRedactor.Redact(string.Join(Environment.NewLine, lines));
}
/// <summary>CLI 动词的会话级 advisory lock(与 daemon/手动触发共用锁键),返回 null = 已被占用。</summary>
async Task<NpgsqlConnection?> TryAcquireCliLockAsync()
{
    var connectionString = config.GetConnectionString("Default");
    if (string.IsNullOrWhiteSpace(connectionString))
    {
        return null;
    }

    var connection = new NpgsqlConnection(connectionString);
    try
    {
        await connection.OpenAsync();
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT pg_try_advisory_lock($1)";
        cmd.Parameters.AddWithValue(SyncDaemonService.DaemonLockKey);
        if ((bool)(await cmd.ExecuteScalarAsync())!)
        {
            return connection;
        }
    }
    catch
    {
        // 审查 MIG-10:抢锁路径任何异常(Open/执行)都要释放连接,不得只顾"未抢到"分支
        await connection.DisposeAsync();
        throw;
    }

    await connection.DisposeAsync();
    return null;
}

static Dictionary<string, string> ParseFlags(string[] args)
{
    var flags = new Dictionary<string, string>();
    for (var i = 0; i < args.Length; i++)
    {
        if (!args[i].StartsWith("--", StringComparison.Ordinal) || i + 1 >= args.Length)
        {
            continue;
        }

        flags[args[i]] = args[i + 1];
        i++;
    }

    return flags;
}
