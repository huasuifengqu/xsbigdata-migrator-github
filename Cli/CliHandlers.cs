using System.Security.Claims;
using MySqlConnector;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Services;

namespace XsBigData.Migrator;

/// <summary>CLI 动词处理器集(M-4:自 Program.cs 迁入;作业配置经 CliContext.Store 与 daemon/网页同源)。</summary>
internal static class CliHandlers
{
    /// <summary>CLI 身份:本机操作者视同 operator(JobStore 的授权兜底按同口径放行;审计字段 UpdatedBy 记 "cli")。</summary>
    internal static readonly ClaimsPrincipal CliOperator = new(
        new ClaimsIdentity(
            [new Claim(AppClaimTypes.Username, "cli"), new Claim(AppClaimTypes.Role, "operator")],
            authenticationType: "cli"));

    // list:列出老库表清单(行数/主键/增量能力/已选标记),--db 切换库仅作查看
    public static async Task<int> RunListAsync(CliContext ctx)
    {
        await using var mySql = await Db.OpenMySqlAsync(ctx.Config);
        var database = ctx.Flags.TryGetValue("--db", out var db) ? db : DefaultLegacyDatabase(ctx);
        var tables = await LegacyCatalog.ListTablesAsync(mySql, database);
        var selected = (await ctx.Store.ListAsync())
            .Where(j => j.Kind == "mirror" && j.SourceTable is not null)
            .Select(j => j.SourceTable!)
            .ToHashSet();
        Console.WriteLine($"\n老库 {database} 表清单(共 {tables.Count} 张):\n");
        LegacyCatalog.Print(tables, selected);
        return 0;
    }

    // select add/remove/show:管理作业真源(SQLite 作业表,技术债清单 3.1/B-9:
    // 与 daemon、网页「作业配置」页同库同源;sync-jobs.json 仅作为作业表为空时的首次播种导入)
    // add 的序号解析需连老库(C-P2-12)
    public static async Task<int> RunSelectAsync(CliContext ctx)
    {
        var rest = ctx.Args.SkipWhile(a => a != "select").Skip(1).ToList();
        var actionArg = rest.FirstOrDefault(a => !a.StartsWith('-')) ?? "show";

        switch (actionArg)
        {
            case "show":
            {
                var jobs = await ctx.Store.ListAsync();
                if (jobs.Count == 0)
                {
                    Console.WriteLine("作业库为空。用法:select add <序号或表名> [--every 30m] [--mode auto]");
                    return 0;
                }

                foreach (var job in jobs)
                {
                    var every = job.Enabled ? $"{job.IntervalSeconds}s" : "(仅手动)";
                    var table = job.Kind == "sensor-pipeline" ? job.Key : job.SourceTable ?? job.Key;
                    Console.WriteLine($"  {table,-40} 周期 {every,-12} 模式 {job.Mode}{(job.Enabled ? "" : "  [停用]")}");
                }

                Console.WriteLine($"\n  共 {jobs.Count} 条(真源:SQLite 作业库,daemon/网页同源即时可见)");
                return 0;
            }

            case "add" or "remove":
            {
                var items = rest.Skip(1).TakeWhile(a => !a.StartsWith('-'))
                    .SelectMany(t => t.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                    .ToList();
                if (items.Count == 0)
                {
                    Console.Error.WriteLine("缺少表名或序号:select add <序号或表名(逗号分隔)> [--every 30m]");
                    return 1;
                }

                var names = await ResolveNamesAsync(ctx, items);
                if (actionArg == "add")
                {
                    var every = ctx.Flags.TryGetValue("--every", out var e) ? e : null;
                    if (every is not null)
                    {
                        SyncJobConfig.ParseEvery(every); // 提前校验,坏周期直接报错
                    }

                    var mode = ctx.Flags.TryGetValue("--mode", out var m) ? m : "auto";
                    foreach (var name in names)
                    {
                        var key = MirrorSync.StateKey(name);
                        var existing = await ctx.Store.FindAsync(key);
                        var job = existing ?? new SyncJobEntity { Key = key, Kind = "mirror" };
                        job.SourceTable = name;
                        // --every 缺省 = 仅手动(Enabled=false,保留既有周期);给出则按秒固化
                        job.Enabled = every is not null || existing is { Enabled: true };
                        job.IntervalSeconds = every is not null
                            ? (int)Math.Max(1, SyncJobConfig.ParseEvery(every).TotalSeconds)
                            : job.IntervalSeconds;
                        job.Mode = mode;
                        await ctx.Store.SaveAsync(job, "cli", CliOperator);
                        Console.WriteLine($"  + {name} 周期 {every ?? "(仅手动)"} 模式 {mode}");
                    }
                }
                else
                {
                    foreach (var name in names)
                    {
                        var removed = await ctx.Store.DeleteAsync(MirrorSync.StateKey(name), "cli", CliOperator);
                        Console.WriteLine(removed ? $"  - {name}" : $"  = {name}(作业库中不存在,忽略)");
                    }
                }

                Console.WriteLine("已写入作业库(SQLite):daemon 与网页「作业配置」页即时同源可见");
                return 0;
            }

            default:
                Console.Error.WriteLine($"未知子命令:{actionArg}(支持 show / add / remove)");
                return 1;
        }
    }

    // run:立即执行一轮(默认全部已启用作业;可指定表名/特殊管道,忽略周期立即跑)
    // 技术债清单 3.1/B-9:作业清单改读作业真源(SQLite),网页上改的配置 CLI run 立即按新口径执行
    public static async Task<int> RunOnceAsync(CliContext ctx)
    {
        var targets = ctx.Args.SkipWhile(a => a != "run").Skip(1).TakeWhile(a => !a.StartsWith('-')).ToList();
        var storeJobs = (await ctx.Store.ListAsync()).Select(JobStore.ToRuntimeJob).ToList();
        var jobs = targets.Count > 0
            ? [.. targets.Select(t => storeJobs.FirstOrDefault(j => j.Table.Equals(t, StringComparison.OrdinalIgnoreCase))
                  ?? new SyncJob { Table = t, Mode = "auto" })]
            : storeJobs;
        // 命令行显式参数优先于作业库(仅本次运行,不回写)
        if (ctx.Flags.TryGetValue("--mode", out var cliMode))
        {
            foreach (var job in jobs)
            {
                job.Mode = cliMode;
            }
        }
        if (jobs.Count == 0)
        {
            Console.WriteLine("作业库为空:先 select add,或 run <表名> 直接指定");
            return 0;
        }

        // 审查 N-11/N-12:不再手工 new SyncDaemonService 传 null 依赖——run 动词借用容器装配的 daemon 单例
        var runner = ctx.Daemon;
        foreach (var job in jobs)
        {
            await runner.RunJobAsync(job, default);
        }

        return 0;
    }

    public static async Task<int> RunMapAsync(CliContext ctx)
    {
        await using var mySql = await Db.OpenMySqlAsync(ctx.Config);
        await using var pg = await Db.OpenPgAsync(ctx.Config);
        await ctx.Pipeline.MapDevicesAsync(mySql, pg, default);
        return 0;
    }

    // seed-catalog:老档案 → 台账九表幂等种子(只读 PG 镜像,不连老库)
    public static async Task<int> RunSeedCatalogAsync(CliContext ctx)
    {
        await using var pg = await Db.OpenPgAsync(ctx.Config);
        await ctx.Seeder.SeedAsync(pg, default);
        return 0;
    }

    // replay-quarantine:设备映射补齐后重放隔离读数(只读 PG,不连老库)
    public static async Task<int> RunReplayQuarantineAsync(CliContext ctx)
    {
        await using var pg = await Db.OpenPgAsync(ctx.Config);
        await ctx.Pipeline.ReplayQuarantineAsync(pg, default);
        return 0;
    }

    public static async Task<int> RunHistoryAsync(CliContext ctx)
    {
        long? limit = ctx.Flags.TryGetValue("--limit", out var l) && long.TryParse(l, out var n) ? n : null;
        await using var mySql = await Db.OpenMySqlAsync(ctx.Config);
        await using var pg = await Db.OpenPgAsync(ctx.Config);
        Console.WriteLine($"历史导入开始{(limit.HasValue ? $"(--limit {limit})" : "(全量)")}…");
        await ctx.Pipeline.ImportHistoryAsync(mySql, pg, limit, default);
        return 0;
    }

    public static async Task<int> RunCensusAsync(CliContext ctx)
    {
        await using var mySql = await Db.OpenMySqlAsync(ctx.Config);
        await using var pg = await Db.OpenPgAsync(ctx.Config);
        await ctx.Census.ImportAsync(mySql, pg, default);
        return 0;
    }

    public static int PrintHelp()
    {
        Console.WriteLine("""
            XsBigData.Migrator — 老库(MySQL 5.7)→ 新库(PG18)表迁移与定期同步

              不带参数启动 = 服务模式(网页 + 常驻 daemon;Windows 服务注册 sc create XsBigData.Migrator binPath= "<exe>")

              --cli list                    列出老库表(行数/主键/增量能力/已选标记;--db 可查看其他库)
              --cli select add <表|序号> [--every 30m] [--mode auto|full|incremental]
                                            把表加入定期同步(周期支持 30s/15m/2h/1d;写入 SQLite 作业库,daemon/网页即时同源)
              --cli select remove <表|序号> 移除
              --cli select show             查看已选作业(真源:SQLite 作业库)
              --cli run [<表|管道>...]      立即执行一轮(默认全部已选;忽略周期)
              --cli map                     老传感器编号 × 新台账自动映射(读写 legacy_device_map)
              --cli seed-catalog            台账种子:老档案(单位/地块/类别/型号/六类设备)→ 台账九表(幂等)
              --cli replay-quarantine       重放隔离读数(映射补齐后转入 sensor_readings,幂等)
              --cli history [--limit N]     一次性导入传感器历史(前置段 + copy2 主档,断点续传)
              --cli census                  普查数据一次性导入(yf_* 镜像中转 → census_* 幂等 upsert)

            内建特殊管道:$sensorReadings(活表增量 → sensor_readings)
            连接串:ConnectionStrings:Default(PG)/ ConnectionStrings:LegacyMySql(appsettings/环境变量)
            """);
        return 0;
    }

    // ---- 处理器共用辅助 ----

    private static string DefaultLegacyDatabase(CliContext ctx) => new MySqlConnectionStringBuilder(
        ctx.Config.GetConnectionString("LegacyMySql") ?? throw new InvalidOperationException("缺少 ConnectionStrings:LegacyMySql")).Database;

    /// <summary>序号(1 起,按 list 行数降序)与表名混合解析为表名清单。C-P2-12:逐项判断序号/表名,不再按整批是否有序号二选一。</summary>
    private static async Task<List<string>> ResolveNamesAsync(CliContext ctx, List<string> items)
    {
        // 仅在需要时连库:存在序号或需校验的普通表名;解析逻辑为纯函数,收在 CliNameResolver 便于单测
        List<LegacyTableInfo>? tables = null;
        if (CliNameResolver.NeedsCatalog(items))
        {
            await using var mySql = await Db.OpenMySqlAsync(ctx.Config);
            tables = await LegacyCatalog.ListTablesAsync(mySql, DefaultLegacyDatabase(ctx));
        }

        return CliNameResolver.Resolve(items, tables);
    }
}
