using System.Security.Claims;
using XsBigData.Contracts;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MudBlazor.Services;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator;
using XsBigData.Migrator.Components;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Services;

// 老库 → PG18 迁移/定期同步服务(方案:document/Migrator-Blazor改造方案-2026-09-02.md;
// 不带参数启动 = 服务模式:Blazor 网页 + SyncDaemonService 常驻;--cli <动词> = 无人值守 CLI 模式)
//
// S2-08 过渡版本:--relay-only 只运行旧阀门转发(不启动 Web、ETL、手动队列)。
// 停旧 daemon 后用它维持唯一设备回执通道;旧 relay 的 advisory lock 保证与旧进程/其他副本互斥。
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
        Console.WriteLine("用法:--cli <动词> [--limit N](无参数启动为服务模式;动词示例:sync/cleanup 等见作业配置)");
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

// ---- 服务模式:Blazor Web App + 常驻 daemon(Windows 服务注册 sc create XsBigData.Migrator binPath= "<exe>") ----
builder.Services.AddRazorComponents()
    .AddInteractiveServerComponents();
builder.Services.AddCascadingAuthenticationState();
builder.Services.AddHttpContextAccessor();
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
    .AddCookie(o =>
    {
        o.Cookie.Name = "XsMigrator.Auth";
        o.LoginPath = "/login";
        o.AccessDeniedPath = "/";
        o.ExpireTimeSpan = TimeSpan.FromHours(8);
        o.SlidingExpiration = true;
        // 安全审查:显式收紧 Cookie 传输策略(HTTPS 部署下防明文/跨站携带)
        o.Cookie.SameSite = SameSiteMode.Strict;
        o.Cookie.HttpOnly = true;
        // C-P1-4:与主项目 xsbigdata/server 一致——非 Development 强制 Secure,防 Cookie 明文/跨站携带;
        // 纯 HTTP 内网部署可配 Migrator:CookieSecure=none 退回,不留 SameAsRequest 的模糊态
        o.Cookie.SecurePolicy = (config["Migrator:CookieSecure"]?.ToLowerInvariant()) switch
        {
            "always" => CookieSecurePolicy.Always,
            "none" => CookieSecurePolicy.None,
            _ => builder.Environment.IsDevelopment() ? CookieSecurePolicy.None : CookieSecurePolicy.Always,
        };
        // 安全审查 L-3(2026-09-10):会话回查——账号删除即踢、角色调整即刻生效(与 API 侧 SessionValidator 对齐)
        o.Events.OnValidatePrincipal = SessionValidator.ValidateAsync;
    });
builder.Services.AddAuthorizationBuilder()
    .AddPolicy(AppPolicies.Viewer, p => p.RequireAuthenticatedUser()
        .RequireClaim(AppClaimTypes.Role, "viewer", "operator"))
    .AddPolicy(AppPolicies.Operator, p => p.RequireAuthenticatedUser()
        .RequireClaim(AppClaimTypes.Role, "operator"));
builder.Services.AddMudServices();

// SQLite(Migrator 私有:users/audit_log/sync_jobs)—— EnsureCreated,无迁移
// C-P1-9:库文件固定放部署目录(AppContext.BaseDirectory),部署目录通常仅管理员/服务账户可写;
// 迁移路径需同步搬迁已有 migrator.db,风险大于收益,维持原位
// 审查 N-12:核心装配(SQLite 工厂/JobStore/Options/同步引擎/daemon/时间源)与服务模式共用 MigratorStartup 单源
builder.Services.AddMigratorCore(config);
// 审查 N-15:标准健康检查语义——/health 携带同步新鲜度检查,PG 不可达 → 503(此前恒 200,
// 探针/LB 无法区分"同步真挂了"与"一切正常")
builder.Services.AddHealthChecks()
    .AddCheck<SyncFreshnessHealthCheck>("sync-freshness", tags: ["ready"]);
// S-4:登录 IP 维度限流(进程内存态,与 JobStore 同为单例)
builder.Services.AddSingleton<LoginAttemptGuard>();
builder.Services.AddScoped<AccountService>();
builder.Services.AddScoped<AuditService>();
builder.Services.AddSingleton<SyncOverviewService>();
// daemon 挂成 HostedService(单例本体已由核心注册)
builder.Services.AddHostedService(sp => sp.GetRequiredService<SyncDaemonService>());
// 阀门命令独立高频转发:新库 control_logs → 老库控制日志 → 采集机执行结果回写
builder.Services.AddHostedService<ValveCommandRelayService>();
// ManualRunner 随电路注册:只做授权校验与投递;实际执行由 ManualSyncWorker 在后台队列消费(C-P0-4)
builder.Services.AddScoped<ManualRunner>();
builder.Services.AddSingleton<ManualSyncQueue>();
builder.Services.AddHostedService<ManualSyncWorker>();
builder.Services.AddWindowsService();

// C-P1-5:Data Protection 密钥持久化到公共数据目录,重启/重发布后 Cookie 与 antiforgery 不失效
// (Windows 服务多为 LocalSystem/NetworkService,ProgramData 全机可读、服务账户可写;不再散落在临时目录)
var dataProtectionBuilder = builder.Services.AddDataProtection()
    .SetApplicationName("XsBigData.Migrator")
    .PersistKeysToFileSystem(new DirectoryInfo(Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
        "XsBigData.Migrator", "DataProtection-Keys")));
// 安全审查 H-3(2026-09-10):自定义持久化位置后框架不再自动加密密钥文件,而该密钥环保护着
// XsMigrator.Auth 会话 Cookie 与 antiforgery 令牌——明文落盘时本机任意低权限账户读到即可
// 离线伪造合法会话、绕过登录。Windows 单机部署用 DPAPI 做静态加密(仅本机/本服务账户可解),
// 与主项目 xsbigdata/server 同口径;首次启用后旧明文密钥不可解属预期(存量会话一次性失效,重新登录即可),
// 密钥目录 ACL 收敛到服务账户与纳入备份属部署动作,见 README。
if (OperatingSystem.IsWindows())
{
    dataProtectionBuilder.ProtectKeysWithDpapi();
}
else
{
    // 安全审查 M3(2026-09-12):非 Windows 部署此前密钥环恒明文落盘(位于全机可读的
    // ProgramData),本机任意低权限账户读到即可离线伪造会话 Cookie/绕过 antiforgery。
    // 与 API 侧同口径:配置 Migrator:DataProtection:CertificatePath(+可选 Password)即用
    // X.509 证书静态加密;未配置证书时由下方权限校验 fail-fast(生产)兜底
    var certPath = config["Migrator:DataProtection:CertificatePath"];
    if (!string.IsNullOrWhiteSpace(certPath))
    {
        var cert = System.Security.Cryptography.X509Certificates.X509CertificateLoader.LoadPkcs12FromFile(
            certPath, config["Migrator:DataProtection:CertificatePassword"]);
        dataProtectionBuilder.ProtectKeysWithCertificate(cert);
    }

    VerifyUnixSensitiveFilePermissions(builder.Environment);
}

// 审查 M-1(补全 MIG-NET-12 的修复意图):Configure<ForwardedHeadersOptions> 必须注册在 builder.Build() 之前——
// Build() 生成容器后再追加注册,容器不感知,配置会静默失效(曾导致独立 Nginx 部署下 X-Forwarded-* 被忽略:
// HTTPS 跳转死循环、审计 IP 全落代理 IP、IP 维度限流退化成全站一个桶)。
// 默认只信任本机回环代理;独立 Nginx 部署须显式声明 Forwarded:KnownProxies(代理 IP 列表)/
// Forwarded:KnownNetworks(CIDR 列表),配置写错直接启动失败(fail fast),不带病运行(与主项目同口径)
builder.Services.Configure<ForwardedHeadersOptions>(o =>
{
    o.ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto;
    foreach (var proxy in config.GetSection("Forwarded:KnownProxies").GetChildren())
    {
        if (!System.Net.IPAddress.TryParse(proxy.Value, out var ip))
        {
            throw new InvalidOperationException($"Forwarded:KnownProxies 含无效 IP:{proxy.Path} = {proxy.Value}");
        }

        o.KnownProxies.Add(ip);
    }

    foreach (var network in config.GetSection("Forwarded:KnownNetworks").GetChildren())
    {
        // .NET 10:ForwardedHeadersOptions.KnownIPNetworks + System.Net.IPNetwork(旧 KnownNetworks/HttpOverrides.IPNetwork 已过时)
        if (!System.Net.IPNetwork.TryParse(network.Value, out var net))
        {
            throw new InvalidOperationException($"Forwarded:KnownNetworks 含无效 CIDR:{network.Path} = {network.Value}");
        }

        o.KnownIPNetworks.Add(net);
    }
});

// 审查 M-3:AllowedHosts 缺失或为 * 时 HostFiltering 不设防(Host 头攻击面:缓存投毒、链接构造)。
// 本服务可触发同步、可看运维数据,生产环境禁止以 * 运行:直接启动失败,由运维写入实际访问主机名/IP 清单
if (!builder.Environment.IsDevelopment() && config["AllowedHosts"] is null or "*")
{
    throw new InvalidOperationException(
        "AllowedHosts 未显式配置:请在 appsettings.json 写入实际访问主机名/IP 清单(分号分隔,如 \"localhost;127.0.0.1;192.168.1.10\")");
}

// 安全审查 M-4(2026-09-10):反代漏配信任范围时转发头被忽略——审计 IP 全落代理、
// 登录限流(IP 维度)退化为全站一个桶。与 AllowedHosts 同款 fail-closed:生产必须显式
// 声明代理 IP/CIDR(本机回环代理已被框架默认信任,显式写出即可),或以
// Forwarded:AllowNoProxy=true 确认直连部署,不允许静默漏配(与主项目同口径)
if (!builder.Environment.IsDevelopment()
    && !config.GetValue("Forwarded:AllowNoProxy", false)
    && !config.GetSection("Forwarded:KnownProxies").GetChildren().Any()
    && !config.GetSection("Forwarded:KnownNetworks").GetChildren().Any())
{
    throw new InvalidOperationException(
        "Forwarded:KnownProxies/KnownNetworks 均未配置:反代部署下限流与审计将退化为全站一个桶。"
        + "请在 appsettings.Production.json 声明代理 IP/CIDR 列表(本机 Nginx 填 127.0.0.1);"
        + "确为无代理直连部署则置 Forwarded:AllowNoProxy=true。");
}

var app = builder.Build();

// 安全审查 H-4(2026-09-10):环境防呆(与主项目 S-3 同口径)。Development 下本服务的安全默认值
// 全部失效(Cookie SecurePolicy=None、无 HSTS、无 HTTPS 跳转、AllowedHosts 校验被跳过)——
// 部署侧用 Migrator:EnforceProductionEnvironment=true 声明"这是生产",环境却被污染成 Development
// 时直接启动失败,不再静默带病运行;启动打印实际环境留痕,便于运维核对
if (app.Environment.IsDevelopment() && config.GetValue("Migrator:EnforceProductionEnvironment", false))
{
    throw new InvalidOperationException(
        "S-3 防呆触发:配置已声明 Migrator:EnforceProductionEnvironment=true(生产部署),"
        + "但进程环境是 Development——Cookie 不带 Secure、无 HSTS、无 Host 头校验。"
        + "请清除 DOTNET_ENVIRONMENT 或改为 Production 后重启;本地开发请勿设置该开关。");
}
app.Logger.LogInformation("XsBigData.Migrator 以 {Environment} 环境启动", app.Environment.EnvironmentName);
if (app.Environment.IsDevelopment())
{
    app.Logger.LogWarning("正处于 Development 环境:Cookie 无 Secure、无 HSTS/Host 校验,切勿对生产流量开放!");
}

// 审查 2026-09-08 B-4:过滤/重放时间上界由分区视野派生(视野+1 个月安全带),从 Options 取值接线
MigratorStartup.WireCrossProcessContracts(app.Services);

// SQLite 建表(幂等)+ 作业种子:sync-jobs.json 若存在则导入一次,否则播种 $sensorReadings
await EnsureSqliteReadyAsync(app.Services.GetRequiredService<IDbContextFactory<MigratorDbContext>>());
await app.Services.GetRequiredService<JobStore>().EnsureSeededAsync();
// 安全审查 M3 修正(2026-09-12):首次部署时 migrator.db 在上方才创建——启动前的那次校验
// 会因文件不存在而跳过,默认 umask(常为 644:组/其他可读)建出的库要等下次重启才被拦;
// 建库后立即复检,首次部署即 fail-fast
if (!OperatingSystem.IsWindows())
{
    VerifyUnixSensitiveFilePermissions(app.Environment);
}

// C-P1-4:传输安全(照抄主项目模式:非 Development 默认 HSTS + HTTPS 跳转,须在静态文件/认证之前;
// 纯 HTTP 内网部署用 Migrator:UseHsts=false / RequireHttps=false 显式关闭)
app.UseForwardedHeaders();

if (config.GetValue("Migrator:UseHsts", !builder.Environment.IsDevelopment()))
{
    app.UseHsts();
}

if (config.GetValue("Migrator:RequireHttps", !builder.Environment.IsDevelopment()))
{
    app.UseHttpsRedirection();
}

app.UseStaticFiles();
app.UseAuthentication();
app.UseAuthorization();
app.UseAntiforgery();

// 审查 N-15(2026-09-10):/health 改标准健康检查——Healthy=200,Unhealthy=503(默认映射),
// 响应体保留小写 status 字段与各检查明细;状态语义由 SyncFreshnessHealthCheck 判定
// (PG 不可达=unhealthy,连败>0 或数据停滞=degraded,未配置作业=healthy)
app.MapHealthChecks("/health", new HealthCheckOptions
{
    // 安全审查 M-12(2026-09-10):检查明细(PG 不可达原因/连败作业名/数据停滞时长)此前对匿名
    // 开放,可辅助踩点——收敛为仅已认证的运维查看者可见;匿名探针/LB 只回状态(503 语义不受影响)
    ResponseWriter = async (ctx, report) =>
        await ctx.Response.WriteAsJsonAsync(new
        {
            status = report.Status.ToString().ToLowerInvariant(),
            checks = ctx.User.Identity?.IsAuthenticated == true
                ? report.Entries.Select(e => (object)new
                {
                    name = e.Key,
                    status = e.Value.Status.ToString().ToLowerInvariant(),
                    description = e.Value.Description,
                })
                : Array.Empty<object>(),
        }),
});

// ---- 认证端点(原生表单 POST,响应未启动 → SignInAsync 合法;交互电路内不能签发 Cookie) ----
// 登录表单为无 JS 的原生 HTML form,每个端点显式挂 RequireAntiforgeryToken(开启校验,审查 L-6:
// 旧注释称"显式关闭"系过时口径);Cookie 实际 SameSite=Strict(C-P1-4),表单 POST 携带页面下发token。
app.MapPost("/auth/setup", async (HttpRequest request, AccountService accounts) =>
{
    // 初始化完成后关闭该端点:防止攻击者在部署后抢占/探测 setup 表单
    if (!await accounts.NeedsAdminSetupAsync())
    {
        return Results.NotFound();
    }

    // 安全审查 M6(2026-09-12):非表单 POST 此前会因 ReadFormAsync 抛 InvalidOperationException
    // 变成 500——登录/初始化端点是外部可直接触达的面,按 400 拒绝并保持审计口径
    if (!request.HasFormContentType)
    {
        return Results.BadRequest(new { error = "请求必须为表单提交" });
    }

    var form = await request.ReadFormAsync();
    var (ok, error) = await accounts.InitializeAdminAsync(
        form["username"].ToString(), form["displayName"].ToString(), form["password"].ToString());
    if (!ok)
    {
        return Results.Redirect($"/login?error={Uri.EscapeDataString(error)}");
    }

    var user = await accounts.FindUserAsync(form["username"].ToString());
    if (user is not null)
    {
        await accounts.IssueCookieAsync(user);
    }

    return Results.Redirect("/");
}).WithMetadata(new RequireAntiforgeryTokenAttribute());

app.MapPost("/auth/login", async (HttpRequest request, AccountService accounts) =>
{
    // 安全审查 M6(2026-09-12):非表单 POST 回 400 而非 500(同 /auth/setup)
    if (!request.HasFormContentType)
    {
        return Results.BadRequest(new { error = "请求必须为表单提交" });
    }

    var form = await request.ReadFormAsync();
    var (ok, error) = await accounts.LoginAsync(form["username"].ToString(), form["password"].ToString());
    if (!ok)
    {
        return Results.Redirect($"/login?error={Uri.EscapeDataString(error)}");
    }

    var user = await accounts.FindUserAsync(form["username"].ToString());
    if (user is not null)
    {
        await accounts.IssueCookieAsync(user);
    }

    return Results.Redirect("/");
}).WithMetadata(new RequireAntiforgeryTokenAttribute());

// 登出要求已认证,防第三方页面强制登出;审查 MIG-NET-14:改 POST + antiforgery——状态变更不走 GET,
// 未来 Cookie 策略调整(如 Lax)也不会重新引入跨站强制登出;前端以原生 form 提交(MainLayout)。
// 安全审查 M-2(2026-09-10):MainLayout 已真正改为原生 form POST——此前 NavigateTo('/auth/logout',
// forceLoad) 发整页 GET,被 RequireAntiforgeryToken 以 405 拒绝,登出按钮完全失效
app.MapPost("/auth/logout", async (HttpContext http, AccountService accounts, AuditService audit) =>
{
    var userId = Guid.TryParse(http.User.FindFirst(ClaimTypes.NameIdentifier)?.Value, out var uid) ? (Guid?)uid : null;
    var username = http.User.FindFirst(AppClaimTypes.Username)?.Value ?? "?";
    await audit.WriteAsync(userId, "登出", username);
    await accounts.SignOutAsync();
    return Results.Redirect("/login");
})
.WithMetadata(new RequireAntiforgeryTokenAttribute())
.RequireAuthorization();

app.MapRazorComponents<App>()
    .AddInteractiveServerRenderMode();
app.Run();
return;

// ---- 基础设施 ----
/// <summary>
/// 安全审查 M3(2026-09-12):非 Windows 生产部署的敏感文件权限校验(fail-fast,不带病运行)。
/// DataProtection 密钥目录(保护会话 Cookie/antiforgery,含未加密证书路径时的明文密钥)与
/// migrator.db(users 表 BCrypt 哈希 + audit_log)若对组/其他用户可读,本机任意账户即可
/// 离线伪造会话或拖库——直接拒绝启动,给出可执行的修复指引;未配置证书加密时密钥为明文,
/// 权限是唯一防线。Windows 走 DPAPI + ACL(README 清单),不在此校验。
/// M3 修正(2026-09-12):判定收紧为"group/other 不得持有任何权限位"(读/写/执行)——
/// 可读=拖库/伪造会话,可写=密钥注入篡改,目录可执行=遍历已知名件;即强制属主 700/600。
/// </summary>
static void VerifyUnixSensitiveFilePermissions(IWebHostEnvironment env)
{
    if (env.IsDevelopment())
    {
        return; // 开发机(如 WSL 本地调试)不做权限强制
    }

    string[] targets =
    [
        Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
            "XsBigData.Migrator", "DataProtection-Keys"),
        Path.Combine(AppContext.BaseDirectory, "migrator.db"),
    ];
    foreach (var target in targets)
    {
        var mode = Directory.Exists(target) ? new DirectoryInfo(target).UnixFileMode
            : File.Exists(target) ? File.GetUnixFileMode(target)
            : (UnixFileMode?)null;
        if (mode is not { } m)
        {
            continue; // 尚未创建(如首次部署的 keys 目录由框架懒创建);migrator.db 建库后有二次复检
        }

        const UnixFileMode forbiddenToOthers =
            UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute
            | UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;
        if ((m & forbiddenToOthers) != 0)
        {
            throw new InvalidOperationException(
                $"敏感文件权限过宽:{target}(当前 {m})对组/其他用户开放了权限位。"
                + "请收敛权限后重启:密钥目录 chmod 700、migrator.db chmod 600(属主限定服务账户);"
                + "或配置 Migrator:DataProtection:CertificatePath 启用证书静态加密。");
        }
    }
}

/// <summary>
/// SQLite 作业库就绪(服务模式与 CLI 模式共用,技术债清单 3.1):建库(幂等)/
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
