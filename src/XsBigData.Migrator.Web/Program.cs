using System.Net;
using Microsoft.AspNetCore.HttpOverrides;
using MudBlazor.Services;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.DataProtection;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Web;
using XsBigData.Migrator.Web.Components;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
builder.Services.AddRazorComponents().AddInteractiveServerComponents();
builder.Services.AddCascadingAuthenticationState();
builder.Services.AddMudServices();
builder.Services.Configure<ForwardedHeadersOptions>(options =>
{
    options.ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto;
    foreach (var proxy in builder.Configuration.GetSection("Forwarded:KnownProxies").GetChildren())
    {
        if (!IPAddress.TryParse(proxy.Value, out var address))
        {
            throw new InvalidOperationException($"{proxy.Path} 必须是代理的 IP 地址");
        }

        options.KnownProxies.Add(address);
    }

    foreach (var network in builder.Configuration.GetSection("Forwarded:KnownNetworks").GetChildren())
    {
        if (!System.Net.IPNetwork.TryParse(network.Value, out var range))
        {
            throw new InvalidOperationException($"{network.Path} 必须是代理的 CIDR 网段");
        }

        options.KnownIPNetworks.Add(range);
    }
});
builder.Services.AddSingleton<LoginAttemptGuard>();
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
    .AddCookie(options =>
    {
        options.Cookie.Name = "XsMigrator.Control.Auth";
        options.LoginPath = "/login";
        options.AccessDeniedPath = "/denied";
        options.ExpireTimeSpan = TimeSpan.FromHours(8);
        options.SlidingExpiration = true;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.Cookie.HttpOnly = true;
        options.Cookie.SecurePolicy = builder.Configuration["Migrator:CookieSecure"]?.ToLowerInvariant() switch
        {
            "always" => CookieSecurePolicy.Always,
            "none" => CookieSecurePolicy.None,
            _ => builder.Environment.IsDevelopment() ? CookieSecurePolicy.None : CookieSecurePolicy.Always,
        };
        options.Events.OnValidatePrincipal = BrowserSession.ValidateAsync;
    });
builder.Services.AddAuthorizationBuilder()
    .AddPolicy(AppPolicies.Viewer, policy => policy.RequireAuthenticatedUser().RequireRole("viewer", "operator"))
    .AddPolicy(AppPolicies.Operator, policy => policy.RequireAuthenticatedUser().RequireRole("operator"));

var keys = builder.Services.AddDataProtection().SetApplicationName("XsBigData.Migrator.Control.Web");
if (builder.Configuration["Control:Web:KeyPath"] is { Length: > 0 } keyPath)
{
    keys.PersistKeysToFileSystem(new DirectoryInfo(keyPath));
}

var app = builder.Build();
app.UseForwardedHeaders();
var controlDatabase = app.Services.GetRequiredService<ControlDatabase>();
if (app.Services.GetRequiredService<ControlOptions>().MigrateOnStart)
{
    await controlDatabase.MigrateAsync();
}
else
{
    // S2-08:结构迁移是发布步骤,常规启动只校验兼容版本,不带病运行。
    // 启动瞬间数据库不可达时保留进程存活,由 /health/ready 暴露 503;版本过低仍直接拒绝启动。
    try
    {
        await controlDatabase.VerifyVersionAsync(JobHealthService.RequiredSchemaVersion);
    }
    catch (NpgsqlException ex) when (ex is not PostgresException)
    {
        app.Logger.LogWarning(ex, "启动期控制库不可达,跳过版本校验;健康探针将报告未就绪");
    }
}

app.Use(async (http, next) =>
{
    try
    {
        await next(http);
    }
    catch (NpgsqlException ex) when (!http.Response.HasStarted)
    {
        app.Logger.LogRedactedError(ex, "控制库访问失败");
        http.Response.Clear();
        if (http.Request.Path.StartsWithSegments("/health"))
        {
            await Results.Json(new { status = "unhealthy", contract = ControlContract.Current, checks = Array.Empty<object>() },
                statusCode: StatusCodes.Status503ServiceUnavailable).ExecuteAsync(http);
        }
        else if (http.Request.Path.StartsWithSegments("/api"))
        {
            await WebEndpoints.Problem(ControlErrors.Unavailable, WebEndpoints.DatabaseUnavailable)
                .ExecuteAsync(http);
        }
        else
        {
            await WebEndpoints.Error(StatusCodes.Status503ServiceUnavailable, WebEndpoints.DatabaseUnavailable).ExecuteAsync(http);
        }
    }
});

app.UseWhen(http => http.Request.Path != "/health/live", branch => branch.UseAuthentication());
app.UseAuthorization();
app.UseAntiforgery();
app.MapStaticAssets();
app.MapBrowserEndpoints();
app.MapRequestApi(builder.Configuration);
app.MapRazorComponents<App>().AddInteractiveServerRenderMode();

await app.RunAsync();
