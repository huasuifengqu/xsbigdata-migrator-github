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
builder.Services.AddRazorComponents();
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
var database = app.Services.GetRequiredService<ControlDatabase>();
if (app.Services.GetRequiredService<ControlOptions>().MigrateOnStart)
{
    await database.MigrateAsync();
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
app.MapRazorComponents<App>();

await app.RunAsync();
