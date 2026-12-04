using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Web.Components;
using XsBigData.Migrator.Web.Components.Pages;

namespace XsBigData.Migrator.Web;

internal static class WebEndpoints
{
    public const string DatabaseUnavailable = "控制库暂时不可用。若刚提交作业，请刷新当前页并确认重新发送表单，系统会按原请求键查证。";

    public static void MapBrowserEndpoints(this WebApplication app)
    {
        var forms = app.MapGroup("").AddEndpointFilter(async (context, next) =>
        {
            try
            {
                await context.HttpContext.RequestServices.GetRequiredService<IAntiforgery>()
                    .ValidateRequestAsync(context.HttpContext);
                return await next(context);
            }
            catch (AntiforgeryValidationException)
            {
                return Error(400, "表单已过期，请重新打开页面后提交");
            }
            catch (ControlException ex)
            {
                return Error(StatusFor(ex.Code), ex.Message);
            }
        });

        forms.MapPost("/auth/setup", async (
            [FromForm] string username, [FromForm] string displayName, [FromForm] string password,
            ControlAccounts accounts, CancellationToken ct) =>
        {
            await accounts.InitializeAsync(username, displayName, password, ct);
            return Results.Redirect("/login");
        });

        forms.MapPost("/auth/login", async (
            [FromForm] string username, [FromForm] string password, [FromForm] string? returnUrl,
            HttpContext http, ControlAccounts accounts, LoginAttemptGuard guard, CancellationToken ct) =>
        {
            var ip = http.Connection.RemoteIpAddress?.ToString();
            if (guard.IsLocked(ip, out var retryAfter))
            {
                http.Response.Headers.RetryAfter = ((int)Math.Ceiling(retryAfter.TotalSeconds))
                    .ToString(System.Globalization.CultureInfo.InvariantCulture);
                return Error(429, "登录尝试过多，请稍后重试");
            }

            var user = await accounts.SignInAsync(username, password, ct);
            if (user is null)
            {
                guard.RecordFailure(ip);
                return Error(401, "登录失败，请核对账号和密码或等待账号解锁");
            }

            await http.SignInAsync(BrowserSession.Create(user));
            guard.RecordSuccess(ip);
            return Results.LocalRedirect(LocalPath(returnUrl));
        });

        forms.MapPost("/auth/logout", async (HttpContext http) =>
        {
            await http.SignOutAsync();
            return Results.Redirect("/login");
        }).RequireAuthorization(AppPolicies.Viewer);

        var write = forms.MapGroup("").RequireAuthorization(AppPolicies.Operator);
        write.MapPost("/console/jobs/{id:guid}/save", async (
            Guid id, [FromForm] int revision, [FromForm] bool? enabled, [FromForm] int intervalSeconds,
            [FromForm] string? mode, [FromForm] string? sourceTable, [FromForm] string? note,
            HttpContext http, JobConfigurationService jobs, CancellationToken ct) =>
        {
            await jobs.SaveAsync(BrowserSession.Actor(http.User), id,
                new JobSettings(revision, enabled == true, intervalSeconds, mode ?? "auto", sourceTable, note), ct);
            return Results.Redirect("/");
        });

        write.MapPost("/console/requests", async (
            [FromForm] string jobKey, [FromForm] Guid submissionKey,
            HttpContext http, RequestService service, CancellationToken ct) =>
        {
            if (submissionKey == Guid.Empty)
            {
                return Error(400, "缺少提交编号，请重新打开作业列表");
            }

            var accepted = await service.SubmitAsync(BrowserSession.Actor(http.User),
                new SubmitRequest(jobKey, submissionKey.ToString("D")), TriggerSource.Web, ct);
            return Results.Redirect($"/requests/{accepted.RequestId:D}");
        });

        write.MapPost("/console/requests/{id:guid}/cancel", async (
            Guid id, HttpContext http, RequestService service, CancellationToken ct) =>
        {
            await service.CancelAsync(BrowserSession.Actor(http.User), id, ct);
            return Results.Redirect($"/requests/{id:D}");
        });
    }

    public static void MapRequestApi(this WebApplication app, IConfiguration configuration)
    {
        var keys = configuration.GetSection("Control:ApiKeys").GetChildren()
            .Where(entry => !string.IsNullOrWhiteSpace(entry["Key"]))
            .Select(entry => (
                Key: Encoding.UTF8.GetBytes(entry["Key"]!),
                Actor: new ActorContext(entry["Name"] ?? "unknown",
                    Enum.TryParse<ActorRole>(entry["Role"], true, out var role) ? role : ActorRole.Viewer)))
            .ToArray();

        ActorContext? AuthenticateKey(HttpContext http)
        {
            if (!http.Request.Headers.TryGetValue("X-Api-Key", out var header) || header.Count != 1)
            {
                return null;
            }

            var supplied = Encoding.UTF8.GetBytes(header.ToString());
            foreach (var key in keys)
            {
                if (CryptographicOperations.FixedTimeEquals(supplied, key.Key))
                {
                    return key.Actor;
                }
            }

            return null;
        }

        app.MapGet("/health/live", () => HealthSummary("healthy", 200));
        app.MapGet("/health/ready", async (JobHealthService health, CancellationToken ct) =>
        {
            var ready = await health.ProbeAsync(includeJobs: false, ct);
            return HealthSummary(ready.Status, ready.DatabaseReady ? 200 : 503);
        });
        app.MapGet("/health", async (HttpContext http, JobHealthService health, CancellationToken ct) =>
        {
            var report = await health.ProbeAsync(includeJobs: true, ct);
            var code = report.DatabaseReady ? 200 : 503;
            return http.User.Identity?.IsAuthenticated == true || AuthenticateKey(http) is not null
                ? HealthDetails(report, code)
                : HealthSummary(report.Status, code);
        });

        var requests = app.MapGroup("/api/requests").AddEndpointFilter(async (context, next) =>
        {
            if (AuthenticateKey(context.HttpContext) is not { } actor)
            {
                return Results.Unauthorized();
            }

            context.HttpContext.Items[typeof(ActorContext)] = actor;
            try
            {
                return await next(context);
            }
            catch (ControlException ex)
            {
                return Problem(ex.Code, ex.Message);
            }
        });

        requests.MapPost("", async (HttpContext http, RequestService service, SubmitRequest request, CancellationToken ct) =>
        {
            var accepted = await service.SubmitAsync(ApiActor(http), request, TriggerSource.Web, ct);
            return Results.Accepted($"/api/requests/{accepted.RequestId}", accepted);
        });

        requests.MapGet("/{id:guid}", async (RequestService service, Guid id, CancellationToken ct) =>
            await service.GetAsync(id, ct) is { } view ? Results.Ok(view) : Results.NotFound());

        requests.MapGet("", async (RequestService service, int? limit, CancellationToken ct) =>
            Results.Ok(await service.ListRecentAsync(limit ?? 50, ct)));

        requests.MapPost("/{id:guid}/cancel", async (HttpContext http, RequestService service, Guid id, CancellationToken ct) =>
            Results.Ok(await service.CancelAsync(ApiActor(http), id, ct)));
    }

    public static IResult Error(int statusCode, string message) =>
        new RazorComponentResult<CommandError>(new { Message = message }) { StatusCode = statusCode };

    public static IResult Problem(string code, string message) =>
        Results.Json(new ControlProblem(code, message), statusCode: StatusFor(code));

    private static IResult HealthSummary(string state, int code) =>
        Results.Json(new { status = state, contract = ControlContract.Current, checks = Array.Empty<object>() }, statusCode: code);

    private static IResult HealthDetails(JobHealthReport report, int code) =>
        Results.Json(new
        {
            status = report.Status,
            contract = ControlContract.Current,
            checks = new[]
            {
                new { name = "control-database", status = report.DatabaseReady ? "healthy" : "unhealthy" },
                new { name = "process", status = "healthy" },
                new { name = "jobs", status = report.DatabaseReady ? report.Status : "unknown" },
            },
            report.ObservedAt,
            report.Workers,
            jobs = report.Jobs.Select(job => job.LastError is { } error
                ? job with { LastError = ConsoleText.Error(error, isOperator: false) }
                : job),
        }, statusCode: code);

    private static ActorContext ApiActor(HttpContext http) => (ActorContext)http.Items[typeof(ActorContext)]!;

    private static string LocalPath(string? url) =>
        url is { Length: > 0 } && url[0] == '/' && (url.Length == 1 || url[1] is not ('/' or '\\'))
        && !url.Any(char.IsControl) ? url : "/";

    private static int StatusFor(string code) => code switch
    {
        ControlErrors.Forbidden => 403,
        ControlErrors.NotFound => 404,
        ControlErrors.Conflict => 409,
        ControlErrors.Invalid => 400,
        ControlErrors.Unavailable => 503,
        _ => 500,
    };
}
