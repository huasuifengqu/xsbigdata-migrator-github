using System.Security.Cryptography;
using System.Text;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;

// S1-02 Web 独立宿主:身份/提交/查询/取消;不注册 ETL 或 Relay 消费者。
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddControlCore(builder.Configuration);
var app = builder.Build();

var options = app.Services.GetRequiredService<ControlOptions>();
if (options.MigrateOnStart)
{
    await app.Services.GetRequiredService<ControlDatabase>().MigrateAsync();
}

var apiKeys = builder.Configuration.GetSection("Control:ApiKeys").GetChildren()
    .Select(c => new WebApiKey(c["Name"] ?? "unknown", c["Key"] ?? string.Empty, c["Role"] ?? "viewer"))
    .Where(k => !string.IsNullOrEmpty(k.Key))
    .ToList();

app.MapGet("/health", async (ControlDatabase database) =>
{
    try
    {
        await using var conn = await database.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT 1";
        await cmd.ExecuteScalarAsync();
        return Results.Ok(new { status = "healthy", contract = ControlContract.Current });
    }
    catch (Exception ex)
    {
        return Results.Json(new { status = "unhealthy", error = ex.Message }, statusCode: 503);
    }
});

app.MapPost("/api/requests", async (HttpContext http, RequestService service, SubmitRequest request) =>
{
    var actor = Authenticate(http);
    if (actor is null)
    {
        return Results.Unauthorized();
    }

    if (!actor.IsOperator)
    {
        return Results.StatusCode(403);
    }

    try
    {
        var accepted = await service.SubmitAsync(actor, request, TriggerSource.Web);
        return Results.Accepted($"/api/requests/{accepted.RequestId}", accepted);
    }
    catch (ControlException ex)
    {
        return Problem(ex);
    }
});

app.MapGet("/api/requests/{id:guid}", async (HttpContext http, RequestService service, Guid id) =>
{
    if (Authenticate(http) is null)
    {
        return Results.Unauthorized();
    }

    var view = await service.GetAsync(id);
    return view is null ? Results.NotFound() : Results.Ok(view);
});

app.MapGet("/api/requests", async (HttpContext http, RequestService service, int? limit) =>
{
    if (Authenticate(http) is null)
    {
        return Results.Unauthorized();
    }

    return Results.Ok(await service.ListRecentAsync(limit ?? 50));
});

app.MapPost("/api/requests/{id:guid}/cancel", async (HttpContext http, RequestService service, Guid id) =>
{
    var actor = Authenticate(http);
    if (actor is null)
    {
        return Results.Unauthorized();
    }

    if (!actor.IsOperator)
    {
        return Results.StatusCode(403);
    }

    try
    {
        return Results.Ok(await service.CancelAsync(actor, id));
    }
    catch (ControlException ex)
    {
        return Problem(ex);
    }
});

await app.RunAsync();

ActorContext? Authenticate(HttpContext http)
{
    var provided = http.Request.Headers["X-Api-Key"].ToString();
    if (string.IsNullOrEmpty(provided))
    {
        return null;
    }

    var providedBytes = Encoding.UTF8.GetBytes(provided);
    foreach (var key in apiKeys)
    {
        if (CryptographicOperations.FixedTimeEquals(providedBytes, Encoding.UTF8.GetBytes(key.Key)))
        {
            return new ActorContext(key.Name, Enum.TryParse<ActorRole>(key.Role, true, out var role)
                ? role
                : ActorRole.Viewer);
        }
    }

    return null;
}

static IResult Problem(ControlException ex) => ex.Code switch
{
    ControlErrors.Forbidden => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 403),
    ControlErrors.NotFound => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 404),
    ControlErrors.Conflict => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 409),
    ControlErrors.Invalid => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 400),
    ControlErrors.Unavailable => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 503),
    _ => Results.Json(new ControlProblem(ex.Code, ex.Message), statusCode: 500),
};

internal sealed record WebApiKey(string Name, string Key, string Role);
