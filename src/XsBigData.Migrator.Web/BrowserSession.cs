using System.Globalization;
using System.Security.Claims;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;

namespace XsBigData.Migrator.Web;

internal static class BrowserSession
{
    private const string SessionVersion = "session_version";

    public static ClaimsPrincipal Create(ControlAccount user) => new(new ClaimsIdentity(
    [
        new(ClaimTypes.NameIdentifier, user.Id.ToString("D")),
        new(ClaimTypes.Name, user.DisplayName),
        new(ClaimTypes.Role, user.Role),
        new(SessionVersion, user.SessionVersion.ToString(CultureInfo.InvariantCulture)),
    ], CookieAuthenticationDefaults.AuthenticationScheme));

    public static async Task ValidateAsync(CookieValidatePrincipalContext context)
    {
        var user = context.Principal;
        if (user is not null
            && TryRead(user, out var id, out var version)
            && user.FindFirstValue(ClaimTypes.Role) is { } role
            && await context.HttpContext.RequestServices.GetRequiredService<ControlAccounts>()
                .IsCurrentAsync(id, role, version, context.HttpContext.RequestAborted))
        {
            return;
        }

        context.RejectPrincipal();
        await context.HttpContext.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
    }

    public static ActorContext Actor(ClaimsPrincipal user)
    {
        if (!TryRead(user, out var id, out var version))
        {
            throw new ControlException(ControlErrors.Forbidden, "会话已失效，请重新登录");
        }

        return new ActorContext($"web:{id:D}", user.IsInRole("operator") ? ActorRole.Operator : ActorRole.Viewer)
        {
            UserId = id,
            SessionVersion = version,
        };
    }

    private static bool TryRead(ClaimsPrincipal user, out Guid id, out long version)
    {
        var hasId = Guid.TryParse(user.FindFirstValue(ClaimTypes.NameIdentifier), out id);
        return long.TryParse(user.FindFirstValue(SessionVersion), CultureInfo.InvariantCulture, out version) && hasId;
    }
}
