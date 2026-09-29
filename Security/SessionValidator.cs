using System.Security.Claims;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.EntityFrameworkCore;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Security;

/// <summary>
/// Cookie 会话回查(安全审查 L-3,2026-09-10):登录 Cookie 是自治的(角色一次性烘焙进票据,
/// 8h 有效),此前无任何回查——账号被删除(删除 SQLite 库重建/手工清库)后旧 Cookie 依然有效,
/// 角色被调整也不生效;与主项目 SessionValidator 对齐口径。
/// 用户表仅两行量级、SQLite 本机文件,逐请求回查成本可忽略,不做窗口节流。
/// </summary>
public static class SessionValidator
{
    public static async Task ValidateAsync(CookieValidatePrincipalContext ctx)
    {
        if (ctx.Principal?.Identity?.IsAuthenticated != true
            || !Guid.TryParse(ctx.Principal.FindFirstValue(ClaimTypes.NameIdentifier), out var userId))
        {
            Reject(ctx);
            return;
        }

        await using var db = await ctx.HttpContext.RequestServices
            .GetRequiredService<IDbContextFactory<MigratorDbContext>>()
            .CreateDbContextAsync(ctx.HttpContext.RequestAborted);
        var user = await db.Users.AsNoTracking()
            .FirstOrDefaultAsync(x => x.Id == userId, ctx.HttpContext.RequestAborted);

        if (user is null)
        {
            // 账号已删除:拒绝并删 Cookie(与主项目 L-2 同口径,不留每请求回查的僵尸浏览器)
            Reject(ctx);
            return;
        }

        // 角色在票据外被调整(operator ↔ viewer)→ 以库内最新角色重建声明,变更即刻生效
        if (ctx.Principal.FindFirstValue(AppClaimTypes.Role) != user.Role)
        {
            var identity = new ClaimsIdentity(
                ClaimBuilder.BuildClaims(user), CookieAuthenticationDefaults.AuthenticationScheme);
            ctx.ReplacePrincipal(new ClaimsPrincipal(identity));
            ctx.ShouldRenew = true;
        }
    }

    private static void Reject(CookieValidatePrincipalContext ctx)
    {
        ctx.RejectPrincipal();
        ctx.Response.Cookies.Delete(ctx.Options.Cookie.Name!); // 名称在注册处显式配置,不会为 null
    }
}
