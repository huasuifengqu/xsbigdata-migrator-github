using System.Security.Claims;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Security;

/// <summary>登录 Cookie 的 Claims 构造（角色 viewer | operator）。</summary>
public static class ClaimBuilder
{
    public static IEnumerable<Claim> BuildClaims(User user) =>
    [
        new(ClaimTypes.NameIdentifier, user.Id.ToString()),
        new(ClaimTypes.Name, user.DisplayName),
        new(AppClaimTypes.Username, user.Username),
        new(AppClaimTypes.Role, user.Role),
    ];
}
