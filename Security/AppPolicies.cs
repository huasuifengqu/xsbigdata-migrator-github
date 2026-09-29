namespace XsBigData.Migrator.Security;

/// <summary>权限策略名称（viewer 看总览/历史，operator 改配置与手动触发）。</summary>
public static class AppPolicies
{
    public const string Viewer = "Viewer";
    public const string Operator = "Operator";
}

/// <summary>登录后写入 Cookie Claims 的键。</summary>
public static class AppClaimTypes
{
    public const string Username = "Username";
    public const string DisplayName = "DisplayName";
    public const string Role = "Role";
    public const string MustChangePassword = "MustChangePassword";
}
