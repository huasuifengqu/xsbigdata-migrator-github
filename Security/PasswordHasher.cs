namespace XsBigData.Migrator.Security;

/// <summary>
/// 密码哈希统一入口(审查 M-4:与主项目 XsBigData.Api 同口径,消除两套密码子系统的口径漂移)。
///
/// 显式指定工作因子——调整只需改这一处;既有哈希仍可正常校验(BCrypt 的因子编码在哈希串里,
/// Verify 按串内因子执行,与常量无关)。DummyHash 与真实哈希同因子:登录对不存在的用户名
/// 也执行一次等价 BCrypt 计算,消除「用户不存在即短路」的响应时间差,账号存在性不被时间侧信道探测。
/// </summary>
public static class PasswordHasher
{
    /// <summary>BCrypt 工作因子。12 ≈ 单次 250ms 量级,内网工具可接受;硬件升级后可上调。</summary>
    public const int WorkFactor = 12;

    /// <summary>恒定时间兜底哈希(与真实哈希同因子),登录对不存在的用户名执行等价校验。</summary>
    public static readonly string DummyHash = BCrypt.Net.BCrypt.HashPassword("xsbigdata-migrator-timing-equalizer", WorkFactor);

    public static string Hash(string password) => BCrypt.Net.BCrypt.HashPassword(password, WorkFactor);

    public static bool Verify(string password, string storedHash) =>
        !string.IsNullOrWhiteSpace(storedHash) && BCrypt.Net.BCrypt.Verify(password, storedHash);
}
