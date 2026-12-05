using System.Text;

namespace XsBigData.Migrator.Security;

/// <summary>
/// 运维口令基线:至少 16 位,且同时包含大写字母、小写字母、数字与符号;
/// 拒绝账号/显示名派生、常见弱口令片段、4 位以上连续或重复字符。
/// </summary>
public static class PasswordPolicy
{
    public const int MinLength = 16;
    public const int MaxUtf8Bytes = 72;

    private static readonly string[] WeakFragments =
    [
        "password", "passw0rd", "p@ssw0rd", "admin", "qwerty", "asdf", "zxcv",
        "letmein", "welcome", "iloveyou", "monkey", "dragon", "sunshine",
        "123456", "111111", "000000", "abc123", "xsbigdata", "migrator",
    ];

    public static bool IsValid(string password) => Validate(password) is null;

    /// <summary>校验口令;通过返回 null,否则返回可直接展示的中文原因。</summary>
    public static string? Validate(string? password, string? username = null, string? displayName = null)
    {
        if (string.IsNullOrEmpty(password))
        {
            return "密码不能为空";
        }

        if (!string.Equals(password, password.Trim(), StringComparison.Ordinal))
        {
            return "密码首尾不能包含空白字符";
        }

        if (password.Length < MinLength)
        {
            return $"密码至少 {MinLength} 位";
        }

        if (Encoding.UTF8.GetByteCount(password) > MaxUtf8Bytes)
        {
            return $"密码最长 {MaxUtf8Bytes} 字节";
        }

        var hasUpper = false;
        var hasLower = false;
        var hasDigit = false;
        var hasSymbol = false;
        foreach (var ch in password)
        {
            hasUpper |= char.IsUpper(ch);
            hasLower |= char.IsLower(ch);
            hasDigit |= char.IsDigit(ch);
            hasSymbol |= !char.IsLetterOrDigit(ch) && !char.IsWhiteSpace(ch);
        }

        if (!(hasUpper && hasLower && hasDigit && hasSymbol))
        {
            return "密码需同时包含大写字母、小写字母、数字和符号";
        }

        var folded = password.ToLowerInvariant();
        if (WeakFragments.Any(fragment => folded.Contains(fragment, StringComparison.Ordinal)))
        {
            return "密码不能包含常见弱口令片段";
        }

        foreach (var token in new[] { username, displayName })
        {
            var trimmed = token?.Trim();
            if (trimmed is { Length: >= 3 } && folded.Contains(trimmed.ToLowerInvariant(), StringComparison.Ordinal))
            {
                return "密码不能包含账号或显示名";
            }
        }

        if (HasSequentialRun(password, 4) || HasRepeatedRun(password, 4))
        {
            return "密码不能包含 4 位以上连续或重复字符";
        }

        return null;
    }

    public static string Describe() =>
        $"密码至少 {MinLength} 位，且同时包含大写字母、小写字母、数字和符号；"
        + "不得包含账号、显示名、常见弱口令或 4 位以上连续/重复字符";

    private static bool HasSequentialRun(string value, int length)
    {
        for (var start = 0; start + length <= value.Length; start++)
        {
            var step = value[start + 1] - value[start];
            if (step is not (1 or -1))
            {
                continue;
            }

            var matched = true;
            for (var index = start + 1; index < start + length - 1; index++)
            {
                if (value[index + 1] - value[index] != step)
                {
                    matched = false;
                    break;
                }
            }

            if (matched)
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasRepeatedRun(string value, int length)
    {
        var run = 1;
        for (var index = 1; index < value.Length; index++)
        {
            run = value[index] == value[index - 1] ? run + 1 : 1;
            if (run >= length)
            {
                return true;
            }
        }

        return false;
    }
}
