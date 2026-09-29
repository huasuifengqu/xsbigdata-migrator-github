namespace XsBigData.Migrator.Security;

/// <summary>内网运维口令基线：至少 8 位，且同时含字母与数字。</summary>
public static class PasswordPolicy
{
    public static bool IsValid(string password)
    {
        if (string.IsNullOrEmpty(password) || password.Length < 8)
        {
            return false;
        }

        return password.Any(char.IsLetter) && password.Any(char.IsDigit);
    }

    public static string Describe() => "密码至少 8 位，且同时包含字母和数字";
}
