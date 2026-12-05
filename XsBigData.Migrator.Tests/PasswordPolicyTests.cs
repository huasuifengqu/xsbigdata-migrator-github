using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Tests;

/// <summary>口令基线(16 位 + 四类字符 + 弱口令/账号/连续重复拦截)。</summary>
public class PasswordPolicyTests
{
    [Fact]
    public void 校验_长度不足_拒绝()
    {
        Assert.Equal("密码至少 16 位", PasswordPolicy.Validate("Aa1!Aa1!Aa1!Aa"));
    }

    [Fact]
    public void 校验_缺少符号_拒绝()
    {
        Assert.Equal("密码需同时包含大写字母、小写字母、数字和符号",
            PasswordPolicy.Validate("Abcdefghij123456"));
    }

    [Fact]
    public void 校验_缺少大写_拒绝()
    {
        Assert.Equal("密码需同时包含大写字母、小写字母、数字和符号",
            PasswordPolicy.Validate("abcdefghij12345!"));
    }

    [Fact]
    public void 校验_包含常见弱口令_拒绝()
    {
        Assert.Equal("密码不能包含常见弱口令片段",
            PasswordPolicy.Validate("Xy!Admin-2026-Abcd"));
    }

    [Fact]
    public void 校验_包含账号_拒绝()
    {
        Assert.Equal("密码不能包含账号或显示名",
            PasswordPolicy.Validate("Xy!Operator-2026A", username: "operator"));
    }

    [Fact]
    public void 校验_连续字符_拒绝()
    {
        Assert.Equal("密码不能包含 4 位以上连续或重复字符",
            PasswordPolicy.Validate("Xy!abcdefgh-2026"));
    }

    [Fact]
    public void 校验_重复字符_拒绝()
    {
        Assert.Equal("密码不能包含 4 位以上连续或重复字符",
            PasswordPolicy.Validate("Xy!aaaa-Zyxw-2026"));
    }

    [Fact]
    public void 校验_超长UTF8_拒绝()
    {
        var password = "Aa1!" + new string('x', PasswordPolicy.MaxUtf8Bytes - 3);
        Assert.Equal($"密码最长 {PasswordPolicy.MaxUtf8Bytes} 字节", PasswordPolicy.Validate(password));
    }

    [Theory]
    [InlineData("Str0ng-Passphrase!42")]
    [InlineData("Fixture-Initial-2026!A")]
    [InlineData("V7#kq-Lm2@Rt9w-Zp")]
    public void 校验_强口令_通过(string password)
    {
        Assert.Null(PasswordPolicy.Validate(password));
        Assert.True(PasswordPolicy.IsValid(password));
    }

    [Fact]
    public void 描述_包含最小长度()
    {
        Assert.Contains("16 位", PasswordPolicy.Describe());
    }
}
