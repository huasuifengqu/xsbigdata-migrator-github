using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Tests;

/// <summary>CLI 异常落盘凭据脱敏(审查 S-7):连接串凭据值抹除、非凭据内容保留。</summary>
public class ExceptionRedactorTests
{
    [Theory]
    // 审查 MIG-12:值吃到行尾/引号,分号随值抹除(过度脱敏可接受,半截真值不可接受)
    [InlineData("Password=secret123", "Password=***")]
    [InlineData("password=abc;", "password=***")]
    [InlineData("PWD=p@ss ;", "PWD=***")]
    [InlineData("User ID=postgres;", "User ID=***")]
    [InlineData("uid=root", "uid=***")]
    [InlineData("Username=sa;", "Username=***")]
    [InlineData("user=admin;", "user=***")]
    [InlineData("Password=ab;cd", "Password=***")] // MIG-12 核心场景:含分号的真值整段抹除
    public void 脱敏_凭据键值_值被抹除(string input, string expected)
    {
        Assert.Equal(expected, ExceptionRedactor.Redact(input));
    }

    [Fact]
    public void 脱敏_堆栈中的连接串_凭据抹除且主机保留()
    {
        // Arrange:模拟 Npgsql 异常消息携带的连接串片段
        var message = "Failed: 28P01 (Host=10.0.0.5;Port=5432;Database=xsbigdata;Username=postgres;Password=real-secret)";

        // Act
        var redacted = ExceptionRedactor.Redact(message);

        // Assert:凭据消失,主机/库名保留可排障
        Assert.DoesNotContain("real-secret", redacted);
        Assert.Contains("Host=10.0.0.5", redacted);
        Assert.Contains("Database=xsbigdata", redacted);
    }

    [Theory]
    [InlineData("对象名 yf_sensor 无效")]
    [InlineData("at XsBigData.Migrator.SyncDaemonService.Run()")]
    [InlineData("column \"report_value\" does not exist")]
    public void 脱敏_普通文本与堆栈_原样保留(string input)
    {
        Assert.Equal(input, ExceptionRedactor.Redact(input));
    }
}
