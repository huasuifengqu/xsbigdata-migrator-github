using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Tests;

/// <summary>登录 IP 维度限流守卫(审查 S-4):未知用户名也计数、窗口滑动、锁定与清零。</summary>
public class LoginAttemptGuardTests
{
    [Fact]
    public void 校验_无失败记录_不锁定()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);

        // Act + Assert
        Assert.False(guard.IsLocked("10.1.1.5", out _));
    }

    [Fact]
    public void 校验_窗口内未达阈值_不锁定()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);

        // Act
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow - 1; i++)
        {
            guard.RecordFailure("10.1.1.5");
        }

        // Assert
        Assert.False(guard.IsLocked("10.1.1.5", out _));
    }

    [Fact]
    public void 校验_窗口内失败达阈值_锁定并给出等待时长()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);

        // Act
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow; i++)
        {
            guard.RecordFailure("10.1.1.5");
        }

        // Assert
        Assert.True(guard.IsLocked("10.1.1.5", out var retryAfter));
        Assert.True(retryAfter > TimeSpan.Zero);
        Assert.True(retryAfter <= LoginAttemptGuard.Lockout);
    }

    [Fact]
    public void 校验_未知用户名场景_失败同样计入并触发锁定()
    {
        // Arrange:未知用户名在 AccountService 中只走 RecordFailure(ip),行为与密码错误一致
        var guard = new LoginAttemptGuard(TimeProvider.System);

        // Act
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow; i++)
        {
            guard.RecordFailure("192.168.8.66");
        }

        // Assert
        Assert.True(guard.IsLocked("192.168.8.66", out _));
    }

    [Fact]
    public void 校验_登录成功_清空该来源累计()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow - 1; i++)
        {
            guard.RecordFailure("10.1.1.5");
        }

        // Act
        guard.RecordSuccess("10.1.1.5");

        // Assert:清零后再记录一次失败,不应立即锁定
        guard.RecordFailure("10.1.1.5");
        Assert.False(guard.IsLocked("10.1.1.5", out _));
    }

    [Fact]
    public void 校验_不同来源_计数互不影响()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow; i++)
        {
            guard.RecordFailure("10.1.1.5");
        }

        // Act + Assert:A 锁定不影响 B
        Assert.True(guard.IsLocked("10.1.1.5", out _));
        Assert.False(guard.IsLocked("10.1.1.6", out _));
    }

    [Fact]
    public void 校验_空来源_直接放行且不计数()
    {
        // Arrange
        var guard = new LoginAttemptGuard(TimeProvider.System);

        // Act:空 IP 记录多次失败
        for (var i = 0; i < LoginAttemptGuard.MaxFailuresPerWindow + 5; i++)
        {
            guard.RecordFailure(null);
        }

        // Assert
        Assert.False(guard.IsLocked(null, out _));
        Assert.False(guard.IsLocked("", out _));
    }
}
