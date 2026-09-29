using System.Security.Claims;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.EntityFrameworkCore;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Services;

/// <summary>登录签发 Cookie、初始化管理员、连败锁定。</summary>
public sealed class AccountService(
    IDbContextFactory<MigratorDbContext> dbFactory,
    IHttpContextAccessor httpContextAccessor,
    Security.LoginAttemptGuard loginGuard)
{
    private const int MaxFailedLogins = 5;
    private static readonly TimeSpan LockoutDuration = TimeSpan.FromMinutes(15);

    public async Task<bool> NeedsAdminSetupAsync()
    {
        await using var db = await dbFactory.CreateDbContextAsync();
        return !await db.Users.AsNoTracking().AnyAsync(x => x.Role == "operator");
    }

    public async Task<(bool Ok, string Error)> InitializeAdminAsync(string username, string displayName, string password)
    {
        if (string.IsNullOrWhiteSpace(username) || username.Trim().Length < 3)
        {
            return (false, "管理员账号至少 3 个字符");
        }

        if (string.IsNullOrWhiteSpace(displayName))
        {
            return (false, "请输入显示名");
        }

        if (!PasswordPolicy.IsValid(password))
        {
            return (false, PasswordPolicy.Describe());
        }

        await using var db = await dbFactory.CreateDbContextAsync();
        // 审查 S-5:检查+插入包进事务收窄竞态窗口;并发双 POST 的最终防线是
        // user 表 Role='operator' 的 partial unique index,此处把索引冲突转为友好文案
        await using var tx = await db.Database.BeginTransactionAsync();
        if (await db.Users.AnyAsync(x => x.Role == "operator"))
        {
            return (false, "系统已初始化，请直接登录");
        }

        db.Users.Add(new User
        {
            Username = username.Trim(),
            DisplayName = displayName.Trim(),
            PasswordHash = PasswordHasher.Hash(password),
            Role = "operator",
            CreatedAt = Infrastructure.BeijingClock.Now,
        });
        try
        {
            await db.SaveChangesAsync();
            await tx.CommitAsync();
        }
        catch (DbUpdateException)
        {
            // 唯一索引冲突:另一个并发请求已完成初始化
            return (false, "系统已初始化，请直接登录");
        }

        return (true, "");
    }

    public async Task<(bool Ok, string Error)> LoginAsync(string username, string password)
    {
        // S-4:IP 维度限流先于任何查询——未知用户名同样计入 IP 桶,枚举式爆破也会触发锁定;
        // 锁定中直接拒绝且不写审计(逐条落库会把爆破放大成审计表 DoS)
        var ip = GetClientIp();
        if (loginGuard.IsLocked(ip, out var retryAfter))
        {
            return (false, $"尝试过于频繁，请约 {Math.Max(1, (int)Math.Ceiling(retryAfter.TotalMinutes))} 分钟后再试");
        }

        await using var db = await dbFactory.CreateDbContextAsync();
        var user = await db.Users.FirstOrDefaultAsync(x => x.Username == username.Trim()); // 审查 MIG-11:与初始化 username.Trim() 同口径,尾随空格不再导致登录失败
        if (user is null)
        {
            // 审查 M-4:恒定时间兜底——用户不存在也执行一次等价 BCrypt 校验(与真实哈希同因子),
            // 消除「用户不存在即短路」的响应时间差,账号存在性不被时间侧信道探测
            PasswordHasher.Verify(password, PasswordHasher.DummyHash);
            loginGuard.RecordFailure(ip);
            // C-P2-6:登录失败(用户名不存在)补审计;Detail 记原因,绝不记录密码
            // (IP 限流保证单来源每窗口至多阈值条审计,用户名枚举灌不满审计表)
            db.AuditLogs.Add(FailureLog(null, username, "用户名不存在"));
            await db.SaveChangesAsync();
            return (false, "账号或密码错误");
        }

        if (user.LockoutUntil is { } until && until > Infrastructure.BeijingClock.Now)
        {
            // C-P2-6:锁定期间的尝试同样留痕
            db.AuditLogs.Add(FailureLog(user.Id, username, $"账号锁定中(至 {until:HH:mm})"));
            await db.SaveChangesAsync();
            return (false, $"账号已锁定，请于 {until:HH:mm} 后再试");
        }

        if (!PasswordHasher.Verify(password, user.PasswordHash))
        {
            loginGuard.RecordFailure(ip);
            user.FailedLoginCount++;
            var lockedNow = false;
            if (user.FailedLoginCount >= MaxFailedLogins)
            {
                user.LockoutUntil = Infrastructure.BeijingClock.Now + LockoutDuration;
                user.FailedLoginCount = 0;
                lockedNow = true;
            }

            // C-P2-6:密码错误补审计,连败达到上限时注明触发锁定
            db.AuditLogs.Add(FailureLog(user.Id, username, lockedNow ? "密码错误(连败达上限,触发锁定)" : "密码错误"));
            await db.SaveChangesAsync();
            return (false, "账号或密码错误");
        }

        loginGuard.RecordSuccess(ip);
        user.FailedLoginCount = 0;
        user.LockoutUntil = null;
        db.AuditLogs.Add(new AuditLog
        {
            UserId = user.Id,
            Action = "登录",
            Detail = user.DisplayName,
            CreatedAt = Infrastructure.BeijingClock.Now,
        });
        await db.SaveChangesAsync();
        // 注意:Cookie 签发不在本方法做——Blazor 交互电路内响应已启动,SignInAsync 会抛
        // "Headers are read-only";由原生表单 POST 的 /auth 端点调用 IssueCookieAsync 签发。
        return (true, "");
    }

    /// <summary>取客户端 IP(S-4):IPv4-mapped IPv6(::ffff:x.x.x.x)归一为 IPv4,便于同源计数。</summary>
    private string? GetClientIp()
    {
        var remote = httpContextAccessor.HttpContext?.Connection.RemoteIpAddress;
        return remote is null ? null : remote.IsIPv4MappedToIPv6 ? remote.MapToIPv4().ToString() : remote.ToString();
    }

    /// <summary>构造登录失败审计行(C-P2-6):动作统一"登录失败",Detail 记用户名与原因,不记密码。</summary>
    private static AuditLog FailureLog(Guid? userId, string username, string reason) => new()
    {
        UserId = userId,
        Action = "登录失败",
        Detail = $"{username}:{reason}",
        CreatedAt = Infrastructure.BeijingClock.Now,
    };

    /// <summary>按用户名取用户(端点签发 Cookie 前取最新行)。</summary>
    public async Task<User?> FindUserAsync(string username)
    {
        await using var db = await dbFactory.CreateDbContextAsync();
        return await db.Users.AsNoTracking().FirstOrDefaultAsync(x => x.Username == username);
    }

    /// <summary>签发登录 Cookie——只能在"响应未启动"的端点上下文调用(原生表单 POST 的 /auth/*)。</summary>
    public async Task IssueCookieAsync(User user)
    {
        var http = httpContextAccessor.HttpContext
            ?? throw new InvalidOperationException("Cookie 签发必须在 HTTP 请求上下文中执行");
        var identity = new ClaimsIdentity(ClaimBuilder.BuildClaims(user), CookieAuthenticationDefaults.AuthenticationScheme);
        await http.SignInAsync(
            CookieAuthenticationDefaults.AuthenticationScheme,
            new ClaimsPrincipal(identity),
            new AuthenticationProperties
            {
                IsPersistent = true,
                ExpiresUtc = DateTimeOffset.UtcNow.AddHours(8),
            });
    }

    public async Task SignOutAsync()
    {
        var http = httpContextAccessor.HttpContext;
        if (http is not null)
        {
            await http.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
        }
    }
}
