namespace XsBigData.Migrator.Security;

/// <summary>
/// 登录 IP 维度限流(审查 S-4):回看窗口内失败达阈值即锁定该来源,未知用户名的尝试同样计数,
/// 堵住"随机用户名枚举不触发任何锁定"的口子;与用户维度锁定(AccountService 的
/// FailedLoginCount/LockoutUntil)互补,任一维度触发即拒绝。
/// 进程内存态,单实例部署前提下成立;键数有硬上限,防伪造来源地址撑爆内存。
/// 锁定中的尝试直接拒绝且不写审计——逐条落库会把爆破放大成审计表 DoS。
/// </summary>
public sealed class LoginAttemptGuard(TimeProvider timeProvider)
{
    /// <summary>窗口内允许的失败次数(IP 维度阈值宽于用户维度的 5 次:内网出口 NAT 下多员工共享出口 IP)。</summary>
    public const int MaxFailuresPerWindow = 10;

    /// <summary>失败计数回看窗口。</summary>
    public static readonly TimeSpan Window = TimeSpan.FromMinutes(15);

    /// <summary>触发后的锁定时长。</summary>
    public static readonly TimeSpan Lockout = TimeSpan.FromMinutes(15);

    /// <summary>跟踪键数硬上限,防御伪造来源地址撑爆内存。</summary>
    private const int MaxTrackedIps = 10_000;

    private sealed class Entry
    {
        public List<DateTimeOffset> Failures { get; } = new();
        public DateTimeOffset? LockedUntil { get; set; }
    }

    // 特性利用审查 #2(2026-09-10):object 锁改 System.Threading.Lock(.NET 9+,
    // 对齐 ManualRunner 的 N-19 修正;lock 语句对 Lock 类型走专用快速路径)
    private readonly Lock gate = new();
    private readonly Dictionary<string, Entry> entries = new(StringComparer.Ordinal);

    /// <summary>该来源当前是否处于锁定中;锁定时返回剩余等待时长。</summary>
    public bool IsLocked(string? ip, out TimeSpan retryAfter)
    {
        retryAfter = TimeSpan.Zero;
        if (string.IsNullOrEmpty(ip))
        {
            return false;
        }

        var now = timeProvider.GetLocalNow();
        lock (gate)
        {
            if (entries.TryGetValue(ip, out var entry)
                && entry.LockedUntil is { } until && until > now)
            {
                retryAfter = until - now;
                return true;
            }

            return false;
        }
    }

    /// <summary>记录一次失败(未知用户名与密码错误都走这里,只计 IP 桶)。</summary>
    public void RecordFailure(string? ip)
    {
        if (string.IsNullOrEmpty(ip))
        {
            return;
        }

        var now = timeProvider.GetLocalNow();
        lock (gate)
        {
            if (!entries.TryGetValue(ip, out var entry))
            {
                if (entries.Count >= MaxTrackedIps)
                {
                    EvictExpired(now);
                    // 安全审查 M2(2026-09-12):仍满时按"最近失败时间"淘汰最旧的一批**未锁定**键,
                    // 不再整表 Clear——整清会把全站既有锁定状态一次性抹掉,攻击者只要制造
                    // 超过 MaxTrackedIps 个伪造来源键(伪造 X-Forwarded-For 或 IP 池)即可重置
                    // 其他 IP 的锁定。锁定中的键一律保留;若已无可淘汰的未锁定键,则放弃跟踪
                    // 本键(单次失败不构成锁定,该来源后续失败重试即可入表)
                    if (entries.Count >= MaxTrackedIps)
                    {
                        EvictOldestUnlocked(now, MaxTrackedIps / 10);
                        if (entries.Count >= MaxTrackedIps)
                        {
                            return;
                        }
                    }
                }

                entry = new Entry();
                entries[ip] = entry;
            }

            Prune(entry, now);
            entry.Failures.Add(now);
            if (entry.Failures.Count >= MaxFailuresPerWindow)
            {
                entry.LockedUntil = now.Add(Lockout);
            }
        }
    }

    /// <summary>登录成功,清空该来源的累计。</summary>
    public void RecordSuccess(string? ip)
    {
        if (string.IsNullOrEmpty(ip))
        {
            return;
        }

        lock (gate)
        {
            entries.Remove(ip);
        }
    }

    /// <summary>移除窗口外的过期失败记录。</summary>
    private void Prune(Entry entry, DateTimeOffset now) =>
        entry.Failures.RemoveAll(t => t < now.Add(-Window));

    /// <summary>清理已过期且未锁定的键,把内存拉回上限内。</summary>
    private void EvictExpired(DateTimeOffset now)
    {
        var windowStart = now.Add(-Window);
        var expired = entries
            .Where(kv => (kv.Value.LockedUntil is not { } until || until <= now)
                         && kv.Value.Failures.All(t => t < windowStart))
            .Select(kv => kv.Key)
            .ToList();
        foreach (var key in expired)
        {
            entries.Remove(key);
        }
    }

    /// <summary>
    /// 安全审查 M2:按最近失败时间升序淘汰最旧的 count 条**未锁定**键(近期活跃键与
    /// 全部锁定状态保留);淘汰后仍满则由调用方放弃跟踪新键。O(n) 排序仅发生在满表
    /// 这一罕见时刻,且按批次摊薄。
    /// </summary>
    private void EvictOldestUnlocked(DateTimeOffset now, int count)
    {
        var victims = entries
            .Where(kv => kv.Value.LockedUntil is not { } until || until <= now)
            .Select(kv => (Key: kv.Key, Recency: kv.Value.Failures.Count > 0
                ? kv.Value.Failures[^1]
                : DateTimeOffset.MinValue))
            .OrderBy(x => x.Recency)
            .Take(count)
            .Select(x => x.Key)
            .ToList();
        foreach (var key in victims)
        {
            entries.Remove(key);
        }
    }
}
