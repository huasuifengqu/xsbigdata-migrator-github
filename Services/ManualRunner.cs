using System.Security.Claims;
using System.Threading.Channels;
using Microsoft.AspNetCore.Components.Authorization;
using Npgsql;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Services;

/// <summary>
/// 网页"立即同步"手动触发:电路线程只做授权校验 + 投递到后台队列(C-P0-4),
/// 由 ManualSyncWorker(托管 BackgroundService)消费执行,避免长 ETL 挂在电路上导致 UI 卡死。
/// 执行侧仍与 daemon 抢同一把会话级 advisory lock,抢不到记审计并放弃本轮。
/// 授权改用 AuthenticationStateProvider 取当前用户(C-P0-3:电路中 HttpContext 可能为 null)。
/// </summary>
public sealed class ManualRunner(
    AuthenticationStateProvider authStateProvider,
    ManualSyncQueue queue)
{
    public async Task<(bool Ok, string Message)> RunAsync(string key, CancellationToken ct = default)
    {
        // 服务层强制 operator 角色:UI 隐藏按钮不构成授权,防 Viewer 电路直调
        if (!await IsOperatorAsync(ct))
        {
            return (false, "仅 operator 角色可手动触发同步");
        }

        var (userId, username) = await CurrentUserAsync(ct);
        var request = new ManualSyncRequest(key, userId, username);

        // 投递即返回;执行/抢锁/失败提示由后台 Worker 完成并落审计。
        // 审查 MIG-NET-07:TryEnqueue 为 false 含两种情况——作业已在队列中/执行中(去重)、队列已满
        if (!queue.TryEnqueue(request))
        {
            return (false, "作业已在队列中或触发队列已满,请稍后重试");
        }

        return (true, "已提交,同步在后台执行,结果见运行历史");
    }

    /// <summary>当前用户是否为 operator(服务层授权兜底,不依赖 UI)。</summary>
    private async Task<bool> IsOperatorAsync(CancellationToken ct)
    {
        var auth = await authStateProvider.GetAuthenticationStateAsync();
        return auth.User.HasClaim(AppClaimTypes.Role, "operator");
    }

    /// <summary>取当前用户 ID 与用户名,用于审计;取不到按匿名记。</summary>
    private async Task<(Guid? Id, string Username)> CurrentUserAsync(CancellationToken ct)
    {
        var auth = await authStateProvider.GetAuthenticationStateAsync();
        var userId = Guid.TryParse(auth.User.FindFirstValue(ClaimTypes.NameIdentifier), out var id) ? (Guid?)id : null;
        var username = auth.User.FindFirstValue(AppClaimTypes.Username) ?? "?";
        return (userId, username);
    }
}

/// <summary>一次手动触发的排队项:作业键 + 提交时操作员身份(执行时不再依赖请求上下文)。</summary>
public readonly record struct ManualSyncRequest(string Key, Guid? UserId, string Username);

/// <summary>
/// 手动触发队列:单读者 Channel,电路线程投递、Worker 消费。
/// 审查 MIG-NET-07:队列有界(满员明确拒绝),并按作业键去重——operator 连点不再堆积重复任务。
/// </summary>
public sealed class ManualSyncQueue
{
    private const int Capacity = 8;

    private readonly Channel<ManualSyncRequest> channel =
        Channel.CreateBounded<ManualSyncRequest>(new BoundedChannelOptions(Capacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait, // 满员时 TryWrite 返回 false,由调用方明确拒绝
        });

    /// <summary>已入队但尚未完成(执行结束/失败均解除)的作业键,去重判定用。</summary>
    private readonly HashSet<string> pendingKeys = new(StringComparer.Ordinal);
    // 审查 N-19(2026-09-09):锁对象与被保护集合分离——lock(pendingKeys) 把锁身份暴露给
    // 所有能拿到该集合的代码(反模式);.NET 9+ 专用 System.Threading.Lock 语义更明确
    private readonly Lock pendingKeysGate = new();

    public bool TryEnqueue(ManualSyncRequest request)
    {
        lock (pendingKeysGate)
        {
            if (!pendingKeys.Add(request.Key))
            {
                return false; // 同一作业已在队列中或执行中
            }
        }

        if (channel.Writer.TryWrite(request))
        {
            return true;
        }

        lock (pendingKeysGate)
        {
            pendingKeys.Remove(request.Key);
        }

        return false; // 队列已满
    }

    /// <summary>作业完成(成功或失败)后解除去重标记,允许再次触发。Worker 消费侧调用。</summary>
    internal void OnCompleted(ManualSyncRequest request)
    {
        lock (pendingKeysGate)
        {
            pendingKeys.Remove(request.Key);
        }
    }

    public IAsyncEnumerable<ManualSyncRequest> ReadAllAsync(CancellationToken ct) => channel.Reader.ReadAllAsync(ct);
}

/// <summary>消费手动触发队列:逐个执行 ETL;AuditService 是 Scoped,经 scope 解析。</summary>
public sealed class ManualSyncWorker(
    ManualSyncQueue queue,
    SyncDaemonService daemon,
    JobStore jobStore,
    IConfiguration configuration,
    IServiceScopeFactory scopeFactory,
    ILogger<ManualSyncWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var request in queue.ReadAllAsync(stoppingToken))
        {
            try
            {
                await RunOneAsync(request, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // 单条失败不影响后续排队项
                logger.LogRedactedError(ex, "手动同步作业 {Job} 后台执行异常", request.Key);
            }
            finally
            {
                // 审查 MIG-NET-07:完成/失败均解除去重标记,作业允许再次触发
                queue.OnCompleted(request);
            }
        }
    }

    /// <summary>执行一条手动触发:与 daemon 抢同一把 advisory lock,抢到后执行并落审计。</summary>
    private async Task RunOneAsync(ManualSyncRequest request, CancellationToken ct)
    {
        var job = await jobStore.FindAsync(request.Key, ct);
        if (job is null)
        {
            await WriteAuditAsync(request, $"作业不存在:{request.Key}");
            return;
        }

        if (!job.Enabled)
        {
            await WriteAuditAsync(request, "作业已停用,手动触发被拒绝");
            return;
        }

        await using var pg = await Db.OpenPgAsync(configuration, ct);
        if (!await TryAcquireLockAsync(pg, ct))
        {
            await WriteAuditAsync(request, "已有同步在执行(daemon 或其他手动触发),本次手动触发被放弃");
            return;
        }

        // 抢到锁:执行作业;结束/异常都由 await using 释放连接 → 会话锁自动释放
        try
        {
            await daemon.RunJobAsync(JobStore.ToRuntimeJob(job), ct);
            await WriteAuditAsync(request, "手动同步成功");
        }
        catch (Exception ex)
        {
            // 审查 L-7:与 CLI 路径(FormatCliException)同口径——Npgsql/MySql 异常消息可能携带连接串片段,落审计前抹除
            await WriteAuditAsync(request, $"手动同步失败:{ExceptionRedactor.Redact(ex.Message)}");
        }
    }

    private async Task<bool> TryAcquireLockAsync(NpgsqlConnection pg, CancellationToken ct) =>
        await Db.TryAdvisoryLockAsync(pg, SyncDaemonService.DaemonLockKey, ct);

    private async Task WriteAuditAsync(ManualSyncRequest request, string action)
    {
        // 审计走独立 scope:Worker 是单例,AuditService 是 Scoped(SQLite 上下文工厂线程安全)
        using var scope = scopeFactory.CreateScope();
        var audit = scope.ServiceProvider.GetRequiredService<AuditService>();
        await audit.WriteAsync(request.UserId, action, $"作业 {request.Key},操作人 {request.Username}");
    }
}
