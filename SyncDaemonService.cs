using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Services;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator;

/// <summary>
/// 常驻调度:每个调度周期从 SQLite 作业表(JobStore)重读启用作业(网页改配置即时生效),
/// 对"到期"的作业逐个执行——到期判定 = etl_sync_state.last_run_at + 每表周期 ≤ 现在,
/// 调度状态即水位状态,进程重启/断电后自然续跑,不依赖内存定时器。
/// 单作业失败只记日志不影响其他作业;作业串行执行(老库 5.7 与写入端都很脆弱,不并发压它)。
/// 单实例保护:PostgreSQL advisory lock(TODO-2026-9-2 阶段 2.2),拿不到锁本轮整体跳过;
/// 会话锁每轮结束即释放,给网页手动触发留出窗口。
/// 每次作业执行落 etl_sync_runs 运行明细;$sensorReadings 作业额外做停滞/落后/失败/时钟异常判定并直写 alert_events。
/// </summary>
public sealed class SyncDaemonService(
    IConfiguration configuration,
    IOptions<Infrastructure.MigratorOptions> options,
    ILogger<SyncDaemonService> logger,
    JobStore jobStore,
    TimeProvider timeProvider,
    MirrorSync mirrorSync,
    SensorReadingPipeline pipeline) : BackgroundService
{
    // 审查 N-11(2026-09-09):可选依赖(JobStore?=null/TimeProvider?=null)改必填——装配缺失在
    // DI 构建期硬失败,不再方法体内 null 兜底静默降级;配置不再每次 GetValue 重新解析
    /// <summary>时间源(技术债清单 3.5/A-16 剩余):北京墙钟系统实现;测试可注入固定时钟。</summary>
    private TimeProvider Clock { get; } = timeProvider;

    /// <summary>作业周期配置非法或缺失时的兜底调度间隔:1 小时(只推迟不丢失,下一轮重新判定到期)。</summary>
    private static readonly TimeSpan FallbackInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// advisory lock 锁键(双实例部署时只有一个能拿到会话锁;网页手动触发/CLI 共用此键)。
    /// S-10:固定为编译期常量 64 位整数(ASCII "XSBIGDAT" 的十六进制),替代原字符串 + hashtext——
    /// hashtext 跨 PG 大版本不保证稳定且有碰撞可能;直接传 bigint 可移植且零碰撞。
    /// </summary>
    internal const long DaemonLockKey = 0x5853_4249_4744_4154L;

    /// <summary>锁会话:会话级 advisory lock,进程退出由 PostgreSQL 自动释放,无 PID 残留问题。</summary>
    private NpgsqlConnection? lockConnection;

    /// <summary>是否真正持有 advisory lock:持有关系用独立字段表达,避免"连接开着但锁没拿到"的假持有(C-P0-1)。</summary>
    private bool lockHeld;

    /// <summary>上次运行明细清理时刻(审查 B-1:按小时节流,清理本身有代价)。</summary>
    private DateTime? lastRunHistoryTrimAt;

    /// <summary>停滞/落后判定阈值与告警静默窗口(生产配置固化,分钟)。</summary>
    private TimeSpan StagnationThreshold => TimeSpan.FromMinutes(options.Value.StagnationThresholdMinutes);
    private TimeSpan AlertCooldown => TimeSpan.FromMinutes(options.Value.StagnationAlertCooldownMinutes);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var tick = TimeSpan.FromSeconds(options.Value.DaemonTickSeconds);
        logger.LogInformation("调度已启动:作业来源 SQLite sync_jobs 表,巡检间隔 {Tick},停滞阈值 {Stagnation} 分钟,告警静默 {Cooldown} 分钟",
            tick, StagnationThreshold.TotalMinutes, AlertCooldown.TotalMinutes);

        // P-3:固定 schema(水位/隔离/健康表)只在进程启动时引导一次,不再随 tick/作业重复执行;
        // PG 暂不可用时短退避重试(保持"启动失败不炸主机、下一轮再试"的既有韧性)
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var bootstrapPg = await Db.OpenPgAsync(configuration, stoppingToken);
                await SchemaBootstrap.EnsureAllAsync(bootstrapPg, stoppingToken, pipeline, logger);
                logger.LogInformation("schema 引导完成(一次性)");
                break;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break; // 正常停机
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "schema 引导失败,10s 后重试");
                await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
            }
        }

        using var timer = new PeriodicTimer(tick);
        // 顶层兜底:任何未捕获异常只终止本轮并短退避,不让 daemon 整体静默停止(C-P0-2)
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!await timer.WaitForNextTickAsync(stoppingToken))
                {
                    break;
                }

                await RunTickAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break; // 正常停机
            }
            catch (Exception ex)
            {
                logger.LogRedactedError(ex, "调度本轮异常,退避 10s 后继续");
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    /// <summary>单个调度周期:拿锁→读作业→执行;无论成败锁释放都在 finally(C-P0-1)。</summary>
    private async Task RunTickAsync(CancellationToken ct)
    {
        try
        {
            // 单实例保护:整体 daemon 一把会话锁;异常退出后连接断开锁自动释放
            if (!await TryAcquireDaemonLockAsync(ct))
            {
                logger.LogWarning("已有 daemon 实例持有 advisory lock,本轮跳过");
                return;
            }

            List<SyncJob> jobs;
            try
            {
                jobs = await jobStore.LoadDueJobsAsync(ct);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "作业表读取失败,本轮跳过");
                return;
            }

            if (jobs.Count == 0)
            {
                logger.LogDebug("无待调度作业(select add 添加)");
                return;
            }

            // P-6:本轮所有作业的到期判定共用一条 PG 连接(原先每作业每 tick 各开一条);
            // 作业执行仍各自开独立连接。水位表等固定 DDL 已由启动时 SchemaBootstrap 一次性引导(P-3)
            await using NpgsqlConnection? duePg = await Db.OpenPgAsync(configuration, ct);

            foreach (var job in jobs)
            {
                if (ct.IsCancellationRequested)
                {
                    break;
                }

                try
                {
                    if (await IsDueAsync(job, duePg, ct))
                    {
                        await RunJobAsync(job, ct);
                    }
                }
                catch (Exception ex)
                {
                    // 单作业失败不影响其他作业;下一轮到期判定仍会重试
                    logger.LogRedactedError(ex, "作业 {Job} 执行失败", job.Table);
                }
            }
        }
        finally
        {
            // 本轮结束即释放会话锁,给网页手动触发(ManualRunner)留出执行窗口;下一轮重新获取
            await ReleaseDaemonLockAsync();
        }
    }

    /// <summary>释放会话锁:断开专用连接即可,锁随会话消失;持有标志同步复位。</summary>
    private async Task ReleaseDaemonLockAsync()
    {
        lockHeld = false;
        if (lockConnection is not null)
        {
            await lockConnection.DisposeAsync();
            lockConnection = null;
        }
    }

    /// <summary>会话级 advisory lock:拿到后在专用连接上保持;连接断开锁自动释放,无需手工解锁。</summary>
    private async Task<bool> TryAcquireDaemonLockAsync(CancellationToken ct)
    {
        if (lockHeld && lockConnection is { State: System.Data.ConnectionState.Open })
        {
            return true; // 本进程已持有(持有标志与连接状态双重校验,防假持有)
        }

        try
        {
            await ReleaseDaemonLockAsync(); // 清理上一轮遗留连接,持有标志一并复位
            lockConnection = await Db.OpenPgAsync(configuration, ct);
            lockHeld = await Db.TryAdvisoryLockAsync(lockConnection, DaemonLockKey, ct);
            if (!lockHeld)
            {
                // 没拿到锁立即释放连接,不留"开着但无锁"的连接(C-P0-1)
                await ReleaseDaemonLockAsync();
            }

            return lockHeld;
        }
        catch (Exception ex)
        {
            logger.LogRedactedError(ex, "advisory lock 获取异常(视为未持有)");
            await ReleaseDaemonLockAsync();
            return false;
        }
    }

    /// <summary>到期判定:state 里没跑过 = 立即跑;否则 last_run_at + 周期 ≤ 现在。
    /// P-6:到期判定连接由 RunTickAsync 每轮一条提供,不再每作业开新连接;
    /// 固定 DDL 已由启动时 SchemaBootstrap 一次性引导(P-3)。
    /// 技术债清单 3.5(A-16 剩余):时间基准经注入的 TimeProvider 取北京墙钟——
    /// etl_sync_state.last_run_at 为北京墙钟语义,宿主本地时间(TZ=UTC 容器)直比会整体偏 8 小时。</summary>
    private async Task<bool> IsDueAsync(SyncJob job, NpgsqlConnection pg, CancellationToken ct)
    {
        var lastRun = await EtlStateStore.GetLastRunAtAsync(pg, StateKeyFor(job), ct);
        var interval = ParseInterval(job);
        return lastRun is null || Infrastructure.BeijingTimeProvider.BeijingNow(Clock) - lastRun >= interval;
    }

    public async Task RunJobAsync(SyncJob job, CancellationToken ct)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        logger.LogInformation("开始作业 {Job}({Mode})", job.Table, job.Mode);
        await using var pg = await Db.OpenPgAsync(configuration, ct);
        var metricsKey = StateKeyFor(job);

        try
        {
            if (job.IsSpecial)
            {
                if (job.Table != "$sensorReadings")
                {
                    throw new InvalidOperationException($"未知特殊管道:{job.Table}");
                }

                await RunSensorReadingsJobAsync(pg, ct);
            }
            else
            {
                await using var mySql = await Db.OpenMySqlAsync(configuration, ct);
                var database = new MySqlConnectionStringBuilder(configuration.GetConnectionString("LegacyMySql")
                    ?? throw new InvalidOperationException("缺少 ConnectionStrings:LegacyMySql")).Database;
                var catalog = await LegacyCatalog.ListTablesAsync(mySql, database, ct);
                var info = catalog.FirstOrDefault(t => t.Name.Equals(job.Table, StringComparison.OrdinalIgnoreCase))
                    ?? throw new InvalidOperationException($"老库中不存在表:{job.Table}");

                var stateKey = MirrorSync.StateKey(job.Table);
                var watermarkBefore = await EtlStateStore.GetLastIdAsync(pg, stateKey, ct);
                var runId = await EtlStateStore.StartRunAsync(pg, stateKey, null, watermarkBefore, ct);
                try
                {
                    var result = await mirrorSync.ExecuteAsync(mySql, pg, database, info, job.Mode, ct);
                    // C-P1-10:水位后值用增量推进后的真实新水位(result.LastId),不再原样填 before
                    await EtlStateStore.FinishRunAsync(pg, runId, true, null, result.LastId, result.Rows, result.Rows, 0, 0, null, ct);
                    // 审查 N-28:镜像导入行数进指标(耗时统一在方法尾部记一次,避免成功路径双记)
                    Infrastructure.MigratorMetrics.RecordRows(metricsKey, result.Rows, 0);
                    // 审查 2026-09-08 B-2:hasNewData 驱动 last_data_at(停滞判定基准)
                    await EtlStateStore.MarkSuccessAsync(pg, stateKey, result.LastId ?? watermarkBefore, ct, result.Rows > 0);
                }
                catch (Exception ex)
                {
                    // 审查 MIG-NET-11:落库/告警的异常文本统一脱敏(可能携带连接串片段),完整异常只进服务日志
                    var brief = Security.ExceptionRedactor.Redact(ex.Message);
                    await EtlStateStore.FinishRunAsync(pg, runId, false, null, null, 0, 0, 0, 0, brief, ct);
                    await EtlStateStore.MarkFailureAsync(pg, stateKey, brief, ct);
                    // 审查 2026-09-08 B-11:镜像作业失败同样走告警(原仅传感器作业有)——
                    // "同步真挂了没人知道"的假可观测不重演;静默窗口去重防每 tick 刷屏
                    await RaiseIfQuietAsync(pg, EtlStateStore.FingerprintFailure,
                        $"镜像作业 {job.Table} 同步失败:{brief}", ct);
                    throw;
                }
            }

            logger.LogInformation("作业 {Job} 完成,耗时 {Seconds:0.0}s", job.Table, sw.Elapsed.TotalSeconds);
            }
            catch
            {
                // 审查 N-28:失败同样记录耗时(经 job.status 标签区分),随后原样上抛走既有失败落账/告警链路
                Infrastructure.MigratorMetrics.RecordJobDuration(metricsKey, ok: false, sw.Elapsed.TotalSeconds);
                throw;
        }
        Infrastructure.MigratorMetrics.RecordJobDuration(metricsKey, ok: true, sw.Elapsed.TotalSeconds);
    }

    /// <summary>
    /// $sensorReadings 作业:前后采样源端 MAX(ID),执行增量同步,随后按 TODO 2.3 状态表判定
    /// 正常/源端停滞/同步落后/同步失败/时钟异常,并按指纹写/恢复 alert_events。
    /// </summary>
    private async Task RunSensorReadingsJobAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        const string key = "$sensorReadings";
        await using var mySql = await Db.OpenMySqlAsync(configuration, ct);
        var live = SensorReadingPipeline.Live;

        var healthBefore = await EtlStateStore.JobHealth.LoadAsync(pg, key, ct);
        var sourceMaxBefore = await QuerySourceMaxIdAsync(mySql, live.Db, live.Table, ct);
        var watermarkBefore = await EtlStateStore.GetLastIdAsync(pg, key, ct);
        var runId = await EtlStateStore.StartRunAsync(pg, key, sourceMaxBefore, watermarkBefore, ct);

        SensorReadingPipeline.LiveSyncStats stats;
        try
        {
            stats = await pipeline.SyncLiveAsync(mySql, pg, ct);
        }
        catch (Exception ex)
        {
            // 审查 MIG-NET-11:同上,统一脱敏
            var brief = Security.ExceptionRedactor.Redact(ex.Message);
            await EtlStateStore.FinishRunAsync(pg, runId, false, null, null, 0, 0, 0, 0, brief, ct);
            await EtlStateStore.MarkFailureAsync(pg, key, brief, ct);
            await RaiseIfQuietAsync(pg, EtlStateStore.FingerprintFailure,
                $"传感器活表同步失败:{brief}\n来源表 {live.Db}.{live.Table},PG 水位 {watermarkBefore},处理建议:检查老库连接与 PG 写入后重跑 daemon。",
                ct);
            throw;
        }

        var watermarkAfter = await EtlStateStore.GetLastIdAsync(pg, key, ct);
        var sourceMaxAfter = await QuerySourceMaxIdAsync(mySql, live.Db, live.Table, ct);
        await EtlStateStore.FinishRunAsync(pg, runId, true, sourceMaxAfter, watermarkAfter,
            stats.Inserted + stats.Quarantined + stats.Skipped, stats.Inserted, stats.Skipped, stats.Quarantined, null, ct);
        // 审查 2026-09-08 B-2:hasNewData = 真的有数据入库(Insertion>0),驱动 last_data_at
        await EtlStateStore.MarkSuccessAsync(pg, key, sourceMaxAfter, ct, stats.Inserted > 0);
        // 审查 N-28:传感器管道导入/隔离行数进指标
        Infrastructure.MigratorMetrics.RecordRows(key, stats.Inserted, stats.Quarantined);
        // 审查 2026-09-08 B-1:空闲批次(源端无新增)时管道不合并任何批次,last_run_at 不会推进,
        // 到期判定会恒真空转——这里补一条 0 行运行记录把 last_run_at 推进到本轮;
        // 并按小时节流清理运行明细(默认保留 500 条),防 etl_sync_runs 无限膨胀
        await EtlStateStore.UpsertRunAsync(pg, null, key, watermarkAfter, TimeSpan.Zero, 0, ct);
        var nowBeijing = Infrastructure.BeijingTimeProvider.BeijingNow(Clock);
        if (lastRunHistoryTrimAt is null || nowBeijing - lastRunHistoryTrimAt >= TimeSpan.FromHours(1))
        {
            lastRunHistoryTrimAt = nowBeijing;
            await EtlStateStore.TrimRunHistoryAsync(pg, ct);
        }
        // ---- 状态判定(TODO 2.3;M-3:阈值逻辑抽为纯函数 HealthEvaluator,daemon 只做动作翻译) ----
        var healthAfter = await EtlStateStore.JobHealth.LoadAsync(pg, key, ct) ?? healthBefore;
        var verdicts = HealthEvaluator.Evaluate(new HealthEvaluationInput(
            healthBefore, healthAfter, sourceMaxBefore, sourceMaxAfter, watermarkAfter,
            $"{live.Db}.{live.Table}", stats, StagnationThreshold, nowBeijing));

        foreach (var verdict in verdicts)
        {
            switch (verdict)
            {
                case HealthVerdict.Raise raise:
                    // 告警写失败不阻断同步主流程(静默窗口去重在 RaiseAsync 内)
                    await RaiseIfQuietAsync(pg, raise.Fingerprint, raise.Message, ct);
                    break;
                case HealthVerdict.Resolve resolve:
                    await EtlStateStore.ResolveAsync(pg, resolve.Fingerprint, resolve.RecoveryNote, ct);
                    break;
                case HealthVerdict.SetLagSince lag:
                    await EtlStateStore.SetLagSinceAsync(pg, key, lag.Since, ct);
                    break;
            }
        }
    }

    /// <summary>源表 MAX(ID) 采样;查询失败不吞——由调用方按同步失败处理。</summary>
    private static async Task<long> QuerySourceMaxIdAsync(MySqlConnection mySql, string db, string table, CancellationToken ct)
    {
        await using var cmd = mySql.CreateCommand();
        cmd.CommandText = $"SELECT COALESCE(MAX(ID), 0) FROM {MirrorSync.MySqlIdent(db)}.{MirrorSync.MySqlIdent(table)}";
        cmd.CommandTimeout = 120;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    /// <summary>告警写入(静默窗口去重在 RaiseAsync 内);失败只记日志,不阻断同步主流程。</summary>
    private async Task RaiseIfQuietAsync(NpgsqlConnection pg, string fingerprint, string content, CancellationToken ct)
    {
        try
        {
            if (await EtlStateStore.RaiseAsync(pg, fingerprint, content, AlertCooldown, ct))
            {
                logger.LogWarning("已产生同步告警 {Fingerprint}:{Summary}", fingerprint, content.Split('\n')[0]);
            }
        }
        catch (Exception ex)
        {
            logger.LogRedactedError(ex, "告警写入失败(指纹 {Fingerprint})", fingerprint);
        }
    }

    internal static string StateKeyFor(SyncJob job) => job.IsSpecial ? job.Table : MirrorSync.StateKey(job.Table);

    internal TimeSpan ParseInterval(SyncJob job)
    {
        try
        {
            return SyncJobConfig.ParseEvery(job.Every!);
        }
        catch (Exception)
        {
            logger.LogWarning("作业 {Job} 周期 \"{Every}\" 非法,回退 {Fallback}", job.Table, job.Every, FallbackInterval);
            return FallbackInterval;
        }
    }

}
