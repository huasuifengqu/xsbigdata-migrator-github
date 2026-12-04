namespace XsBigData.Migrator;

/// <summary>
/// M-3:同步健康判定输入(纯数据快照,无连接/无副作用)。
/// HealthBefore = 本轮执行前的状态行快照,HealthAfter = 落账后的状态行快照(成功落账会清连败/刷 last_success_at)。
/// Now 由调用方注入,判定不取 DateTime.Now,保证可单测。
/// </summary>
public sealed record HealthEvaluationInput(
    EtlStateStore.JobHealth? HealthBefore,
    EtlStateStore.JobHealth? HealthAfter,
    long SourceMaxBefore,
    long SourceMaxAfter,
    long WatermarkAfter,
    string SourceTable,
    SensorReadingPipeline.LiveSyncStats Stats,
    TimeSpan StagnationThreshold,
    DateTime Now);

/// <summary>
/// M-3:单项判定结论,daemon 仅按序翻译为 RaiseAsync/ResolveAsync/SetLagSinceAsync 调用。
/// 用动作 record 而非 (Fingerprint, ShouldRaise, ShouldResolve, Message) 元组:
/// 落后分支除告警外还携带 lag_since 落库动作,动作序列比布尔组合更贴合原语义。
/// </summary>
public abstract record HealthVerdict
{
    /// <summary>写告警(静默窗口去重仍在 EtlStateStore.RaiseAsync 内做)。</summary>
    public sealed record Raise(string Fingerprint, string Message) : HealthVerdict;

    /// <summary>恢复同指纹未恢复告警(无活动告警时为无操作,ResolveAsync 自身幂等)。</summary>
    public sealed record Resolve(string Fingerprint, string RecoveryNote) : HealthVerdict;

    /// <summary>更新 lag_since 观测时刻(Since = null 表示落后已消除)。</summary>
    public sealed record SetLagSince(DateTime? Since) : HealthVerdict;
}

public sealed record JobHealthInput(
    bool Disabled, bool Scheduled, bool Paused, DateTimeOffset ActivatedAt, int IntervalSeconds,
    DateTimeOffset? FirstDueAt, DateTimeOffset? LastSuccessAt, DateTimeOffset? FirstSuccessAt,
    DateTimeOffset? LastChangeAt, bool LastSuccessChanged, string? LastOutcome,
    string? LastFinishedStatus, string? Activity, long? Backlog, int ExpectedUpdateSeconds, DateTimeOffset Now);

public sealed record JobHealthAssessment(string State, string? Issue = null);

/// <summary>
/// M-3:传感器活表同步的健康判定纯函数——同样的输入永远产出同样的动作序列,
/// 不碰数据库、不取当前时间。阈值逻辑(停滞/落后/时钟异常)是运维可靠性核心,抽出来才可单测。
/// 判定顺序与文案与改造前 RunSensorReadingsJobAsync 的内联实现逐字一致。
/// </summary>
public static class HealthEvaluator
{
    /// <summary>时钟异常阈值:数据时间超过 now + 1 天视为时钟漂移(TODO 2.3)。</summary>
    public static readonly TimeSpan ClockDriftThreshold = TimeSpan.FromDays(1);

    public static JobHealthAssessment Evaluate(JobHealthInput input)
    {
        if (input.Disabled)
        {
            return new("disabled");
        }

        if (input.Paused)
        {
            return new("paused", "paused");
        }

        var firstDue = input.FirstDueAt ?? input.ActivatedAt.AddSeconds(input.IntervalSeconds);
        var due = input.LastSuccessAt is { } success && success >= input.ActivatedAt
            ? success.AddSeconds(input.IntervalSeconds) : firstDue;
        var overdue = input.Scheduled && (input.Now - due).TotalSeconds >= Math.Max(15L, 2L * input.IntervalSeconds);
        var active = input.Activity is "running" or "retrying" or "cancel-requested";
        var caughtUp = input.Backlog is null or <= 0;
        var reference = input.LastChangeAt ?? input.FirstSuccessAt;
        var stale = input.Scheduled && input.ExpectedUpdateSeconds > 0 && reference is { } observed
            && (input.Now - observed).TotalSeconds >= input.ExpectedUpdateSeconds;
        var issue = input.LastOutcome == "failed" ? "failed"
            : !caughtUp && (overdue || (!active && input.LastFinishedStatus == "succeeded")) ? "lagging"
            : overdue ? "overdue"
            : stale ? "source-stale"
            : null;

        if (input.Activity is { } activity)
        {
            return new(activity == "queued" && issue is not null ? issue : activity, issue);
        }

        if (input.LastFinishedStatus == "canceled")
        {
            return new("canceled", issue);
        }

        return new(issue ?? (input.LastSuccessAt is null ? "never-run" : input.LastSuccessChanged ? "healthy" : "idle"), issue);
    }

    public static IReadOnlyList<HealthVerdict> Evaluate(HealthEvaluationInput input)
    {
        var verdicts = new List<HealthVerdict>();
        var before = input.HealthBefore;
        // 状态行缺失(首跑)时以执行前快照兜底,与改造前 "?? healthBefore" 一致
        var health = input.HealthAfter ?? before;
        var after = input.SourceMaxAfter;
        var watermark = input.WatermarkAfter;
        var stagnation = input.StagnationThreshold;
        var common = $"\n来源表 {input.SourceTable},源端 max ID {after},PG 水位 {watermark},最后成功同步 {health?.LastSuccessAt:yyyy-MM-dd HH:mm:ss}";

        // 1. 时钟异常:本轮见到的最大上报时间超过 now + 1 天(保留原值仅告警)
        if (input.Stats.MaxReportTime is { } maxTime && maxTime > input.Now + ClockDriftThreshold)
        {
            verdicts.Add(new HealthVerdict.Raise(EtlStateStore.FingerprintClockDrift,
                $"源数据存在远期时间(最大 {maxTime:yyyy-MM-dd HH:mm:ss}),疑似源端时钟漂移。{common}\n处理建议:核对采集主机时钟;越界行已按约定保留原值,请人工确认。"));
        }
        else
        {
            verdicts.Add(new HealthVerdict.Resolve(EtlStateStore.FingerprintClockDrift, "上报时间恢复正常范围"));
        }

        // 2. 同步失败恢复:成功后关闭失败告警(本方法只在成功路径被调用)
        verdicts.Add(new HealthVerdict.Resolve(EtlStateStore.FingerprintFailure,
            $"活表同步恢复,水位已到 {watermark}"));

        // 3. 源端停滞:本轮无新增(相对执行前观测的源端 max ID 不变)且最后入库已超阈值,
        //    且本轮成功(连败为 0,失败轮不告停滞)。
        //    审查 2026-09-08 B-2:判定基准改用 last_data_at(仅在真的有数据入库时刷新)——
        //    原 last_success_at 每轮成功都刷新恒为"刚刚",停滞告警永不触发;
        //    last_data_at 为 NULL(新列/自部署以来无数据)时无法判定,保守走恢复分支。
        var noNewData = after <= before?.LastSourceMaxId;
        if (noNewData && health?.LastDataAt is { } lastData && input.Now - lastData > stagnation
            && health.ConsecutiveFailures == 0)
        {
            verdicts.Add(new HealthVerdict.Raise(EtlStateStore.FingerprintStagnation,
                $"源表超过 {stagnation.TotalMinutes:0} 分钟无新增 ID(最后入库 {lastData:yyyy-MM-dd HH:mm:ss},已停滞 {(input.Now - lastData).TotalMinutes:0} 分钟)。{common}\n处理建议:检查前置采集程序与网络,确认是采集链停滞而非同步故障。"));
        }
        else
        {
            verdicts.Add(new HealthVerdict.Resolve(EtlStateStore.FingerprintStagnation,
                $"源表恢复新增,源端 max ID {after}"));
        }

        // 4. 同步落后:成功但水位仍追不上源端(批量持续打满),持续超阈值才告警
        if (watermark < after)
        {
            var lagSince = health?.LagSince ?? input.Now;
            verdicts.Add(new HealthVerdict.SetLagSince(lagSince));
            if (input.Now - lagSince > stagnation)
            {
                verdicts.Add(new HealthVerdict.Raise(EtlStateStore.FingerprintLag,
                    $"同步落后:水位落后源端 {after - watermark} 行且持续超过 {stagnation.TotalMinutes:0} 分钟。{common}\n处理建议:评估批量参数或老库负载,必要时调大 Migrator:BatchSize。"));
            }
        }
        else
        {
            verdicts.Add(new HealthVerdict.SetLagSince(null));
            verdicts.Add(new HealthVerdict.Resolve(EtlStateStore.FingerprintLag, "水位已追平源端"));
        }

        return verdicts;
    }
}
