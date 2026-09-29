namespace XsBigData.Contracts;

/// <summary>
/// alert_events 直写契约(M-1 单一真源):migrator daemon 同步健康告警写入 alert_events 的字段约定
/// 与告警指纹。取值与 API 侧领域枚举一一对应(XsBigData.Api AlertTargetType.Sync = 5、
/// AlertNotifyState.Skipped = 3),任何一侧调整取值必须同步本常量与对方枚举——
/// 此前对应关系只存在于注释,是最容易静默漂移的跨进程约定。
/// </summary>
public static class AlertContract
{
    /// <summary>同步类告警归属:AlertTargetType.Sync(无实体,TargetId 恒 0)。</summary>
    public const int SyncTargetType = 5;

    /// <summary>同步类告警无具体业务实体,恒为 0。</summary>
    public const int SyncTargetId = 0;

    /// <summary>同步类告警类型:故障类(与 API 侧 Fault 语义一致)。</summary>
    public const int SyncAlertType = 4;

    /// <summary>同步管道写入的告警通知态:AlertNotifyState.Skipped(系统自动产生、无需人工通知)。</summary>
    public const int SyncNotifyState = 3;

    // ---- 告警指纹(存 alert_events.memo 前缀;静默窗口去重与恢复判定按指纹进行) ----
    /// <summary>源端采集停滞。</summary>
    public const string FingerprintStagnation = "legacy-sensor-live-stagnation";
    /// <summary>同步执行失败。</summary>
    public const string FingerprintFailure = "legacy-sensor-sync-failure";
    /// <summary>水位持续落后源端。</summary>
    public const string FingerprintLag = "legacy-sensor-sync-lag";
    /// <summary>源端上报时间远期漂移。</summary>
    public const string FingerprintClockDrift = "legacy-sensor-clock-drift";
}
