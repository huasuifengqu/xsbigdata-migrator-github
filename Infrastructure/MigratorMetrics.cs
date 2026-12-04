using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace XsBigData.Migrator.Infrastructure;

/// <summary>
/// ETL 指标单一打点处(审查 N-28):导入行数/隔离行数/作业耗时/连败数,经 System.Diagnostics.Metrics
/// 暴露为 Meter "XsBigData.Migrator"。装配见 MigratorStartup.AddMigratorCore——默认注册 Meter 与
/// 运行时计数但不外发;配置 Migrator:OtlpEndpoint 后经 OTLP 推送到采集器(Prometheus/Collector 自选)。
/// 打点失败绝不阻断同步主流程:纯内存聚合,无 IO。
/// </summary>
public static class MigratorMetrics
{
    public const string MeterName = "XsBigData.Migrator";

    private static readonly Meter Meter = new(MeterName, "1.0.0");

    /// <summary>导入 PG 的行数(镜像表 rows / 传感器管道 inserted)。</summary>
    public static readonly Counter<long> ImportedRows =
        Meter.CreateCounter<long>("xsbigdata.migrator.import.rows", unit: "{row}", description: "已导入 PG 的行数");

    /// <summary>源端坏值/越界行转入隔离的行数(传感器管道)。</summary>
    public static readonly Counter<long> QuarantinedRows =
        Meter.CreateCounter<long>("xsbigdata.migrator.quarantine.rows", unit: "{row}", description: "转入隔离的行数");

    /// <summary>单次作业执行耗时(成功与失败都记录,失败经 job.status 标签区分)。</summary>
    public static readonly Histogram<double> JobDuration =
        Meter.CreateHistogram<double>("xsbigdata.migrator.job.duration", unit: "s", description: "作业执行耗时");

    /// <summary>各作业当前连续失败次数(标记成功清零;读侧为 ObservableGauge,拉取时逐 job 上报)。</summary>
    private static readonly ConcurrentDictionary<string, int> ConsecutiveFailures = new();

    private static readonly ObservableGauge<int> ConsecutiveFailuresGauge =
        Meter.CreateObservableGauge(
            "xsbigdata.migrator.consecutive.failures",
            observeValues: () => ConsecutiveFailures.Select(kv =>
                new Measurement<int>(kv.Value, new KeyValuePair<string, object?>("job.key", kv.Key))),
            description: "作业当前连续失败次数(成功即清零)");

    private static readonly KeyValuePair<string, object?> StatusOk = new("job.status", "ok");
    private static readonly KeyValuePair<string, object?> StatusFailed = new("job.status", "failed");

    /// <summary>记录一次作业的行数产出(镜像只有导入;传感器管道含隔离)。</summary>
    public static void RecordRows(string jobKey, long importedRows, long quarantinedRows)
    {
        ImportedRows.Add(importedRows, new KeyValuePair<string, object?>("job.key", jobKey));
        if (quarantinedRows > 0)
        {
            QuarantinedRows.Add(quarantinedRows, new KeyValuePair<string, object?>("job.key", jobKey));
        }
    }

    /// <summary>记录一次作业的执行耗时(成功与失败都记,失败由 job.status 标签区分)。</summary>
    public static void RecordJobDuration(string jobKey, bool ok, double durationSeconds)
    {
        JobDuration.Record(durationSeconds, ok ? StatusOk : StatusFailed, new KeyValuePair<string, object?>("job.key", jobKey));
    }

    /// <summary>回写作业连败计数(成功传 0 清零;由 EtlStateStore 落账处调用)。</summary>
    public static void SetConsecutiveFailures(string jobKey, int count) => ConsecutiveFailures[jobKey] = count;

    private static readonly Counter<long> Batches = Meter.CreateCounter<long>("xsbigdata.migrator.batch.commits", "{batch}");
    private static readonly Counter<long> RelayHeartbeat = Meter.CreateCounter<long>("xsbigdata.migrator.relay.heartbeat", "{heartbeat}");
    private static readonly Counter<long> Attempts = Meter.CreateCounter<long>("xsbigdata.migrator.job.attempts", "{attempt}");

    private sealed record HealthMeasurements(Measurement<int>[] Jobs, Measurement<double>[] QueueAge);
    private static HealthMeasurements healthMeasurements = new([], []);

    private static readonly ObservableGauge<int> HealthJobs = Meter.CreateObservableGauge(
        "xsbigdata.migrator.health.jobs", () => Volatile.Read(ref healthMeasurements).Jobs, "{job}");
    private static readonly ObservableGauge<double> QueueAge = Meter.CreateObservableGauge(
        "xsbigdata.migrator.queue.oldest.age", () => Volatile.Read(ref healthMeasurements).QueueAge, "s");

    public static void RecordCommittedBatch(string kind, long inserted, long quarantined)
    {
        var tag = Kind(kind);
        Batches.Add(1, tag);
        if (inserted > 0)
        {
            ImportedRows.Add(inserted, tag);
        }
        if (quarantined > 0)
        {
            QuarantinedRows.Add(quarantined, tag);
        }
    }

    public static void RecordAttempt(string kind, string status, double seconds)
    {
        var statusTag = new KeyValuePair<string, object?>("job.status",
            status is "succeeded" or "failed" or "interrupted" or "canceled" ? status : "other");
        Attempts.Add(1, Kind(kind), statusTag);
        JobDuration.Record(seconds, Kind(kind), statusTag);
    }

    public static void RecordRelayHeartbeat() => RelayHeartbeat.Add(1);

    // ---- S4-02 阀门派发/回执观测 -------------------------------------------------
    private static readonly Counter<long> ValveDispatch =
        Meter.CreateCounter<long>("xsbigdata.migrator.valve.dispatch", "{command}", "阀门派发尝试(按模式与结果)");

    private static readonly Histogram<double> ValveReceiptLatency =
        Meter.CreateHistogram<double>("xsbigdata.migrator.valve.receipt.latency", unit: "s", description: "派发到回执的延迟");

    private sealed record ValveMeasurements(Measurement<long>[] States, Measurement<double>[] Ages);
    private static ValveMeasurements valveMeasurements = new([], []);

    private static readonly ObservableGauge<long> ValveStates = Meter.CreateObservableGauge(
        "xsbigdata.migrator.valve.intents", () => Volatile.Read(ref valveMeasurements).States, "{intent}",
        "阀门派发意图数(按状态)");

    private static readonly ObservableGauge<double> ValveAge = Meter.CreateObservableGauge(
        "xsbigdata.migrator.valve.oldest.age", () => Volatile.Read(ref valveMeasurements).Ages, "s",
        "最老未确认阀门命令与平均回执延迟");

    /// <summary>派发尝试打点(mode=idempotent/conservative;result=sent/hold/retry)。</summary>
    public static void RecordValveDispatch(string mode, string result) =>
        ValveDispatch.Add(1,
            new KeyValuePair<string, object?>("valve.mode", mode is "idempotent" or "conservative" ? mode : "other"),
            new KeyValuePair<string, object?>("valve.result", result is "sent" or "hold" or "retry" ? result : "other"));

    /// <summary>回执延迟打点(秒)。</summary>
    public static void RecordValveReceipt(double seconds) => ValveReceiptLatency.Record(seconds);

    /// <summary>每轮刷新意图状态快照(待处理/待核对/已确认/失败)与最老命令/回执延迟。</summary>
    public static void RecordValveSnapshot(
        long pending, long unverified, long confirmed, long failed, double oldestSeconds, double receiptLatencySeconds)
    {
        var states = new[]
        {
            new Measurement<long>(pending, new KeyValuePair<string, object?>("valve.state", "pending")),
            new Measurement<long>(unverified, new KeyValuePair<string, object?>("valve.state", "unverified")),
            new Measurement<long>(confirmed, new KeyValuePair<string, object?>("valve.state", "confirmed")),
            new Measurement<long>(failed, new KeyValuePair<string, object?>("valve.state", "failed")),
        };
        Volatile.Write(ref valveMeasurements, new ValveMeasurements(states,
            [new Measurement<double>(oldestSeconds, new KeyValuePair<string, object?>("valve.metric", "oldest")),
             new Measurement<double>(receiptLatencySeconds, new KeyValuePair<string, object?>("valve.metric", "latency"))]));
    }

    public static void RecordHealthSnapshot(IEnumerable<(string Kind, string State, double? QueueAgeSeconds)> jobs)
    {
        var groups = jobs.GroupBy(row => Kind(row.Kind)).ToArray();
        var counts = groups.SelectMany(kind => kind.GroupBy(row => BoundedState(row.State))
            .Select(state => new Measurement<int>(state.Count(), kind.Key, new("health.state", state.Key)))).ToArray();
        var queue = groups.Select(kind => new Measurement<double>(kind.Max(row => row.QueueAgeSeconds ?? 0), kind.Key)).ToArray();
        Volatile.Write(ref healthMeasurements, new(counts, queue));
    }

    public static void AddControlMetrics(IServiceCollection services, IConfiguration config, string service)
    {
        var endpoint = config["Control:OtlpEndpoint"] ?? config["Migrator:OtlpEndpoint"];
        services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(service))
            .WithMetrics(metrics =>
            {
                metrics.AddMeter(MeterName);
                if (!string.IsNullOrWhiteSpace(endpoint))
                {
                    metrics.AddOtlpExporter(options => options.Endpoint = new Uri(endpoint));
                }
            });
    }

    private static KeyValuePair<string, object?> Kind(string kind) => new("job.kind",
        kind is "mirror" or "mirror-cdc" or "sensor-pipeline" or "history" or "map" or "seed-catalog" or "census" or "replay-quarantine"
            ? kind : "other");

    private static string BoundedState(string state) =>
        state is "disabled" or "paused" or "never-run" or "healthy" or "idle" or "running" or "queued" or "retrying"
            or "canceled" or "cancel-requested" or "failed" or "lagging" or "overdue" or "source-stale" ? state : "other";
}
