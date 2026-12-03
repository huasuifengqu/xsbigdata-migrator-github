using System.Text.Json;

namespace XsBigData.Contracts.Control;

/// <summary>
/// 控制面契约版本(S1-01)。主系统与迁移器按此版本协商;新增可空字段保持向后兼容,
/// 删除/改义必须提升主版本并提供 N-1 兼容窗口。
/// </summary>
public static class ControlContract
{
    public const int Current = 1;

    /// <summary>应用命令(Web/CLI/Worker 共用)的 HTTP/CLI 字段名与状态值。</summary>
    public const string DateFormat = "O";

    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };
}

public enum RequestStatus
{
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
    CancelRequested,
}

public enum AttemptStatus
{
    Running,
    Succeeded,
    Failed,
    Interrupted,
    Canceled,
    /// <summary>S1-04 导入的旧版 running 记录:已登记、待确认旧写入方退出后再标中断。</summary>
    LegacyRunning,
}

public enum TriggerSource
{
    Web,
    Cli,
    Api,
    Schedule,
}

public enum JobKind
{
    Mirror,
    SensorPipeline,
    History,
    Map,
    SeedCatalog,
    ReplayQuarantine,
    Census,
}

public enum ActorRole
{
    Viewer,
    Operator,
    Worker,
    Relay,
    Query,
}

/// <summary>提交请求的参数指纹与可选覆盖项。参数指纹由服务端按规范 JSON 计算,调用方不得传入。</summary>
public sealed record SubmitRequest(
    string JobKey,
    string? IdempotencyKey = null,
    JsonElement? Parameters = null,
    string? Mode = null,
    long? Limit = null,
    Guid? ParentRequestId = null);

public sealed record RequestAccepted(
    Guid RequestId,
    string Status,
    bool Replayed,
    string? QueueReason);

public sealed record RequestView(
    Guid RequestId,
    Guid JobId,
    string JobKey,
    string JobKind,
    string Status,
    string TriggerSource,
    string? CallerId,
    string ParameterFingerprint,
    JsonElement Parameters,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt,
    string? LastError,
    string? QueueReason,
    IReadOnlyList<AttemptView> Attempts,
    IReadOnlyList<BatchView> Batches);

public sealed record AttemptView(
    Guid AttemptId,
    int AttemptNo,
    string WorkerInstance,
    string Status,
    DateTimeOffset StartedAt,
    DateTimeOffset? LeaseUntil,
    DateTimeOffset? FinishedAt,
    string? LastError,
    long? LastCommittedBatchNo);

public sealed record BatchView(
    Guid BatchId,
    int StepNo,
    int SeqNo,
    long InputFrom,
    long InputTo,
    long ScannedRows,
    long InsertedRows,
    long UpdatedRows,
    long UnchangedRows,
    long QuarantinedRows,
    long CheckpointAfter,
    DateTimeOffset CommittedAt);

public sealed record CancelRequestResult(Guid RequestId, string Status, bool EffectiveAtBatchBoundary);

/// <summary>稳定的错误码(CLI 退出码/HTTP 状态映射的唯一依据)。</summary>
public static class ControlErrors
{
    public const string NotFound = "not-found";
    public const string Conflict = "conflict";
    public const string Forbidden = "forbidden";
    public const string Invalid = "invalid";
    public const string Unavailable = "unavailable";
    public const string LeaseLost = "lease-lost";
    public const string NeedsReconciliation = "needs-reconciliation";
}

public sealed record ControlProblem(string Code, string Message);

/// <summary>请求编号对外展示格式(UUIDv7,稳定、可按创建时间粗排序)。</summary>
public static class RequestId
{
    public static Guid New() => Guid.CreateVersion7();
}
