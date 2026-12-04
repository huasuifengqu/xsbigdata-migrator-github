using System.Text.Json;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>调用方身份与服务端授权边界(CLI/Web 共用)。</summary>
public sealed record ActorContext(string CallerId, ActorRole Role)
{
    public Guid? UserId { get; init; }
    public long? SessionVersion { get; init; }

    public bool IsOperator => Role == ActorRole.Operator;
}

/// <summary>控制面可解释错误:携带稳定错误码,由宿主映射为 HTTP/退出码。</summary>
public sealed class ControlException(string code, string message) : Exception(message)
{
    public string Code { get; } = code;
}

public sealed record JobSnapshot(
    Guid JobId,
    string JobKey,
    string Kind,
    bool Enabled,
    int IntervalSeconds,
    string Mode,
    string? SourceTable,
    Guid RevisionId,
    int SourceEpoch,
    string? Note);

public sealed record RequestSummary(Guid Id, string JobKey, string Status, DateTimeOffset CreatedAt, int Revision);

public sealed record RequestChildView(Guid RequestId, int Position, string JobKey, string Status, string? LastError);

public sealed record RequestGroupView(Guid RequestId, string Status, IReadOnlyList<RequestChildView> Children);

public sealed record ResourceRef(string Key, string DisplayName);

/// <summary>一次领取的完整上下文;执行器据此冻结源世代、资源代次与检查点。</summary>
public sealed record ClaimedRequest(
    Guid RequestId,
    Guid AttemptId,
    int AttemptNo,
    string JobKey,
    string Kind,
    string? SourceTable,
    int SourceEpoch,
    string Mode,
    string CallerId,
    JsonElement Parameters,
    IReadOnlyDictionary<string, long> ResourceGenerations,
    string CheckpointKey,
    string Segment,
    string Projection,
    long Checkpoint,
    DateTimeOffset LeaseUntil);

public sealed record BatchCounts(long Scanned, long Inserted, long Updated, long Unchanged, long Quarantined)
{
    public static readonly BatchCounts Empty = new(0, 0, 0, 0, 0);

    public BatchCounts Add(BatchCounts other) => new(
        Scanned + other.Scanned,
        Inserted + other.Inserted,
        Updated + other.Updated,
        Unchanged + other.Unchanged,
        Quarantined + other.Quarantined);
}

public sealed record BatchResult(Guid BatchId, bool AlreadyCommitted, long CheckpointAfter, BatchCounts Counts);

public static class ResourceKeys
{
    public static string Mirror(string sourceTable) => $"mirror:{sourceTable.ToLowerInvariant()}";

    public static string Sensor(string database, string table) =>
        $"sensor:{database.ToLowerInvariant()}.{table.ToLowerInvariant()}";

    public static string ForJob(JobSnapshot job) => job.Kind switch
    {
        "mirror" => Mirror(job.SourceTable ?? job.JobKey),
        "sensor-pipeline" or "history" or "map" or "replay-quarantine" => Sensor("kyzhty_new", "yw_c_sensordata_tbl"),
        _ => $"job:{job.JobKey.ToLowerInvariant()}",
    };

    public static IEnumerable<string> ForJobResources(JobSnapshot job) => job.Kind switch
    {
        "mirror-cdc" => CdcJob.Tables(job.SourceTable).Select(Mirror).Distinct(StringComparer.Ordinal),
        "seed-catalog" => CatalogSeeder.SourceTables.Select(Mirror).Append(Sensor("kyzhty_new", "yw_c_sensordata_tbl")),
        _ => [ForJob(job)],
    };

}
