using System.Text.Json;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Tests;

/// <summary>
/// S1-01 契约兼容样本:旧载荷缺可选字段、未知状态字符串、未知枚举值均不得被静默改写。
/// 新/旧消费者的组合以同一份 DTO 行为验证;N-1 真实消费者等价于基线链接源码的冻结样本。
/// </summary>
public sealed class ControlContractCompatibilityTests
{
    [Fact]
    public void OldSubmitPayload_WithoutOptionalFields_UsesDefaults()
    {
        var request = JsonSerializer.Deserialize<SubmitRequest>(
            """{"jobKey":"mirror/yw_test_table"}""", ControlContract.Json);

        Assert.NotNull(request);
        Assert.Equal("mirror/yw_test_table", request!.JobKey);
        Assert.Null(request.IdempotencyKey);
        Assert.Null(request.Parameters);
        Assert.Null(request.Mode);
        Assert.Null(request.Limit);
        Assert.Null(request.ParentRequestId);
    }

    [Fact]
    public void NewSubmitPayload_WithUnknownExtraField_IsForwardCompatible()
    {
        var request = JsonSerializer.Deserialize<SubmitRequest>(
            """{"jobKey":"$sensorReadings","mode":"incremental","futureField":{"a":1}}""",
            ControlContract.Json);

        Assert.NotNull(request);
        Assert.Equal("$sensorReadings", request!.JobKey);
        Assert.Equal("incremental", request.Mode);
    }

    [Fact]
    public void UnknownRequestStatus_RoundTrips_WithoutSilentMapping()
    {
        var original = new RequestAccepted(Guid.CreateVersion7(), "future-status", false, null);
        var json = JsonSerializer.Serialize(original, ControlContract.Json);
        var restored = JsonSerializer.Deserialize<RequestAccepted>(json, ControlContract.Json);

        Assert.NotNull(restored);
        Assert.Equal("future-status", restored!.Status);
        Assert.False(restored.Replayed);
    }

    [Fact]
    public void UnknownEnumValue_IsRejected_NotMappedToDefault()
    {
        Assert.False(Enum.TryParse<JobKind>("future-kind", ignoreCase: true, out _));
        Assert.False(Enum.TryParse<ActorRole>("supervisor", ignoreCase: true, out _));
    }

    [Fact]
    public void LegacyContractConstants_RemainStable()
    {
        // 基线消费者(链接源码)依赖的共享契约值不得在包版本内漂移
        Assert.Equal("legacy_mirror.quarantine_readings", XsBigData.Contracts.EtlSchema.QuarantineTable);
        Assert.Equal("pending", XsBigData.Contracts.EtlSchema.StatusPending);
        Assert.Equal("sensor_readings", XsBigData.Contracts.EtlSchema.SensorReadingsTable);
        Assert.Equal(5, XsBigData.Contracts.AlertContract.SyncTargetType);
        Assert.Equal(1, ControlContract.Current);
    }
}
