using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>失败/成功落账 SQL 语义(常量文本校验,不连库):upsert、不推进水位、截断与计数。</summary>
public class SyncHealthSqlTests
{
    [Fact]
    public void 失败落账_按job_key做upsert_首跑失败也留痕()
    {
        // Assert:ON CONFLICT 仲裁键为 job_key,且 VALUES 分支覆盖无状态行的首跑场景
        Assert.Contains("ON CONFLICT (job_key) DO UPDATE", EtlStateStore.MarkFailureSql);
        Assert.Contains("INSERT INTO legacy_mirror.etl_sync_state", EtlStateStore.MarkFailureSql);
    }

    [Fact]
    public void 失败落账_不推进水位()
    {
        // Assert:插入分支 last_id 恒为 0,更新分支不得触碰 last_id(失败不推进水位)
        Assert.Contains("VALUES ($1, 0, now()", EtlStateStore.MarkFailureSql);
        const string marker = "ON CONFLICT (job_key) DO UPDATE SET";
        var markerIndex = EtlStateStore.MarkFailureSql.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(markerIndex >= 0, "缺少 upsert 冲突分支");
        var updateSection = EtlStateStore.MarkFailureSql[(markerIndex + marker.Length)..];
        Assert.DoesNotContain("last_id", updateSection);
    }

    [Fact]
    public void 失败落账_错误截断500字符且连败计数累加()
    {
        Assert.Contains("left($2, 500)", EtlStateStore.MarkFailureSql);
        Assert.Contains("consecutive_failures = legacy_mirror.etl_sync_state.consecutive_failures + 1", EtlStateStore.MarkFailureSql);
    }

    [Fact]
    public void 成功落账_清零连败与错误并观测最大源端ID()
    {
        // Assert:连败归零、错误清空、last_source_max_id 只增不减
        Assert.Contains("consecutive_failures = 0", EtlStateStore.MarkSuccessSql);
        Assert.Contains("last_error = NULL", EtlStateStore.MarkSuccessSql);
        Assert.Contains("last_success_at = now()", EtlStateStore.MarkSuccessSql);
        Assert.Contains("GREATEST(legacy_mirror.etl_sync_state.last_source_max_id, $2)", EtlStateStore.MarkSuccessSql);
    }

    [Fact]
    public void 告警指纹_与API侧约定一致()
    {
        // 断言指纹字符串契约(TODO 2.4 与 API 侧共用,防无意改名)
        Assert.Equal("legacy-sensor-live-stagnation", EtlStateStore.FingerprintStagnation);
        Assert.Equal("legacy-sensor-sync-failure", EtlStateStore.FingerprintFailure);
        Assert.Equal("legacy-sensor-sync-lag", EtlStateStore.FingerprintLag);
        Assert.Equal("legacy-sensor-clock-drift", EtlStateStore.FingerprintClockDrift);
    }
}
