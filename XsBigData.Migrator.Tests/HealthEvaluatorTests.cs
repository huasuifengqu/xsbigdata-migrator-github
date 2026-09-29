using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>
/// M-3:健康判定纯函数单测——停滞/落后/时钟异常的阈值边界与动作序列,
/// 不连数据库(这正是抽出 HealthEvaluator 的目的:原先只能靠真跑 daemon 验证)。
/// </summary>
public class HealthEvaluatorTests
{
    private static readonly DateTime Now = new(2026, 9, 3, 12, 0, 0);

    /// <summary>构造状态行快照(默认:源端 max 100 / 水位 100 / 本轮成功 / 无 lag 观测)。
    /// lastDataAt:最后有数据入库时刻(审查 B-2 后的停滞判定基准)。</summary>
    private static EtlStateStore.JobHealth Health(
        long lastSourceMaxId = 100,
        long watermark = 100,
        DateTime? lastSuccessAt = null,
        int consecutiveFailures = 0,
        DateTime? lagSince = null,
        DateTime? lastDataAt = null) => new(
        lastSourceMaxId, watermark, lastSuccessAt, lastSuccessAt, consecutiveFailures, null, lagSince, lastDataAt);

    private static HealthEvaluationInput Input(
        EtlStateStore.JobHealth? before,
        EtlStateStore.JobHealth? after,
        long sourceMaxBefore,
        long sourceMaxAfter,
        long watermarkAfter,
        SensorReadingPipeline.LiveSyncStats? stats = null,
        TimeSpan? stagnation = null) => new(
        before, after, sourceMaxBefore, sourceMaxAfter, watermarkAfter,
        "legacy.sensor_readings",
        stats ?? new SensorReadingPipeline.LiveSyncStats(5, 0, 0, Now),
        stagnation ?? TimeSpan.FromMinutes(30),
        Now);

    [Fact]
    public void 判定_源端停滞_超阈值且连败为零_产出停滞告警()
    {
        // Arrange:源端 max ID 不变(100→100),最后入库在 1 小时前(超 30 分钟阈值)。
        // 审查 B-2:基准是 last_data_at(仅真的入库才刷新),不是每轮都刷新的 last_success_at
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddMinutes(-1), lastDataAt: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 100, lastSuccessAt: Now, lastDataAt: Now.AddHours(-1));

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        // Assert:时钟正常 → 失败恢复 → 停滞告警 → 水位追平(清 lag + 恢复)
        Assert.Collection(verdicts,
            v => Assert.IsType<HealthVerdict.Resolve>(v),
            v =>
            {
                var failure = Assert.IsType<HealthVerdict.Resolve>(v);
                Assert.Equal(EtlStateStore.FingerprintFailure, failure.Fingerprint);
            },
            v =>
            {
                var raise = Assert.IsType<HealthVerdict.Raise>(v);
                Assert.Equal(EtlStateStore.FingerprintStagnation, raise.Fingerprint);
                Assert.Contains("已停滞 60 分钟", raise.Message);
            },
            v =>
            {
                var clear = Assert.IsType<HealthVerdict.SetLagSince>(v);
                Assert.Null(clear.Since);
            },
            v => Assert.Equal(EtlStateStore.FingerprintLag, ((HealthVerdict.Resolve)v).Fingerprint));
    }

    [Fact]
    public void 判定_源端停滞_last_success_at被每轮成功刷新_仍要告警_B2回归()
    {
        // Arrange:B-2 回归——旧实现用 last_success_at 做基准,而它每轮成功都被刷新成"刚刚",
        // 停滞告警永不触发;修正后即使 last_success_at 是 1 分钟前,last_data_at 陈旧(1 小时)仍必须告警
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddMinutes(-1), lastDataAt: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 100, lastSuccessAt: Now, lastDataAt: Now.AddHours(-1));

        // Act(与上一用例相同输入,这里直接断言关键差别)
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        Assert.IsType<HealthVerdict.Raise>(verdicts[2]);
    }

    [Fact]
    public void 判定_停滞_last_data_at为null_保守走恢复分支()
    {
        // Arrange:last_data_at 为 NULL(新列/自部署以来无数据入库)时无法判定停滞
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 100, lastSuccessAt: Now);

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        // Assert:保守走恢复分支(不误报)
        Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
    }

    [Fact]
    public void 判定_源端有新增_停滞走恢复分支()
    {
        // Arrange:源端 max ID 增长(100→200)
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 200, lastSuccessAt: Now);

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 200, 200));

        // Assert
        var stagnation = Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
        Assert.Equal(EtlStateStore.FingerprintStagnation, stagnation.Fingerprint);
        Assert.Contains("源表恢复新增", stagnation.RecoveryNote);
    }

    [Fact]
    public void 判定_停滞超阈值_但连败大于零_不告警()
    {
        // Arrange:无新增 + 超阈值,但连败 > 0(失败轮不告停滞,避免与失败告警叠加)
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddHours(-1), consecutiveFailures: 2, lastDataAt: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddHours(-1), consecutiveFailures: 2, lastDataAt: Now.AddHours(-1));

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        // Assert
        Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
    }

    [Fact]
    public void 判定_停滞未超阈值_不告警()
    {
        // Arrange:无新增,但最后入库仅 10 分钟前(阈值 30 分钟)
        var before = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddMinutes(-10), lastDataAt: Now.AddMinutes(-10));
        var after = Health(lastSourceMaxId: 100, lastSuccessAt: Now.AddMinutes(-10), lastDataAt: Now.AddMinutes(-10));

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        // Assert
        Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
    }

    [Fact]
    public void 判定_上报时间超过now加一天_产出时钟漂移告警()
    {
        // Arrange:最大上报时间在 now + 2 天
        var stats = new SensorReadingPipeline.LiveSyncStats(5, 0, 0, Now.AddDays(2));
        var before = Health(lastSourceMaxId: 200, lastSuccessAt: Now);
        var after = Health(lastSourceMaxId: 200, lastSuccessAt: Now);

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 200, 200, 200, stats));

        // Assert
        var drift = Assert.IsType<HealthVerdict.Raise>(verdicts[0]);
        Assert.Equal(EtlStateStore.FingerprintClockDrift, drift.Fingerprint);
        Assert.Contains("疑似源端时钟漂移", drift.Message);
    }

    [Fact]
    public void 判定_上报时间正常或为空_恢复时钟漂移告警()
    {
        // Arrange:正常时间与 null 两种输入都应走恢复分支
        var before = Health(lastSourceMaxId: 200, lastSuccessAt: Now);
        var after = Health(lastSourceMaxId: 200, lastSuccessAt: Now);

        // Act
        var normal = HealthEvaluator.Evaluate(Input(
            before, after, 200, 200, 200, new SensorReadingPipeline.LiveSyncStats(5, 0, 0, Now)));
        var noTime = HealthEvaluator.Evaluate(Input(
            before, after, 200, 200, 200, new SensorReadingPipeline.LiveSyncStats(5, 0, 0, null)));

        // Assert
        Assert.IsType<HealthVerdict.Resolve>(normal[0]);
        var resolved = Assert.IsType<HealthVerdict.Resolve>(noTime[0]);
        Assert.Equal(EtlStateStore.FingerprintClockDrift, resolved.Fingerprint);
    }

    [Fact]
    public void 判定_水位落后且持续超阈值_产出落后告警并延续lag_since()
    {
        // Arrange:水位 100 落后源端 300(差 200 行),lag 观测始于 1 小时前(超阈值)
        var before = Health(lastSourceMaxId: 300, watermark: 100, lagSince: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 300, watermark: 100, lastSuccessAt: Now, lagSince: Now.AddHours(-1));

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 300, 300, 100));

        // Assert:时钟 → 失败恢复 → 停滞恢复 → SetLagSince(延续) → 落后告警
        Assert.Equal(5, verdicts.Count);
        Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
        var lag = Assert.IsType<HealthVerdict.SetLagSince>(verdicts[3]);
        Assert.Equal(Now.AddHours(-1), lag.Since);
        var raise = Assert.IsType<HealthVerdict.Raise>(verdicts[4]);
        Assert.Equal(EtlStateStore.FingerprintLag, raise.Fingerprint);
        Assert.Contains("落后源端 200 行", raise.Message);
    }

    [Fact]
    public void 判定_水位落后但刚开始_只记录lag_since不告警()
    {
        // Arrange:落后但无历史 lag 观测(lagSince = null → 取 now,持续时长为 0)
        var before = Health(lastSourceMaxId: 300, watermark: 100);
        var after = Health(lastSourceMaxId: 300, watermark: 100, lastSuccessAt: Now);

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 300, 300, 100));

        // Assert:4 个 verdict(无落后告警),第 4 个为 SetLagSince(now)
        Assert.Equal(4, verdicts.Count);
        var lag = Assert.IsType<HealthVerdict.SetLagSince>(verdicts[3]);
        Assert.Equal(Now, lag.Since);
    }

    [Fact]
    public void 判定_水位追平_清lag_since并恢复落后告警()
    {
        // Arrange:此前在追落后,本轮追平
        var before = Health(lastSourceMaxId: 100, watermark: 100, lagSince: Now.AddHours(-1));
        var after = Health(lastSourceMaxId: 100, watermark: 100, lastSuccessAt: Now);

        // Act
        var verdicts = HealthEvaluator.Evaluate(Input(before, after, 100, 100, 100));

        // Assert
        var clear = Assert.IsType<HealthVerdict.SetLagSince>(verdicts[3]);
        Assert.Null(clear.Since);
        var resolve = Assert.IsType<HealthVerdict.Resolve>(verdicts[4]);
        Assert.Equal(EtlStateStore.FingerprintLag, resolve.Fingerprint);
    }

    [Fact]
    public void 判定_首跑无状态行_不抛异常且全部走安全分支()
    {
        // Arrange:before/after 均 null(状态行尚未创建),源端有新增 0→50
        var input = Input(null, null, 0, 50, 50);

        // Act
        var verdicts = HealthEvaluator.Evaluate(input);

        // Assert:5 个 verdict 全部安全产出;停滞走恢复(无 before 观测值视为有新增)、lag 清空
        Assert.Equal(5, verdicts.Count);
        Assert.IsType<HealthVerdict.Resolve>(verdicts[2]);
        var clear = Assert.IsType<HealthVerdict.SetLagSince>(verdicts[3]);
        Assert.Null(clear.Since);
    }
}
