using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>
/// 审查 MIG-01(CRITICAL,2026-09-11)回归:传感器增量管道的水位回写与满批收敛。
/// 缺陷史:batchMaxId/batchMaxTime 声明后从未回写 → 水位永不推进、满批时 while 不退出,
/// daemon 的 $sensorReadings 作业永久卡死。此处以纯函数 + 循环仿真覆盖报告要求的
/// 满批收敛 / 小表一次拉完 / 停更表水位不回退 / 全坏时间行仍推进 四类场景(不连库)。
/// </summary>
public class SensorWatermarkTests
{
    // ---- MIG-01 补丁 3:防御性收敛判定 ----

    [Fact]
    public void 满批且批内maxId未超水位_必须立即收敛_否则原地死循环()
    {
        // 回归场景:batchMaxId 回写遗漏时恒为初始水位,满批 → ShouldStopAfterBatch 必须为 true
        Assert.True(SensorReadingPipeline.ShouldStopAfterBatch(batchCount: 50_000, batchLimit: 50_000, batchMaxId: 1_000, watermark: 1_000));
    }

    [Fact]
    public void 满批且maxId已推进_继续下一批()
    {
        Assert.False(SensorReadingPipeline.ShouldStopAfterBatch(batchCount: 50_000, batchLimit: 50_000, batchMaxId: 51_000, watermark: 1_000));
    }

    [Fact]
    public void 未满批_正常收尾_不受maxId影响()
    {
        // 小表一次拉完:batch.Count < batchLimit 走常规退出分支
        Assert.False(SensorReadingPipeline.ShouldStopAfterBatch(batchCount: 999, batchLimit: 50_000, batchMaxId: 1_000, watermark: 1_000));
    }

    // ---- MIG-01 补丁 2:汇报时间合并(原 DateTime > DateTime? 恒 false) ----

    [Fact]
    public void 首个有效批时间_从null推进()
    {
        var t = new DateTime(2026, 9, 1, 8, 0, 0);
        Assert.Equal(t, SensorReadingPipeline.MergeMaxReportTime(null, t));
    }

    [Fact]
    public void MinValue哨兵_不得推进maxReportTime()
    {
        // 回归场景:batchMaxTime 未回写时恒为 MinValue → HealthEvaluator 的时钟漂移分支永不触发
        Assert.Null(SensorReadingPipeline.MergeMaxReportTime(null, DateTime.MinValue));
    }

    [Fact]
    public void 更晚批时间_覆盖_更早批时间_保留()
    {
        var early = new DateTime(2026, 9, 1);
        var late = new DateTime(2026, 9, 2);
        Assert.Equal(late, SensorReadingPipeline.MergeMaxReportTime(early, late));
        Assert.Equal(early, SensorReadingPipeline.MergeMaxReportTime(early, early.AddHours(-1)));
    }

    // ---- 循环仿真:按修复后 ImportSourceAsync 的判定顺序仿真,覆盖报告的四类场景 ----

    /// <summary>
    /// 按修复后装载循环的语义仿真:窗口 (fromId, sourceMax]、批内回写 batchMaxId/batchMaxTime、
    /// MergeBatch 后依次做收敛判定与常规收尾。返回(迭代次数, 最终水位, maxReportTime)。
    /// </summary>
    private static (int Iterations, long FinalWatermark, DateTime? MaxReportTime) SimulateImport(
        long sourceRowCount, long startWatermark, int batchSize, DateTime[]? times = null)
    {
        var iterations = 0;
        var watermark = startWatermark;
        DateTime? maxReportTime = null;
        var firstChunk = true;
        var sourceMax = sourceRowCount; // 行 ID 即 1..N

        while (true)
        {
            // 与修复后 ImportSourceAsync 一致:watermark 在批首读取,批内不回写(收敛判定对比的是批首值)
            var batchStartWatermark = watermark;
            var fromId = firstChunk ? Math.Max(0, batchStartWatermark - MirrorSync.OverlapIds) : batchStartWatermark;
            firstChunk = false;
            if (sourceMax <= fromId)
            {
                break;
            }

            // MIG-01 补丁 1:初始化为当前水位,读循环内回写
            var batchMaxId = batchStartWatermark;
            var batchMaxTime = DateTime.MinValue;
            var batchLimit = batchSize;
            var batchCount = 0;
            var fromExclusive = fromId;
            foreach (var id in Enumerable.Range(1, (int)sourceRowCount).Select(i => (long)i).Where(id => id > fromExclusive).Take(batchLimit))
            {
                batchCount++;
                if (id > batchMaxId) { batchMaxId = id; }
                var time = times is not null && id <= times.Length ? times[id - 1] : new DateTime(2026, 9, 1).AddMinutes(id);
                if (time > batchMaxTime) { batchMaxTime = time; }
            }

            if (batchCount == 0)
            {
                break;
            }

            // MergeBatch 语义:水位经 GREATEST 只增不减(EtlStateStore.UpsertRunAsync)
            watermark = Math.Max(watermark, batchMaxId);
            maxReportTime = SensorReadingPipeline.MergeMaxReportTime(maxReportTime, batchMaxTime);

            if (SensorReadingPipeline.ShouldStopAfterBatch(batchCount, batchLimit, batchMaxId, batchStartWatermark))
            {
                break;
            }

            if (batchCount < batchLimit)
            {
                break;
            }

            iterations++;
            if (iterations > 10_000)
            {
                Assert.Fail("循环未收敛:仿真 10000 轮仍未退出,存在死循环回归");
            }
        }

        return (iterations, watermark, maxReportTime);
    }

    [Fact]
    public void 满批场景_多批收敛且水位等于源端max()
    {
        // 报告场景 1:表行数 ≥ BatchSize,循环必须收敛且 etl_sync_state.last_id == 源端 MAX(ID)
        const int rowCount = 120_000;
        const int batchSize = 50_000;
        var (iterations, watermark, _) = SimulateImport(rowCount, 0, batchSize);
        Assert.Equal(rowCount, watermark);
        Assert.Equal(2, iterations); // 120000 = 50000×2 满批 + 20000 尾批(计数只含满批轮)
    }

    [Theory]
    [InlineData(1)]
    [InlineData(999)]
    [InlineData(1000)]
    public void 小表场景_一次拉完_水位等于max(long rowCount)
    {
        var (_, watermark, maxReport) = SimulateImport(rowCount, 0, 50_000);
        Assert.Equal(rowCount, watermark);
        Assert.NotNull(maxReport);
    }

    [Fact]
    public void 停更表_水位已追平_水位不回退()
    {
        // 报告场景 3:重叠回读覆盖旧段,水位经 GREATEST 不得回退
        var (_, watermark, _) = SimulateImport(sourceRowCount: 10_000, startWatermark: 10_000, batchSize: 50_000);
        Assert.Equal(10_000, watermark);
    }

    [Fact]
    public void 全部行时间异常_水位仍推进到max()
    {
        // 报告场景 4:坏时间行(MySQL 零值日期读作 MinValue)进隔离表但照常入批,水位推进不被坏行卡住
        var badTimes = Enumerable.Range(0, 2_000).Select(_ => DateTime.MinValue).ToArray();
        var (_, watermark, maxReport) = SimulateImport(sourceRowCount: 2_000, startWatermark: 0, batchSize: 50_000, times: badTimes);
        Assert.Equal(2_000, watermark);
        Assert.Null(maxReport); // 全为 MinValue 哨兵 → 不得推进
    }
}
