using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>
/// 增量窗口纯函数(审查 MIG-NET-01 新口径):窗口 = (水位−重叠回读量, 源端 MAX(ID)]。
/// 替代旧"MAX(ID)−固定扣留 1000"——固定扣留使小表永不导入、停更表永久缺尾 1000 行且永不收敛;
/// 新口径靠目标端幂等 upsert 去重重叠段,尾部天然排空。
/// </summary>
public class WatermarkBoundTests
{
    [Fact]
    public void 首次导入_水位0_窗口从0到源端max_全量可见()
    {
        // 旧口径下 MAX=2000 首轮只拉到 1000,小表(<1000 行)永远拉不到——新口径必须全量
        var window = MirrorSync.ComputeIncrementalWindow(2000, 0);
        Assert.Equal((0L, 2000L), window);
    }

    [Fact]
    public void 停更表_水位追平源端_仍重叠回读尾部确保迟交事务被补齐()
    {
        // 水位已追平 3000:回读 (2000, 3000],靠 upsert 去重——旧口径返回 null 导致尾部永久缺失
        var window = MirrorSync.ComputeIncrementalWindow(3000, 3000);
        Assert.Equal((2000L, 3000L), window);
    }

    [Fact]
    public void 正常推进_窗口覆盖重叠段与全部新行()
    {
        var window = MirrorSync.ComputeIncrementalWindow(5000, 2000);
        Assert.Equal((1000L, 5000L), window);
    }

    [Fact]
    public void 重叠段跨越0时下界收敛到0()
    {
        // 水位 500,重叠 1000:from 不得为负
        var window = MirrorSync.ComputeIncrementalWindow(600, 500);
        Assert.Equal((0L, 600L), window);
    }

    [Fact]
    public void 水位异常领先源端_返回null不回读()
    {
        // 防御:水位异常领先(如源表被清理)时不产生窗口
        Assert.Null(MirrorSync.ComputeIncrementalWindow(1500, 5000));
    }

    [Fact]
    public void 自定义重叠量_按参数计算()
    {
        Assert.Equal((9500L, 10_000L), MirrorSync.ComputeIncrementalWindow(10_000, 10_000, overlap: 500));
        Assert.Null(MirrorSync.ComputeIncrementalWindow(9_400, 10_000, overlap: 500));
    }
}
