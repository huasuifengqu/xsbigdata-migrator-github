namespace XsBigData.Migrator.Tests;

/// <summary>阀门命令转发 SQL 契约：精确关联老库命令且不重复消费。</summary>
public class ValveCommandRelaySqlTests
{
    [Fact]
    public void 待转发查询只选择未下发命令并携带关联字段()
    {
        Assert.Contains("WHERE dispatched_at IS NULL", ValveCommandRelayService.ReadPendingSql);
        Assert.Contains("legacy_log_id", ValveCommandRelayService.ReadPendingSql);
    }

    [Fact]
    public void 待回读查询要求老库日志主键存在()
    {
        Assert.Contains("dispatched_at IS NOT NULL", ValveCommandRelayService.ReadDispatchedSql);
        Assert.Contains("executed_at IS NULL", ValveCommandRelayService.ReadDispatchedSql);
        Assert.Contains("legacy_log_id IS NOT NULL", ValveCommandRelayService.ReadDispatchedSql);
    }

    [Fact]
    public void 老库插入写入命令追踪标识()
    {
        Assert.Contains("Memo", ValveCommandRelayService.InsertLegacySql);
        Assert.Contains("@memo", ValveCommandRelayService.InsertLegacySql);
        Assert.DoesNotContain("Dapper", ValveCommandRelayService.InsertLegacySql);
    }
}
