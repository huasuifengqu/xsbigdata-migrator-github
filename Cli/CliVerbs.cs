namespace XsBigData.Migrator;

/// <summary>CLI 动词定义(M-4 动词表化):名称、帮助摘要、是否需 advisory lock、处理器。</summary>
/// <param name="Name">动词名(命令行首个非 -- 参数)。</param>
/// <param name="Summary">帮助页单行摘要。</param>
/// <param name="NeedsLock">是否写共享 PG 资源需先取会话级 advisory lock(C-P1-2:与 daemon/手动触发同锁)。</param>
/// <param name="Handler">处理器。</param>
internal sealed record CliVerb(string Name, string Summary, bool NeedsLock, Func<CliContext, Task<int>> Handler);

/// <summary>动词表:分发、锁需求与帮助摘要的单一真源;新增动词 = 加一条记录 + 一个处理器方法。</summary>
internal static class CliVerbs
{
    public static readonly CliVerb[] All =
    [
        new("list", "列出老库表(行数/主键/增量能力/已选标记;--db 可查看其他库)", NeedsLock: false, CliHandlers.RunListAsync),
        new("select", "查看/增删已选作业(select show|add|remove)", NeedsLock: false, CliHandlers.RunSelectAsync),
        new("run", "立即执行一轮(默认全部已选;忽略周期)", NeedsLock: true, CliHandlers.RunOnceAsync),
        new("map", "老传感器编号 × 新台账自动映射(读写 legacy_device_map)", NeedsLock: true, CliHandlers.RunMapAsync),
        new("seed-catalog", "台账种子:老档案(单位/地块/类别/型号/六类设备)→ 台账九表(幂等)", NeedsLock: true, CliHandlers.RunSeedCatalogAsync),
        new("replay-quarantine", "重放隔离读数(映射补齐后转入 sensor_readings,幂等)", NeedsLock: true, CliHandlers.RunReplayQuarantineAsync),
        new("history", "一次性导入传感器历史(前置段 + copy2 主档,断点续传)", NeedsLock: true, CliHandlers.RunHistoryAsync),
        new("census", "普查数据一次性导入(yf_* 镜像中转 → census_* 幂等 upsert)", NeedsLock: true, CliHandlers.RunCensusAsync),
    ];

    /// <summary>按名称查动词;未知动词返回 null(调用方打印帮助)。</summary>
    public static CliVerb? Find(string name) => Array.Find(All, v => v.Name == name);
}
