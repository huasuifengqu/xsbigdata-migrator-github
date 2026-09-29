namespace XsBigData.Migrator.Infrastructure;

/// <summary>
/// 业务时钟静态门面(对齐 API 侧 BeijingClock,审查 N-9):timestamp 列语义 = 北京墙钟,
/// 直读宿主 DateTime.Now/Today 在 TZ=UTC 容器下整体偏 8 小时、月末会算错分区月份。
/// 统一经此入口取北京时间(UTC 显式换算,Kind=Unspecified 直写 timestamp 列);
/// 可注入场景(后台服务)仍优先构造注入 TimeProvider。
/// </summary>
public static class BeijingClock
{
    /// <summary>当前北京时间墙钟(Kind=Unspecified)。</summary>
    public static DateTime Now => BeijingTimeProvider.BeijingNow(BeijingTimeProvider.Instance);

    /// <summary>当前北京时间日期(墙钟当天 00:00)。分区边界/水位等"今天"口径统一入口。</summary>
    public static DateTime Today => Now.Date;
}
