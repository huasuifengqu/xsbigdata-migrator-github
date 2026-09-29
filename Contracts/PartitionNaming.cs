namespace XsBigData.Contracts;

/// <summary>
/// 月分区命名契约(M-1 单一真源):表名_yyyy_MM。
/// migrator 侧分区预建/残留清理与 API 侧巡检维护/重放补建共用同一函数,
/// 此前四处各自内插 $"{...}_{month:yyyy_MM}",格式漂移会让巡检与预建互相认不出对方的分区。
/// </summary>
public static class PartitionNaming
{
    /// <summary>月分区名后缀格式(解析侧同用:API ParseUpperBound 的 TryParseExact)。</summary>
    public const string MonthSuffixFormat = "yyyy_MM";

    /// <summary>
    /// 月分区名:表名_yyyy_MM(文化固定 InvariantCulture,防宿主区域设置漂移)。
    /// 安全审查 M7(2026-09-12):返回值在调用侧直接内插进 DDL(EXISTS/count/DROP/CREATE),
    /// 是全仓唯一"未经白名单的标识符内插"——在此单点做强格式断言(标识符字符集 + 长度 +
    /// 整体 ^表名_\d{6}$ 形态),任何非常规输入直接抛错而非进 SQL;当前来源为常量表名,
    /// 未来来源变化时该断言即注入防线。
    /// </summary>
    public static string Month(string tableName, DateTime month)
    {
        if (string.IsNullOrEmpty(tableName)
            || !tableName.All(c => char.IsAsciiLetterOrDigit(c) || c == '_'))
        {
            throw new InvalidOperationException($"分区名基础表名含非法字符:{tableName}");
        }

        var name = $"{tableName}_{month.ToString(MonthSuffixFormat, System.Globalization.CultureInfo.InvariantCulture)}";
        // 表名本身可含下划线(如 sensor_readings),故锚定末段 yyyy_MM 后缀
        if (!System.Text.RegularExpressions.Regex.IsMatch(name, @"^[A-Za-z0-9_]+_\d{4}_\d{2}$"))
        {
            throw new InvalidOperationException($"分区名格式异常(期望 表名_yyyy_MM):{name}");
        }

        // PG 标识符上限 63 字节(与 MirrorSync.Guard 同口径)
        if (System.Text.Encoding.UTF8.GetByteCount(name) > 63)
        {
            throw new InvalidOperationException($"分区名超长(>63 字节):{name}");
        }

        return name;
    }
}
