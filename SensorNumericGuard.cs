using System.Text.RegularExpressions;

namespace XsBigData.Migrator;

/// <summary>
/// 传感器读数数值校验守卫:SQL 侧(PG ~ 操作符)与代码侧共用同一正则,
/// 杜绝多处漂移。M-1:模式单一真源在 Contracts.SensorValue.PgRegex(migrator 与 API 编译同一份),
/// 本常量仅作 migrator 侧符号转发。
/// </summary>
public static partial class SensorNumericGuard
{
    /// <summary>合法数值模式:可选符号 + 整数/小数/纯小数 + 可选科学计数法(供 PG SQL 内插)。</summary>
    public const string PgPattern = Contracts.SensorValue.PgRegex;

    private static readonly Regex Matcher = new(PgPattern, RegexOptions.Compiled);

    /// <summary>判定上报值是否为合法数值(空值不算,由调用方按 bad-value 另行归类)。</summary>
    public static bool IsValid(string? value) => value is not null && Matcher.IsMatch(value);
}
