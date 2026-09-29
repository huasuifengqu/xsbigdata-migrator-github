namespace XsBigData.Contracts;

/// <summary>
/// 传感器读数值领域契约(M-1 单一真源):数值合法性正则。
/// migrator 导入/重放管道与 API 治理端点重放 SQL 必须用同一份——此前 API 侧是硬编码字面量,
/// 是审查认定的"最容易漂移的一处"。PG 以 ~ / !~ 操作符消费;C# Regex 与 PG 正则对该模式语义一致。
/// </summary>
public static class SensorValue
{
    /// <summary>合法数值模式(PG 语法,供 SQL 内插):可选符号 + 整数/小数/纯小数 + 可选科学计数法。</summary>
    public const string PgRegex = @"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$";
}
