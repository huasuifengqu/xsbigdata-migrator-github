namespace XsBigData.Migrator;

/// <summary>
/// MySQL 列类型 → PostgreSQL 列类型映射(镜像落地用)。
/// 原则:不追求约束保真(镜像表列一律可空、不带默认值),只保数据保真——
/// 模糊类型一律放宽(text/bytea),杜绝导入期因约束挂掉。
/// </summary>
internal static class TypeMap
{
    /// <summary>依据 information_schema 的列元数据推导 PG 列类型。</summary>
    public static string ToPostgresType(string dataType, string columnType, long charMaxLength, int numericPrecision, int numericScale)
    {
        var t = dataType.ToLowerInvariant();
        return t switch
        {
            // tinyint(1) 是 MySQL 惯用布尔;其余整型按宽度就近映射
            "tinyint" when columnType.Contains("(1)") => "boolean",
            "tinyint" or "smallint" or "year" => "smallint",
            "mediumint" or "int" or "integer" => "integer",
            "bigint" => "bigint",
            "decimal" or "numeric" => numericScale > 0
                ? $"numeric({numericPrecision},{numericScale})"
                : $"numeric({numericPrecision})",
            "float" => "real",
            "double" or "real" => "double precision",
            "bit" => columnType.Contains("(1)") ? "boolean" : "bytea",
            "date" => "date",
            "datetime" or "timestamp" => "timestamp without time zone",
            "time" => "time without time zone",
            "char" or "varchar" => charMaxLength > 0 && charMaxLength <= 10_000 ? $"varchar({charMaxLength})" : "text",
            "text" or "tinytext" or "mediumtext" or "longtext" or "enum" or "set" => "text",
            "binary" or "varbinary" or "blob" or "tinyblob" or "mediumblob" or "longblob" => "bytea",
            "json" => "jsonb",
            // 未知类型统一 text 兜底并在导入时转字符串,宁可降级不可中断
            _ => "text",
        };
    }

    /// <summary>
    /// MySQL 读出的 CLR 值 → Npgsql 可直接绑定的值。
    /// 主要处理无符号整型(MySqlConnector 返回 ushort/uint/ulong,Npgsql 对应列型不收)
    /// 与 sbyte(MySqlConnector 的 tinyint)。
    /// </summary>
    public static object? Normalize(object? value) => value switch
    {
        sbyte v => (short)v,
        byte v => (short)v,
        ushort v => (int)v,
        uint v => (long)v,
        // ulong 转 long 加溢出保护(C-P2-7):超 long.MaxValue 的值直接抛而非静默变负数
        ulong v when v > long.MaxValue => throw new OverflowException($"无符号值 {v} 超出 long 范围,无法映射"),
        ulong v => (long)v,
        _ => value,
    };
}
