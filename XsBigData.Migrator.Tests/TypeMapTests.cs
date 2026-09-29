using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>MySQL 类型 → PG 类型映射与 CLR 值规整(纯函数,不连库)。</summary>
public class TypeMapTests
{
    [Theory]
    [InlineData("tinyint", "tinyint(1)", "boolean")]                    // tinyint(1) 惯用布尔
    [InlineData("bit", "bit(1)", "boolean")]                            // bit(1) 布尔
    [InlineData("bit", "bit(8)", "bytea")]                              // 多位 bit 放宽为字节流
    [InlineData("tinyint", "tinyint(4)", "smallint")]
    [InlineData("smallint", "smallint(6)", "smallint")]
    [InlineData("int", "int(11)", "integer")]
    [InlineData("mediumint", "mediumint(9)", "integer")]
    [InlineData("bigint", "bigint(20)", "bigint")]
    [InlineData("float", "float", "real")]
    [InlineData("double", "double", "double precision")]
    [InlineData("date", "date", "date")]
    [InlineData("datetime", "datetime", "timestamp without time zone")]
    [InlineData("timestamp", "timestamp", "timestamp without time zone")]
    [InlineData("time", "time", "time without time zone")]
    [InlineData("text", "text", "text")]
    [InlineData("longtext", "longtext", "text")]
    [InlineData("enum", "enum('a','b')", "text")]                       // 模糊类型放宽
    [InlineData("set", "set('a','b')", "text")]
    [InlineData("varbinary", "varbinary(64)", "bytea")]
    [InlineData("blob", "blob", "bytea")]
    [InlineData("longblob", "longblob", "bytea")]
    [InlineData("json", "json", "jsonb")]
    [InlineData("geometry", "geometry", "text")]                        // 未知类型兜底
    public void 类型映射_按MySQL元数据_给出预期PG类型(string dataType, string columnType, string expected)
    {
        Assert.Equal(expected, TypeMap.ToPostgresType(dataType, columnType, 0, 0, 0));
    }

    [Fact]
    public void 类型映射_带精度小数_生成numeric精度声明()
    {
        // Arrange
        const string dataType = "decimal";
        // Act
        var withScale = TypeMap.ToPostgresType(dataType, "decimal(10,2)", 0, 10, 2);
        var withoutScale = TypeMap.ToPostgresType(dataType, "decimal(10,0)", 0, 10, 0);
        // Assert
        Assert.Equal("numeric(10,2)", withScale);
        Assert.Equal("numeric(10)", withoutScale);
    }

    [Theory]
    [InlineData("varchar", "varchar(50)", 50, "varchar(50)")]
    [InlineData("varchar", "varchar(255)", 0, "text")]                  // 无长度信息放宽
    [InlineData("char", "char(20001)", 20001, "text")]                  // 超长放宽,拒绝无意义上限
    public void 类型映射_字符类型_按长度就近或放宽(string dataType, string columnType, long maxLength, string expected)
    {
        Assert.Equal(expected, TypeMap.ToPostgresType(dataType, columnType, maxLength, 0, 0));
    }

    [Fact]
    public void 数值规整_tinyint的sbyte读数_转short()
    {
        // Arrange:MySqlConnector 把 tinyint 读作 sbyte(Normalize 的 sbyte 分支)
        sbyte source = -1;
        // Act
        var normalized = TypeMap.Normalize(source);
        // Assert
        Assert.Equal((short)-1, normalized);
    }

    [Fact]
    public void 数值规整_无符号整型_转对应有符号宽类型()
    {
        // bit(1)/tinyint(1) 之外的位运算值走 ulong 分支;ushort/uint 各归其位
        Assert.Equal(1L, TypeMap.Normalize(1UL));
        Assert.Equal(65535, TypeMap.Normalize(ushort.MaxValue));
        Assert.Equal(4294967295L, TypeMap.Normalize(uint.MaxValue));
        Assert.Equal((short)200, TypeMap.Normalize((byte)200));
    }

    [Fact]
    public void 数值规整_空值与普通类型_原样透传()
    {
        Assert.Null(TypeMap.Normalize(null));
        Assert.Equal("文本", TypeMap.Normalize("文本"));
        Assert.Equal(3.14, TypeMap.Normalize(3.14));
        var dt = new DateTime(2026, 1, 1);
        Assert.Equal(dt, TypeMap.Normalize(dt));
    }
}
