using Npgsql;
using NpgsqlTypes;

namespace XsBigData.Migrator.Tests;

/// <summary>
/// P-5:镜像 staging 写入路径的纯函数单测——staging 表名/类型放宽规则、
/// COPY 二进制的 PgType → NpgsqlDbType 全覆盖映射。不连数据库。
/// </summary>
public class MirrorSyncStagingTests
{
    [Fact]
    public void StagingTable_stg前缀拼接原始表名并统一引用()
    {
        // Arrange
        const string rawTable = "sensor";

        // Act
        var actual = MirrorSync.StagingTable(rawTable);

        // Assert:审查 MIG-NET-13 后 Guard 统一输出 PG 引用;调用方须传原始标识符(勿传已引用名)
        Assert.Equal("\"stg_sensor\"", actual);
    }

    [Fact]
    public void StagingPgType_date放宽为timestamp便于COPY直写DateTime()
    {
        // Act
        var actual = MirrorSync.StagingPgType("date");

        // Assert:放宽后合并时由 INSERT...SELECT 赋值 cast 还原
        Assert.Equal("timestamp without time zone", actual);
    }

    [Theory]
    [InlineData("timestamp without time zone")]
    [InlineData("text")]
    [InlineData("varchar(255)")]
    [InlineData("numeric(10,2)")]
    public void StagingPgType_非date类型原样保留(string pgType)
    {
        // Act
        var actual = MirrorSync.StagingPgType(pgType);

        // Assert
        Assert.Equal(pgType, actual);
    }

    [Fact]
    public void CopyType_覆盖TypeMap全部产出类型()
    {
        // Arrange:TypeMap.ToPostgresType 的代表性输入 → 期望的 NpgsqlDbType
        // (date → Timestamp 与 staging 放宽配套;varchar(n)/未知走 Text 兜底)
        (string dataType, string columnType, long charLen, int precision, int scale, NpgsqlDbType expected)[] cases =
        [
            ("tinyint", "tinyint(1)", 0, 0, 0, NpgsqlDbType.Boolean),
            ("smallint", "smallint", 0, 0, 0, NpgsqlDbType.Smallint),
            ("int", "int", 0, 0, 0, NpgsqlDbType.Integer),
            ("bigint", "bigint", 0, 0, 0, NpgsqlDbType.Bigint),
            ("decimal", "decimal(10,2)", 0, 10, 2, NpgsqlDbType.Numeric),
            ("decimal", "decimal(8)", 0, 8, 0, NpgsqlDbType.Numeric),
            ("float", "float", 0, 0, 0, NpgsqlDbType.Real),
            ("double", "double", 0, 0, 0, NpgsqlDbType.Double),
            ("bit", "bit(1)", 0, 0, 0, NpgsqlDbType.Boolean),
            ("bit", "bit(8)", 0, 0, 0, NpgsqlDbType.Bytea),
            ("date", "date", 0, 0, 0, NpgsqlDbType.Timestamp),
            ("datetime", "datetime", 0, 0, 0, NpgsqlDbType.Timestamp),
            ("time", "time", 0, 0, 0, NpgsqlDbType.Time),
            ("varchar", "varchar(64)", 64, 0, 0, NpgsqlDbType.Text),
            ("char", "char(10)", 10, 0, 0, NpgsqlDbType.Text),
            ("longtext", "longtext", 0, 0, 0, NpgsqlDbType.Text),
            ("blob", "blob", 0, 0, 0, NpgsqlDbType.Bytea),
            ("json", "json", 0, 0, 0, NpgsqlDbType.Jsonb),
        ];

        // Act & Assert
        foreach (var c in cases)
        {
            var pgType = TypeMap.ToPostgresType(c.dataType, c.columnType, c.charLen, c.precision, c.scale);
            Assert.Equal(c.expected, MirrorSync.CopyType(pgType));
        }
    }

    [Fact]
    public void CopyType_未知类型兜底Text()
    {
        // Act & Assert:TypeMap 不会产出,但兜底分支必须稳定为 Text(宁可降级不可中断)
        Assert.Equal(NpgsqlDbType.Text, MirrorSync.CopyType("some_future_type"));
    }
}
