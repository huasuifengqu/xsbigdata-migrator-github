using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>CLI 表名/序号混合输入解析(C-P2-12 逐项判断,纯函数,不连库)。</summary>
public class CliNameResolverTests
{
    private static readonly LegacyTableInfo[] Catalog =
    [
        new("yw_d_sensor_tbl", 115, 0.1m, "ID", ["ID"]),
        new("yo_companyinfo_tbl", 7, 0.0m, null, []),
        new("yw_c_sensordata_tbl", 22_000_000, 9000m, "ID", ["ID"]),
    ];

    [Theory]
    [InlineData("1", "yw_d_sensor_tbl")]
    [InlineData("3", "yw_c_sensordata_tbl")]
    public void 解析_纯序号_按清单顺序映射为表名(string item, string expected)
    {
        // Act
        var names = CliNameResolver.Resolve([item], Catalog);
        // Assert
        Assert.Equal([expected], names);
    }

    [Fact]
    public void 解析_序号与表名混合_逐项各自判断()
    {
        // Arrange:序号、普通表名、$ 特殊管道混排
        var items = new List<string> { "2", "yw_d_sensor_tbl", "$sensorReadings" };
        // Act
        var names = CliNameResolver.Resolve(items, Catalog);
        // Assert
        Assert.Equal(["yo_companyinfo_tbl", "yw_d_sensor_tbl", "$sensorReadings"], names);
    }

    [Fact]
    public void 解析_序号超界_抛出并报序号()
    {
        // Arrange
        var items = new List<string> { "0", "99" };
        // Act / Assert
        foreach (var item in items)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => CliNameResolver.Resolve([item], Catalog));
            Assert.Contains(item, ex.Message);
        }
    }

    [Fact]
    public void 解析_未知普通表名_抛出并报表名()
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => CliNameResolver.Resolve(["不存在的表"], Catalog));
        Assert.Contains("不存在的表", ex.Message);
    }

    [Fact]
    public void 解析_表名大小写不敏感匹配_结果保留用户输入原文()
    {
        // 匹配对大小写不敏感;通过校验的表名按用户输入原样回传(与旧实现一致)
        Assert.Equal(["YW_D_SENSOR_TBL"], CliNameResolver.Resolve(["YW_D_SENSOR_TBL"], Catalog));
    }

    [Fact]
    public void 解析_特殊管道名_无需清单直接放行()
    {
        Assert.Equal(["$sensorReadings"], CliNameResolver.Resolve(["$sensorReadings"], tables: null));
    }

    [Fact]
    public void 解析_未连库时给序号_抛超界错误()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => CliNameResolver.Resolve(["1"], tables: null));
        Assert.Contains("序号超界", ex.Message);
    }

    [Theory]
    [InlineData(true, new[] { "1", "$x" })]        // 存在序号即需连库
    [InlineData(true, new[] { "yw_d_sensor_tbl" })] // 普通表名需校验
    [InlineData(false, new[] { "$sensorReadings" })] // 纯 $ 管道无需连库
    public void 连库判定_按是否存在序号或普通表名(bool expected, string[] items)
    {
        Assert.Equal(expected, CliNameResolver.NeedsCatalog(items));
    }
}
