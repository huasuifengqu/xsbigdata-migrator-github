using XsBigData.Migrator;

namespace XsBigData.Migrator.Tests;

/// <summary>传感器读数数值校验守卫(与 SQL 侧 ~ 正则同源)。</summary>
public class SensorNumericGuardTests
{
    [Theory]
    [InlineData("123")]
    [InlineData("-45.6")]
    [InlineData("+1.5")]
    [InlineData(".5")]                  // 纯小数(无整数位)
    [InlineData("12.")]                 // 整数 + 小数点(小数位可空)
    [InlineData("1e3")]                 // 科学计数法
    [InlineData("-1.2E-05")]
    [InlineData("0")]
    public void 校验_合法数值格式_放行(string value)
    {
        Assert.True(SensorNumericGuard.IsValid(value));
    }

    [Theory]
    [InlineData("abc")]
    [InlineData("1..2")]
    [InlineData("1,5")]                 // 千分位/逗号不算数值
    [InlineData("1 2")]
    [InlineData("--1")]
    [InlineData("1+")]
    [InlineData("")]
    public void 校验_非法数值格式_拒绝(string value)
    {
        Assert.False(SensorNumericGuard.IsValid(value));
    }

    [Fact]
    public void 校验_空引用_拒绝()
    {
        Assert.False(SensorNumericGuard.IsValid(null));
    }

    [Fact]
    public void SQL正则模式_为单行锚定模式()
    {
        // PG SQL 内插用:必须锚定首尾,避免部分匹配导致坏值漏进 sensor_readings
        Assert.StartsWith("^", SensorNumericGuard.PgPattern);
        Assert.EndsWith("$", SensorNumericGuard.PgPattern);
        Assert.DoesNotContain("\n", SensorNumericGuard.PgPattern);
    }
}
