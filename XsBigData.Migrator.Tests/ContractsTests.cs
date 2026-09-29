namespace XsBigData.Migrator.Tests;

/// <summary>
/// M-1:共享契约(XsBigData.Contracts)的关键取值锁定测试。
/// 契约被 migrator 与 server(XsBigData.Api 编译链接)两侧消费,这些断言防止
/// "改契约顺手破坏两侧约定"——重放 SQL 结构、分区命名、隔离列清单、告警直写取值。
/// </summary>
public class ContractsTests
{
    // ---- QuarantineSql.Replay:状态过滤注入点与时间/正则边界必须齐全 ----

    [Fact]
    public void Replay_pending注入生成migrator全量处置SQL()
    {
        // Act
        var sql = Contracts.QuarantineSql.Replay("q.status = 'pending' AND true = $1");

        // Assert:过滤片段原位注入,时间边界/原因过滤/去重结构齐全
        Assert.Contains("q.status = 'pending' AND true = $1", sql);
        Assert.Contains($"q.report_value ~ '{Contracts.SensorValue.PgRegex}'", sql);
        Assert.Contains($"q.report_time >= {Contracts.QuarantineSql.MinReportTimeSql}", sql);
        Assert.Contains($"q.report_time < {Contracts.QuarantineSql.UpperBoundSql}", sql);
        Assert.Contains("q.reason = 'unmapped-device'", sql);
        Assert.Contains("INSERT INTO sensor_readings", sql);
        Assert.Contains("status = 'replayed'", sql);
    }

    [Fact]
    public void Replay_claimed注入生成API人工认领SQL()
    {
        // Act:API 侧包装同样注入(占位符 {0} = claimed_by,由调用方参数化)
        var sql = Contracts.QuarantineSql.Replay(
            $"q.status = 'claimed' AND q.claimed_by = {{0}}");

        // Assert:占位符未被吞掉,结构完整
        Assert.Contains("q.status = 'claimed' AND q.claimed_by = {0}", sql);
        Assert.Contains("INSERT INTO sensor_readings", sql);
    }

    // ---- PartitionNaming:与 API 巡检/重放补建、migrator 预建共用的命名规约 ----

    [Fact]
    public void Month_生成表名加年月后缀()
    {
        Assert.Equal("sensor_readings_2026_09",
            Contracts.PartitionNaming.Month("sensor_readings", new DateTime(2026, 9, 15)));
    }

    [Fact]
    public void Month_跨月补零与年初正确()
    {
        Assert.Equal("sensor_readings_2027_01",
            Contracts.PartitionNaming.Month("sensor_readings", new DateTime(2026, 12, 31).AddMonths(1)));
        Assert.Equal("census_data_2025_11",
            Contracts.PartitionNaming.Month("census_data", new DateTime(2025, 11, 2)));
    }

    [Fact]
    public void MonthSuffixFormat_与解析侧TryParseExact一致()
    {
        Assert.Equal("yyyy_MM", Contracts.PartitionNaming.MonthSuffixFormat);
    }

    // ---- EtlSchema:隔离表列清单与状态列 DDL 生成 ----

    [Fact]
    public void BaseColumnDdl_按非空与默认值拼建表片段()
    {
        // Act
        var notNull = Contracts.EtlSchema.BaseColumnDdl(("reason", "text", true, null));
        var withDefault = Contracts.EtlSchema.BaseColumnDdl(("batch_at", "timestamp without time zone", true, "now()"));
        var nullable = Contracts.EtlSchema.BaseColumnDdl(("device_code", "text", false, null));

        // Assert
        Assert.Equal("reason text NOT NULL", notNull);
        Assert.Equal("batch_at timestamp without time zone NOT NULL DEFAULT now()", withDefault);
        Assert.Equal("device_code text", nullable);
    }

    [Fact]
    public void StatusColumnDdl_status带默认其余可空()
    {
        // Arrange
        var columns = Contracts.EtlSchema.QuarantineStatusColumns;

        // Assert:首列 status 带 pending 默认;其余列无可空约束差异(DDL 片段如实生成)
        Assert.Equal("ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'pending'",
            Contracts.EtlSchema.StatusColumnDdl(columns[0]));
        Assert.Equal("ADD COLUMN IF NOT EXISTS claimed_by text",
            Contracts.EtlSchema.StatusColumnDdl(columns[1]));
        Assert.Equal(5, columns.Length);
    }

    [Fact]
    public void QuarantineBaseColumns_含主键两列且类型落库可校验()
    {
        // Assert:主键列(legacy_table, legacy_id)存在且类型与 information_schema 口径一致
        var byName = Contracts.EtlSchema.QuarantineBaseColumns.ToDictionary(c => c.Name, c => c.PgType);
        Assert.Equal("text", byName["legacy_table"]);
        Assert.Equal("bigint", byName["legacy_id"]);
        Assert.Equal("timestamp without time zone", byName["report_time"]);
    }

    // ---- SensorValue / AlertContract:跨进程取值锁定 ----

    [Fact]
    public void PgRegex_首尾锚定无换行()
    {
        Assert.StartsWith("^", Contracts.SensorValue.PgRegex);
        Assert.EndsWith("$", Contracts.SensorValue.PgRegex);
        Assert.DoesNotContain("\n", Contracts.SensorValue.PgRegex);
    }

    [Fact]
    public void AlertContract_直写取值与API侧枚举对应()
    {
        // Assert:与 XsBigData.Api AlertTargetType.Sync=5 / AlertNotifyState.Skipped=3 一一对应,
        // 任一侧调整取值必须同步契约(测试即互认凭据)
        Assert.Equal(5, Contracts.AlertContract.SyncTargetType);
        Assert.Equal(0, Contracts.AlertContract.SyncTargetId);
        Assert.Equal(4, Contracts.AlertContract.SyncAlertType);
        Assert.Equal(3, Contracts.AlertContract.SyncNotifyState);
        Assert.Equal("legacy-sensor-live-stagnation", Contracts.AlertContract.FingerprintStagnation);
    }
}
