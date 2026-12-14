using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Npgsql;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.DbTests.Infrastructure;

/// <summary>
/// 数据库测试环境配置(S0-02)。连接串通过环境变量注入,默认指向本机开发库:
/// PG 18(postgres/postgres)、独立 MySQL 夹具实例(3307,见 scripts/test-db/start-mysql-dev.ps1)。
/// 每个夹具使用随机库名,测试结束整体删除,连续执行互不污染。
/// </summary>
public static class TestEnvironment
{
    public static string PgAdmin =>
        Environment.GetEnvironmentVariable("XSBIGDATA_TEST_PG")
        ?? "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres;Database=postgres;Timeout=15;Pooling=false";

    public static string MySqlAdmin =>
        Environment.GetEnvironmentVariable("XSBIGDATA_TEST_MYSQL")
        ?? "Server=127.0.0.1;Port=3307;User ID=root;Password=;Connection Timeout=15;Pooling=false";

    public static string NewDatabaseName(string prefix)
    {
        var raw = $"{prefix}_{DateTime.UtcNow:yyyyMMddHHmmss}_{Guid.NewGuid():N}";
        return raw[..Math.Min(48, raw.Length)];
    }
}

/// <summary>一次性 PG 测试库:按随机名建库、建最小目标 schema、结束时 FORCE 删除。</summary>
public sealed class PgTestDatabase : IAsyncDisposable
{
    private readonly NpgsqlConnectionStringBuilder adminBuilder;

    private PgTestDatabase(NpgsqlConnectionStringBuilder adminBuilder, string name, string connectionString)
    {
        this.adminBuilder = adminBuilder;
        DatabaseName = name;
        ConnectionString = connectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public static async Task<PgTestDatabase> CreateAsync(CancellationToken ct = default)
    {
        var admin = new NpgsqlConnectionStringBuilder(TestEnvironment.PgAdmin) { Pooling = false };
        var name = TestEnvironment.NewDatabaseName("xsbigdata_test");
        await using (var conn = new NpgsqlConnection(admin.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var create = conn.CreateCommand();
            create.CommandText = $"CREATE DATABASE \"{name}\" TEMPLATE template0 ENCODING 'UTF8'";
            await create.ExecuteNonQueryAsync(ct);
        }

        var builder = new NpgsqlConnectionStringBuilder(admin.ConnectionString) { Database = name, Pooling = false };
        var db = new PgTestDatabase(admin, name, builder.ConnectionString);
        await using var target = await db.OpenAsync(ct);
        await TestSchema.EnsureAsync(target, ct);
        return db;
    }

    public async Task<NpgsqlConnection> OpenAsync(CancellationToken ct = default)
    {
        var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        return conn;
    }

    /// <summary>按需建当月读数分区(跨月用例)。</summary>
    public async Task EnsureSensorPartitionAsync(DateTime month, CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await TestSchema.EnsureSensorPartitionAsync(conn, month, ct);
    }

    public async ValueTask DisposeAsync()
    {
        await using var conn = new NpgsqlConnection(adminBuilder.ConnectionString);
        await conn.OpenAsync();
        await using var drop = conn.CreateCommand();
        drop.CommandText = $"DROP DATABASE IF EXISTS \"{DatabaseName}\" WITH (FORCE)";
        await drop.ExecuteNonQueryAsync();
    }
}

/// <summary>一次性 MySQL 测试源:按随机名建库,结束时删除。用于镜像/传感器的源端样本。</summary>
public sealed class MySqlTestDatabase : IAsyncDisposable
{
    private readonly MySqlConnectionStringBuilder adminBuilder;

    private MySqlTestDatabase(MySqlConnectionStringBuilder adminBuilder, string name, string connectionString)
    {
        this.adminBuilder = adminBuilder;
        DatabaseName = name;
        ConnectionString = connectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public static async Task<MySqlTestDatabase> CreateAsync(CancellationToken ct = default)
    {
        var admin = new MySqlConnectionStringBuilder(TestEnvironment.MySqlAdmin) { Pooling = false };
        var name = TestEnvironment.NewDatabaseName("xsmig_test");
        await using (var conn = new MySqlConnection(admin.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var create = conn.CreateCommand();
            create.CommandText = $"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci";
            await create.ExecuteNonQueryAsync(ct);
        }

        var builder = new MySqlConnectionStringBuilder(admin.ConnectionString) { Database = name, Pooling = false };
        return new MySqlTestDatabase(admin, name, builder.ConnectionString);
    }

    public async Task<MySqlConnection> OpenAsync(CancellationToken ct = default)
    {
        var conn = new MySqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        return conn;
    }

    /// <summary>建立带自增主键的镜像样本表:ID 自增主键 + 可写坏值的无符号列 + 名称/金额/时间。</summary>
    public async Task CreateMirrorTableAsync(string table, CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            CREATE TABLE `{table}` (
                `ID`         bigint unsigned NOT NULL AUTO_INCREMENT,
                `Name`       varchar(64) NULL,
                `Amount`     decimal(12,2) NULL,
                `Flag`       bigint unsigned NULL,
                `ReportTime` datetime NULL,
                PRIMARY KEY (`ID`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>建立传感器活表样本(列与老库 yw_c_sensordata_tbl 对齐)。</summary>
    public async Task CreateSensorTableAsync(string table = "yw_c_sensordata_tbl", CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            CREATE TABLE `{table}` (
                `ID`          bigint unsigned NOT NULL AUTO_INCREMENT,
                `Device_ID`   bigint NULL,
                `Device_Code` varchar(64) NULL,
                `ReportTime`  datetime NULL,
                `ReportValue` text NULL,
                PRIMARY KEY (`ID`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>建立旧控制日志样本表(列与老库 yw_c_control_log_tbl / yw_d_controller_tbl 对齐),供过渡 Relay 用例。</summary>
    public async Task CreateLegacyControlTablesAsync(CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE `yw_d_controller_tbl` (
                `ID`   bigint unsigned NOT NULL AUTO_INCREMENT,
                `Name` varchar(64) NULL,
                PRIMARY KEY (`ID`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

            CREATE TABLE `yw_c_control_log_tbl` (
                `ID`            bigint unsigned NOT NULL AUTO_INCREMENT,
                `Device_ID`     bigint unsigned NOT NULL,
                `ActOrder`      varchar(32) NULL,
                `ActParam`      text NULL,
                `ActType`       varchar(8) NULL,
                `ActEntity`     varchar(64) NULL,
                `Company_ID`    bigint NULL,
                `ExecuteResult` varchar(8) NULL DEFAULT '0',
                `CreateTime`    datetime NULL,
                `ExecuteTime`   datetime NULL,
                `Memo`          varchar(64) NULL,
                PRIMARY KEY (`ID`),
                KEY `ix_device_memo` (`Device_ID`, `Memo`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>S4-02 幂等收件表(与 deploy/sql/valve-legacy-receipt.sql 同构)。</summary>
    public async Task CreateValveReceiptTableAsync(CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE `xs_valve_receipt` (
                `memo`           varchar(64)  NOT NULL,
                `control_log_id` bigint       NOT NULL,
                `legacy_log_id`  bigint unsigned NULL,
                `device_id`      bigint unsigned NULL,
                `payload_hash`   varchar(64)  NOT NULL,
                `created_at`     datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (`memo`),
                UNIQUE KEY `ux_valve_receipt_legacy_log` (`legacy_log_id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        await using var conn = new MySqlConnection(adminBuilder.ConnectionString);
        await conn.OpenAsync();
        await using var drop = conn.CreateCommand();
        drop.CommandText = $"DROP DATABASE IF EXISTS `{DatabaseName}`";
        await drop.ExecuteNonQueryAsync();
    }
}

/// <summary>一次性 SQLite 控制库样本:users/sync_job/audit_log 各一行,供 S1-04 导入用例复跑。</summary>
public sealed class SqliteTestDatabase : IAsyncDisposable
{
    private SqliteTestDatabase(string path) => Path = path;

    public string Path { get; }

    public static async Task<SqliteTestDatabase> CreateAsync(CancellationToken ct = default, string? passwordHash = null)
    {
        var path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"migrator_{Guid.NewGuid():N}.db");
        var db = new SqliteTestDatabase(path);
        var options = new DbContextOptionsBuilder<MigratorDbContext>().UseSqlite($"Data Source={path}").Options;
        await using var ctx = new MigratorDbContext(options);
        await ctx.Database.EnsureCreatedAsync(ct);
        ctx.Users.Add(new User
        {
            Username = "operator1",
            DisplayName = "测试操作员",
            PasswordHash = passwordHash ?? "$2a$11$abcdefghijklmnopqrstuv",
            Role = "operator",
            CreatedAt = new DateTime(2026, 12, 1, 9, 0, 0),
        });
        ctx.SyncJobs.Add(new SyncJobEntity
        {
            Key = "$sensorReadings",
            Kind = "sensor-pipeline",
            Enabled = true,
            IntervalSeconds = 60,
            UpdatedBy = "seed",
            UpdatedAt = new DateTime(2026, 12, 1, 9, 0, 0),
        });
        ctx.SyncJobs.Add(new SyncJobEntity
        {
            Key = "mirror/yw_test_table",
            SourceTable = "yw_test_table",
            Kind = "mirror",
            Enabled = true,
            IntervalSeconds = 300,
            Mode = "auto",
            UpdatedBy = "seed",
            UpdatedAt = new DateTime(2026, 12, 1, 9, 0, 0),
        });
        ctx.AuditLogs.Add(new AuditLog
        {
            Action = "导入样本",
            Detail = "S1-04 夹具",
            CreatedAt = new DateTime(2026, 12, 2, 10, 30, 0),
        });
        await ctx.SaveChangesAsync(ct);
        return db;
    }

    public ValueTask DisposeAsync()
    {
        // EF 的 SQLite 连接池会保持文件句柄,先清池再删除
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        foreach (var suffix in new[] { string.Empty, "-wal", "-shm" })
        {
            try
            {
                File.Delete(Path + suffix);
            }
            catch (IOException)
            {
                // 测试清理尽力而为:Xunit 进程仍持有连接时由操作系统临时目录回收
            }
        }

        return ValueTask.CompletedTask;
    }
}

/// <summary>测试目标库最小 schema(public 目标表 + legacy_mirror)。</summary>
public static class TestSchema
{
    public static async Task EnsureAsync(NpgsqlConnection conn, CancellationToken ct = default)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;

            CREATE TABLE IF NOT EXISTS sensors (
                id   integer PRIMARY KEY,
                code text NOT NULL UNIQUE,
                legacy_id bigint UNIQUE,
                name text
            );

            CREATE TABLE IF NOT EXISTS sensor_readings (
                sensor_id   integer NOT NULL,
                recorded_at timestamp without time zone NOT NULL,
                value       double precision,
                PRIMARY KEY (sensor_id, recorded_at)
            ) PARTITION BY RANGE (recorded_at);

            CREATE TABLE IF NOT EXISTS alert_events (
                id           bigint GENERATED ALWAYS AS IDENTITY,
                occurred_at  timestamp without time zone NOT NULL,
                target_type  integer NOT NULL,
                target_id    bigint NOT NULL,
                target_name  text,
                alert_type   integer NOT NULL,
                value        double precision,
                threshold    double precision,
                content      text,
                notify_state integer NOT NULL,
                memo         text,
                is_read      boolean NOT NULL DEFAULT false,
                resolved_at  timestamp without time zone,
                PRIMARY KEY (id, occurred_at)
            ) PARTITION BY RANGE (occurred_at);
            CREATE TABLE IF NOT EXISTS alert_events_default PARTITION OF alert_events DEFAULT;

            CREATE TABLE IF NOT EXISTS control_logs (
                id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                device_id     integer NOT NULL,
                act_order     text NOT NULL DEFAULT 'AC-OPEN',
                act_param     text,
                act_type      text NOT NULL DEFAULT '1',
                execute_result text,
                creator_id    integer,
                create_time   timestamp without time zone NOT NULL DEFAULT now(),
                legacy_log_id bigint,
                dispatched_at timestamp without time zone,
                executed_at   timestamp without time zone,
                dispatching_at timestamp without time zone,
                dispatch_hold_reason text,
                superseded_at timestamp without time zone,
                superseded_by bigint,
                supersede_reason text,
                reconciled_by integer,
                reconciled_at timestamp without time zone,
                reconcile_basis text
            );

            CREATE TABLE IF NOT EXISTS control_devices (
                id         integer PRIMARY KEY,
                legacy_id  bigint,
                name       text,
                on_off     boolean,
                updated_at timestamp without time zone
            );
            """;
        await cmd.ExecuteNonQueryAsync(ct);

        // 覆盖历史归档与跨月读数的常用分区(2014-12 起覆盖时区边界,至 2027-01)
        for (var month = new DateTime(2014, 12, 1); month <= new DateTime(2027, 1, 1); month = month.AddMonths(1))
        {
            await EnsureSensorPartitionAsync(conn, month, ct);
        }
    }

    public static async Task EnsureSensorPartitionAsync(NpgsqlConnection conn, DateTime month, CancellationToken ct = default)
    {
        var start = new DateTime(month.Year, month.Month, 1);
        var end = start.AddMonths(1);
        var name = $"sensor_readings_{start:yyyy_MM}";
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            CREATE TABLE IF NOT EXISTS {name} PARTITION OF sensor_readings
            FOR VALUES FROM ('{start:yyyy-MM-dd}') TO ('{end:yyyy-MM-dd}')
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
