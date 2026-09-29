using Microsoft.Extensions.Configuration;
using MySqlConnector;
using Npgsql;

namespace XsBigData.Migrator;

/// <summary>
/// 统一的连接打开方法(C-P2-1:原先 OpenPg/OpenMySql 散落在 Program/SyncDaemonService/ManualRunner/SyncOverviewService 四处,
/// 语义必须一致——MySQL 侧零值日期可读 + utf8mb4,缺连接串直接抛)。
/// </summary>
public static class Db
{
    /// <summary>打开 PG(migrator 业务库)连接;连接串缺失抛 InvalidOperationException。
    /// P-6:异步 Open——daemon/网页/CLI 调用方全在 async 上下文,同步 Open 白占线程池线程。
    /// 审查 2026-09-08 B-6:会话时区显式钉 Asia/Shanghai——etl_sync_state/control_logs 等
    /// timestamp 列由 PG 侧 now() 写入,此前会话时区随环境漂移,会让 C# 侧 DateTime.Now 比较
    /// 错 8 小时(作业每 tick 误判到期)。钉定后 now()=北京墙钟,与 API 业务时间戳及宿主
    /// (北京)DateTime.Now 一致;不变量:宿主时区须为北京时间(容器化前先落地 TimeProvider,见 A-16)。</summary>
    public static async Task<NpgsqlConnection> OpenPgAsync(IConfiguration configuration, CancellationToken ct = default)
    {
        var connectionString = configuration.GetConnectionString("Default")
            ?? throw new InvalidOperationException("缺少 ConnectionStrings:Default(开发机:dotnet user-secrets set;部署:环境变量)");
        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Timezone = "Asia/Shanghai",
        };
        var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /// <summary>打开老库 MySQL 连接;C-P1-3:零值日期读作 DateTime.MinValue(下游防御/隔离),字符集固定 utf8mb4 防中文乱码。
    /// P-6:异步 Open,理由同 OpenPgAsync。</summary>
    public static async Task<MySqlConnection> OpenMySqlAsync(IConfiguration configuration, CancellationToken ct = default)
    {
        var connectionString = configuration.GetConnectionString("LegacyMySql")
            ?? throw new InvalidOperationException("缺少 ConnectionStrings:LegacyMySql(开发机:dotnet user-secrets set;部署:环境变量)");
        var builder = new MySqlConnectionStringBuilder(connectionString)
        {
            AllowZeroDateTime = true,
            ConvertZeroDateTime = true,
            CharacterSet = "utf8mb4",
        };

        var connection = new MySqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /// <summary>
    /// 会话级 advisory lock 抢锁(C-P2-1:daemon 与 ManualRunner 原各写一份同款 SQL,收敛到这里;
    /// 锁随连接存活,断开即释放)。返回 true 表示抢到。
    /// S-10:直接用 64 位整数锁键,不再 hashtext(text)——hashtext 是未公开函数,跨 PG 大版本
    /// 不保证算法稳定,且 int4 键空间存在碰撞可能;编译期常量可移植且零碰撞。
    /// </summary>
    public static async Task<bool> TryAdvisoryLockAsync(NpgsqlConnection connection, long key, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT pg_try_advisory_lock($1)";
        cmd.Parameters.AddWithValue(key);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }
}
