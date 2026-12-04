using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Npgsql;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 控制库连接与版本化迁移(S1-03)。迁移脚本作为嵌入资源随程序集发布,
/// 以 control.schema_migration 记录版本与校验和;启动时只校验兼容版本。
/// </summary>
public sealed class ControlDatabase(string connectionString)
{
    private const long MigrationLockKey = 0x5853_4249_4744_4354L; // "XSBIGDCT"

    public string ConnectionString { get; } = connectionString;

    public async Task<NpgsqlConnection> OpenAsync(CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(ConnectionString))
        {
            throw new InvalidOperationException("缺少控制库连接串(Control:ConnectionString / ConnectionStrings:Default)");
        }

        var conn = new NpgsqlConnection(ConnectionString);
        try
        {
            await conn.OpenAsync(ct);
            return conn;
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    /// <summary>执行全部未应用迁移;返回最终版本。并发迁移由 advisory lock 串行化。</summary>
    public async Task<int> MigrateAsync(CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using (var sem = conn.CreateCommand())
        {
            sem.CommandText = "SELECT pg_advisory_lock($1)";
            sem.Parameters.AddWithValue(MigrationLockKey);
            await sem.ExecuteNonQueryAsync(ct);
        }

        try
        {
            await using (var create = conn.CreateCommand())
            {
                create.CommandText = """
                    CREATE SCHEMA IF NOT EXISTS control;
                    CREATE TABLE IF NOT EXISTS control.schema_migration (
                        version    integer PRIMARY KEY,
                        name       text NOT NULL,
                        checksum   text NOT NULL,
                        applied_at timestamptz NOT NULL DEFAULT now()
                    )
                    """;
                await create.ExecuteNonQueryAsync(ct);
            }

            var applied = new Dictionary<int, string>();
            await using (var read = conn.CreateCommand())
            {
                read.CommandText = "SELECT version, checksum FROM control.schema_migration";
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    applied[reader.GetInt32(0)] = reader.GetString(1);
                }
            }

            var version = applied.Count == 0 ? 0 : applied.Keys.Max();
            foreach (var (v, name, sql, checksum) in LoadScripts())
            {
                if (applied.TryGetValue(v, out var existing))
                {
                    // v3 按检出时的换行计算校验和，允许同一 SQL 从 CRLF 制品升级到 LF 制品。
                    if (!string.Equals(existing, checksum, StringComparison.OrdinalIgnoreCase)
                        && !string.Equals(existing, Checksum(sql.Replace("\n", "\r\n", StringComparison.Ordinal)),
                            StringComparison.OrdinalIgnoreCase))
                    {
                        throw new InvalidOperationException(
                            $"控制库迁移 {v}_{name} 校验和不一致:已应用 {existing},当前 {checksum}。禁止修改已发布迁移,请新增版本。");
                    }

                    continue;
                }

                await using var tx = await conn.BeginTransactionAsync(ct);
                await using (var apply = new NpgsqlCommand(sql, conn, tx))
                {
                    await apply.ExecuteNonQueryAsync(ct);
                }

                await using (var record = new NpgsqlCommand(
                                 "INSERT INTO control.schema_migration (version, name, checksum) VALUES ($1, $2, $3)",
                                 conn, tx))
                {
                    record.Parameters.AddWithValue(v);
                    record.Parameters.AddWithValue(name);
                    record.Parameters.AddWithValue(checksum);
                    await record.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
                version = Math.Max(version, v);
            }

            return version;
        }
        finally
        {
            await using var unlock = conn.CreateCommand();
            unlock.CommandText = "SELECT pg_advisory_unlock($1)";
            unlock.Parameters.AddWithValue(MigrationLockKey);
            await unlock.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>运行时兼容自检:库版本不得高于程序集已知版本。</summary>
    public async Task VerifyVersionAsync(int requiredVersion, CancellationToken ct = default)
    {
        await using var conn = await OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COALESCE(max(version), 0) FROM control.schema_migration";
        var actual = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
        if (actual < requiredVersion)
        {
            throw new InvalidOperationException(
                $"控制库版本 {actual} 低于程序集要求 {requiredVersion};请先执行迁移");
        }
    }

    private static IEnumerable<(int Version, string Name, string Sql, string Checksum)> LoadScripts()
    {
        var assembly = typeof(ControlDatabase).Assembly;
        foreach (var resource in assembly.GetManifestResourceNames()
                     .Where(n => n.Contains(".Migrations.", StringComparison.Ordinal) && n.EndsWith(".sql", StringComparison.Ordinal))
                     .OrderBy(n => n, StringComparer.Ordinal))
        {
            var file = resource[(resource.LastIndexOf(".Migrations.", StringComparison.Ordinal) + ".Migrations.".Length)..];
            var underscore = file.IndexOf('_');
            if (underscore <= 0 || !int.TryParse(file[..underscore], out var version))
            {
                continue;
            }

            using var stream = assembly.GetManifestResourceStream(resource)
                ?? throw new InvalidOperationException($"无法读取迁移资源:{resource}");
            using var reader = new StreamReader(stream, Encoding.UTF8);
            var sql = reader.ReadToEnd().Replace("\r\n", "\n", StringComparison.Ordinal);
            yield return (version, file[(underscore + 1)..^4], sql, Checksum(sql));
        }
    }

    private static string Checksum(string sql) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(sql))).ToLowerInvariant();
}
