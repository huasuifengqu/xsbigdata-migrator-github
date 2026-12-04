using System.Text;
using MySqlConnector;

namespace XsBigData.Migrator;

/// <summary>老库表目录:information_schema 读表清单(行数/容量/自增列/主键),供 list 展示与选择。</summary>
public sealed record LegacyTableInfo(
    string Name,
    long Rows,
    decimal SizeMb,
    string? AutoIncColumn,
    IReadOnlyList<string> PrimaryKey)
{
    /// <summary>
    /// 可增量水位同步 = 有自增列,且该自增列本身就是单列主键(技术债清单 3.2/B-10 收紧:
    /// 水位按自增列推进,而合并仲裁键是主键——两者不一致时,"新自增 ID 但旧主键值"的行会被
    /// 旧镜像行的 upsert 吞掉或产生不可预期的覆盖,增量前提不成立,退回全量刷)。
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public bool CanIncremental =>
        AutoIncColumn is not null
        && PrimaryKey.Count == 1
        && string.Equals(PrimaryKey[0], AutoIncColumn, StringComparison.OrdinalIgnoreCase);
}

public static class LegacyCatalog
{
    /// <summary>读指定库的全部基础表(按行数降序)。只走 information_schema,不触碰业务数据。</summary>
    public static async Task<List<LegacyTableInfo>> ListTablesAsync(MySqlConnection connection, string database, CancellationToken ct = default)
    {
        var sizes = new Dictionary<string, (long Rows, decimal Size)>();
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = """
                SELECT TABLE_NAME, IFNULL(TABLE_ROWS, 0),
                       ROUND((IFNULL(DATA_LENGTH,0) + IFNULL(INDEX_LENGTH,0)) / 1024 / 1024, 2)
                FROM information_schema.TABLES
                WHERE TABLE_SCHEMA = @db AND TABLE_TYPE = 'BASE TABLE'
                """;
            cmd.Parameters.AddWithValue("@db", database);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var rows = Convert.ToInt64(reader.GetFieldValue<object>(1));
                sizes[reader.GetString(0)] = (rows, reader.GetDecimal(2));
            }
        }

        // COLUMN_KEY='PRI' 给出主键成员,EXTRA 含 auto_increment 给出自增列;一次查询拿全库
        var keys = new Dictionary<string, (string? AutoInc, List<string> Pk)>();
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = """
                SELECT TABLE_NAME, COLUMN_NAME, EXTRA, COLUMN_KEY
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = @db AND (COLUMN_KEY = 'PRI' OR EXTRA LIKE '%auto_increment%')
                ORDER BY TABLE_NAME, ORDINAL_POSITION
                """;
            cmd.Parameters.AddWithValue("@db", database);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var table = reader.GetString(0);
                var column = reader.GetString(1);
                var entry = keys.TryGetValue(table, out var found) ? found : (null, new List<string>());
                if (reader.GetString(3) == "PRI")
                {
                    entry.Pk.Add(column);
                }

                if (reader.GetString(2).Contains("auto_increment", StringComparison.OrdinalIgnoreCase))
                {
                    entry.AutoInc = column;
                }

                keys[table] = entry;
            }
        }

        return [.. sizes.Select(kv =>
        {
            var (autoInc, pk) = keys.TryGetValue(kv.Key, out var found) ? found : (null, new List<string>());
            return new LegacyTableInfo(kv.Key, kv.Value.Rows, kv.Value.Size, autoInc, pk);
        }).OrderByDescending(t => t.Rows).ThenBy(t => t.Name, StringComparer.Ordinal)];
    }

    /// <summary>渲染表清单到控制台:序号、表名、行数、MB、主键、增量能力、是否已选。</summary>
    public static void Print(IEnumerable<LegacyTableInfo> tables, ISet<string> selected)
    {
        Console.WriteLine($"  {"#",-4} {"表名",-42} {"行数",10} {"MB",8}  {"主键",-20} {"增量",-4} 已选");
        Console.WriteLine(new string('-', 108));
        var index = 0;
        foreach (var t in tables)
        {
            index++;
            Console.WriteLine(
                $"  {index,-4} {t.Name,-42} {t.Rows,10} {t.SizeMb,8}  {string.Join(",", t.PrimaryKey),-20} {(t.CanIncremental ? "可" : "-"),-4} {(selected.Contains(t.Name) ? "✔" : "")}");
        }

        Console.WriteLine($"\n  共 {index} 张表。选择:select add <序号或表名(逗号分隔)> [--every 30m]");
    }
}
