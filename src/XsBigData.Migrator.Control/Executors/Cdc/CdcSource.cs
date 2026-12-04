using System.Data;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using MySqlConnector;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors.Cdc;

internal sealed record LogPosition(string File, long Offset);
internal sealed record CdcFile(string Name, long Size);
internal sealed record CdcHead(string Uuid, LogPosition Position, IReadOnlyList<CdcFile> Files)
{
    public int IndexOf(string file) =>
        Files.Select((entry, index) => (entry, index)).Where(x => x.entry.Name == file)
            .Select(x => x.index).DefaultIfEmpty(-1).First();

    public long Remaining(LogPosition start)
    {
        var index = IndexOf(start.File);
        var end = IndexOf(Position.File);
        if (index < 0 || end < index || start.Offset < 4 || Files[index].Size < start.Offset
            || (index == end && start.Offset > Position.Offset))
        {
            throw new CdcPauseException($"日志断档或位点回退：{start.File}:{start.Offset}");
        }

        return index == end ? Position.Offset - start.Offset
            : Files[index].Size - start.Offset + Files.Skip(index + 1).Take(end - index - 1).Sum(file => file.Size - 4)
                + Position.Offset - 4;
    }
}

internal sealed class CdcPauseException(string message) : Exception(message);
internal sealed record CdcColumn(string DataType, bool Unsigned);
internal sealed record CdcTable(MirrorSnapshotSource Source, IReadOnlyList<CdcColumn> Columns);

internal static partial class CdcSource
{
    public static MySqlConnectionStringBuilder ConnectionOptions(string connectionString) => new(connectionString)
    {
        AllowZeroDateTime = true,
        ConvertZeroDateTime = false,
        CharacterSet = "utf8mb4",
        Pooling = false,
    };

    public static async Task<string?> CheckCapabilitiesAsync(MySqlConnection conn, string[] tables, CancellationToken ct)
    {
        var settings = new MySqlConnectionStringBuilder(conn.ConnectionString);
        if (string.IsNullOrEmpty(conn.Database))
        {
            return "CDC 连接缺少源库";
        }

        if (settings.SslMode != MySqlSslMode.None
            || !IsLoopback(settings.Server))
        {
            return "行日志适配器要求通过本机回环连接；远程源需先提供经过身份验证的隧道";
        }

        await using (var cmd = new MySqlCommand("""
            SELECT @@global.log_bin, @@global.binlog_format, @@global.binlog_row_image, @@version
            """, conn))
        await using (var row = await cmd.ExecuteReaderAsync(ct))
        {
            await row.ReadAsync(ct);
            if (Convert.ToInt64(row.GetValue(0), CultureInfo.InvariantCulture) != 1)
            {
                return "源端 binlog 未开启";
            }

            if (row.GetString(1) != "ROW" || row.GetString(2) != "FULL")
            {
                return "源端需要 ROW 行日志及 FULL 前后镜像";
            }

            if (!row.GetString(3).StartsWith("5.7.", StringComparison.Ordinal))
            {
                return "当前行日志适配器仅启用已验收的 MySQL 5.7";
            }
        }

        try
        {
            await using var status = new MySqlCommand("SHOW MASTER STATUS", conn);
            await using var row = await status.ExecuteReaderAsync(ct);
            if (!await row.ReadAsync(ct))
            {
                return "源端无法提供当前日志坐标";
            }

            if (!string.IsNullOrEmpty(row.GetString(2)) || !string.IsNullOrEmpty(row.GetString(3)))
            {
                return "源端配置了 binlog 数据库过滤，无法证明镜像变更完整";
            }
        }
        catch (MySqlException ex) when (ex.Number is 1044 or 1142 or 1227)
        {
            return "CDC 账号无法查询源日志坐标";
        }

        var permissions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var grants = new MySqlCommand("SHOW GRANTS FOR CURRENT_USER", conn))
        await using (var reader = await grants.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var match = GlobalGrant().Match(reader.GetString(0));
                if (match.Success)
                {
                    permissions.UnionWith(match.Groups[1].Value.Split(',', StringSplitOptions.TrimEntries));
                }
            }
        }

        if (!permissions.Contains("ALL PRIVILEGES")
            && !permissions.IsSupersetOf(["REPLICATION SLAVE", "REPLICATION CLIENT", "RELOAD"]))
        {
            return "CDC 账号缺少 REPLICATION SLAVE、REPLICATION CLIENT 或初始快照所需的 RELOAD";
        }

        foreach (var table in tables)
        {
            var relation = $"{MirrorSync.MySqlIdent(conn.Database)}.{MirrorSync.MySqlIdent(table)}";
            await using var probe = new MySqlCommand($"SELECT * FROM {relation} LIMIT 0", conn);
            try
            {
                await probe.ExecuteScalarAsync(ct);
            }
            catch (MySqlException ex) when (ex.Number is 1142 or 1143 or 1227)
            {
                return $"CDC 账号缺少表 {table} 的完整读取权限";
            }
        }

        return null;
    }

    public static async Task<CdcHead> ReadHeadAsync(MySqlConnection conn, CancellationToken ct)
    {
        var uuid = await UuidAsync(conn, null, ct);
        LogPosition position;
        await using (var cmd = new MySqlCommand("SHOW MASTER STATUS", conn))
        await using (var row = await cmd.ExecuteReaderAsync(ct))
        {
            if (!await row.ReadAsync(ct))
            {
                throw new CdcPauseException("源端无法提供当前日志坐标");
            }

            position = new LogPosition(row.GetString(0), Convert.ToInt64(row.GetValue(1), CultureInfo.InvariantCulture));
        }

        var files = new List<CdcFile>();
        await using (var cmd = new MySqlCommand("SHOW BINARY LOGS", conn))
        await using (var row = await cmd.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                files.Add(new CdcFile(row.GetString(0), Convert.ToInt64(row.GetValue(1), CultureInfo.InvariantCulture)));
            }
        }

        var head = new CdcHead(uuid, position, files);
        _ = head.Remaining(position);
        return head;
    }

    public static async Task<string> UuidAsync(MySqlConnection conn, MySqlTransaction? tx, CancellationToken ct)
    {
        await using var cmd = new MySqlCommand("SELECT @@server_uuid", conn, tx);
        return (string)(await cmd.ExecuteScalarAsync(ct))!;
    }

    public static async Task<MySqlTransaction> StartAnchoredSnapshotAsync(MySqlConnection conn, string[] tables,
        CdcHead head, CancellationToken ct)
    {
        var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, isReadOnly: true, ct);
        try
        {
            if (head.Uuid != await UuidAsync(conn, tx, ct))
            {
                throw new CdcPauseException("读日志坐标和读快照的连接指向不同源实例");
            }

            // 第一次表读建立 InnoDB 读视图，同时固定各表 MDL，读取全表期间无需全局读锁。
            foreach (var table in tables)
            {
                await using var pin = new MySqlCommand(
                    $"SELECT 1 FROM {MirrorSync.MySqlIdent(conn.Database)}.{MirrorSync.MySqlIdent(table)} LIMIT 1", conn, tx);
                await pin.ExecuteScalarAsync(ct);
            }

            return tx;
        }
        catch
        {
            await tx.DisposeAsync();
            throw;
        }
    }

    public static async Task<CdcTable?> ReadTableAsync(MySqlConnection conn, MySqlTransaction tx,
        MirrorSnapshotSource source, CancellationToken ct)
    {
        if (source.PrimaryKey.Count == 0)
        {
            return null;
        }

        await using (var constraints = new MySqlCommand("""
            SELECT EXISTS (SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS
                WHERE (CONSTRAINT_SCHEMA = @db AND TABLE_NAME = @table
                      OR UNIQUE_CONSTRAINT_SCHEMA = @db AND REFERENCED_TABLE_NAME = @table)
                AND (UPDATE_RULE NOT IN ('RESTRICT', 'NO ACTION') OR DELETE_RULE NOT IN ('RESTRICT', 'NO ACTION')))
            """, conn, tx))
        {
            constraints.Parameters.AddWithValue("@db", source.Database);
            constraints.Parameters.AddWithValue("@table", source.Table);
            if (Convert.ToInt64(await constraints.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) != 0)
            {
                // MySQL 不保证把外键级联展开为子表行事件。
                return null;
            }
        }

        var columns = new List<CdcColumn>();
        await using var cmd = new MySqlCommand("""
            SELECT DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, EXTRA
            FROM information_schema.COLUMNS
            WHERE BINARY TABLE_SCHEMA = BINARY @db AND BINARY TABLE_NAME = BINARY @table
            ORDER BY ORDINAL_POSITION
            """, conn, tx);
        cmd.Parameters.AddWithValue("@db", source.Database);
        cmd.Parameters.AddWithValue("@table", source.Table);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            var type = row.GetString(0);
            if (row.GetString(3).Contains("GENERATED", StringComparison.OrdinalIgnoreCase)
                || (type is not ("tinyint" or "smallint" or "mediumint" or "int" or "bigint")
                    && !(type is ("varchar" or "tinytext" or "text" or "mediumtext" or "longtext")
                        && !row.IsDBNull(2) && row.GetString(2) is "utf8" or "utf8mb3" or "utf8mb4")))
            {
                return null;
            }

            columns.Add(new CdcColumn(type, row.GetString(1).Contains("unsigned", StringComparison.OrdinalIgnoreCase)));
        }

        return columns.Count == source.Columns.Count ? new CdcTable(source, columns) : null;
    }

    public static async Task<string> CommitSignatureAsync(MySqlConnection conn, LogPosition end, long start, CancellationToken ct)
    {
        if (!BinlogName().IsMatch(end.File) || start < 4 || end.Offset <= start)
        {
            throw new CdcPauseException("日志事务边界无效");
        }

        await using var cmd = new MySqlCommand(
            $"SHOW BINLOG EVENTS IN '{end.File}' FROM {start.ToString(CultureInfo.InvariantCulture)} LIMIT 1", conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct) || reader.GetString(2) != "Xid"
            || Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture) != start
            || Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture) != end.Offset)
        {
            throw new CdcPauseException($"无法复核源事务的日志边界：{end.File}:{end.Offset}");
        }

        var evidence = Enumerable.Range(0, reader.FieldCount)
            .Select(index => Convert.ToString(reader.GetValue(index), CultureInfo.InvariantCulture));
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('|', evidence))));
    }

    public static async Task<string> FileSignatureAsync(MySqlConnection conn, string file, CancellationToken ct)
    {
        // MySQL 的 SHOW BINLOG EVENTS 文件名语法要求字面量，先按白名单检查来源返回的名称。
        if (!BinlogName().IsMatch(file))
        {
            throw new CdcPauseException("源返回无法安全识别的 binlog 文件名");
        }

        await using var cmd = new MySqlCommand($"SHOW BINLOG EVENTS IN '{file}' FROM 4 LIMIT 2", conn);
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var count = 0;
        while (await reader.ReadAsync(ct))
        {
            if (count == 0 && reader.GetString(2) != "Format_desc")
            {
                throw new CdcPauseException($"未找到日志文件 {file} 的格式头");
            }

            // 只纳入文件元数据。第一笔业务事务可能在首次查询之后才出现。
            if (count > 0 && reader.GetString(2) != "Previous_gtids")
            {
                break;
            }

            var evidence = string.Join('|', Enumerable.Range(0, reader.FieldCount)
                .Select(index => Convert.ToString(reader.GetValue(index), CultureInfo.InvariantCulture)));
            sha.AppendData(Encoding.UTF8.GetBytes(evidence + "\n"));
            count++;
        }

        if (count == 0)
        {
            throw new CdcPauseException($"无法核实日志文件 {file}");
        }

        return Convert.ToHexStringLower(sha.GetHashAndReset());
    }

    private static bool IsLoopback(string server) => server.Equals("localhost", StringComparison.OrdinalIgnoreCase)
        || (IPAddress.TryParse(server, out var address) && IPAddress.IsLoopback(address));

    [GeneratedRegex(@"^GRANT ([A-Z ,_]+) ON \*\.\* TO ", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex GlobalGrant();

    [GeneratedRegex(@"^[A-Za-z0-9_.-]{1,200}$", RegexOptions.CultureInvariant)]
    private static partial Regex BinlogName();
}
