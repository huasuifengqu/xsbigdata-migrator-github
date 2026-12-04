using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

internal sealed record MirrorSourceSignature(string ServerUuid, string Engine, string? CreatedAt, long? TableId, string SchemaDigest)
{
    public bool Matches(MirrorSourceSignature other) =>
        ServerUuid == other.ServerUuid && Engine == other.Engine && SchemaDigest == other.SchemaDigest
        && (TableId.HasValue && other.TableId.HasValue ? TableId == other.TableId : CreatedAt == other.CreatedAt);
}

internal sealed record MirrorSnapshotRange(long First, long Last);

internal sealed record MirrorSnapshotSource(
    string Database, string Table, IReadOnlyList<MirrorColumn> Columns,
    IReadOnlyList<MirrorColumn> PrimaryKey, MirrorSourceSignature Signature, string StageSuffix = "")
{
    internal string RowsTable => "pg_temp." + MirrorSync.Guard("mirror_snapshot_rows" + StageSuffix);
    internal string BadTable => "pg_temp." + MirrorSync.Guard("mirror_snapshot_bad" + StageSuffix);

    public MirrorColumn? IntegralKey => PrimaryKey is [var key] && key.PgType is "smallint" or "integer" or "bigint"
        ? key : null;

    public static async Task<MirrorSnapshotSource> ReadAsync(MySqlConnection conn, MySqlTransaction tx,
        string database, string table, CancellationToken ct)
    {
        var relation = $"{MirrorSync.MySqlIdent(database)}.{MirrorSync.MySqlIdent(table)}";
        // 在读元数据之前取得表的 MDL，随后同一个事务内只做一致性读。
        await using (var pin = new MySqlCommand($"SELECT 1 FROM {relation} LIMIT 0", conn, tx))
        {
            await pin.ExecuteScalarAsync(ct);
        }

        string server;
        string engine;
        string? created;
        await using (var metadata = new MySqlCommand("""
            SELECT @@server_uuid, ENGINE, DATE_FORMAT(CREATE_TIME, '%Y-%m-%d %H:%i:%s')
            FROM information_schema.TABLES
            WHERE BINARY TABLE_SCHEMA = BINARY @db AND BINARY TABLE_NAME = BINARY @table
              AND TABLE_TYPE = 'BASE TABLE'
            """, conn, tx))
        {
            metadata.Parameters.AddWithValue("@db", database);
            metadata.Parameters.AddWithValue("@table", table);
            await using var row = await metadata.ExecuteReaderAsync(ct);
            if (!await row.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.NotFound, $"源表不存在：{database}.{table}");
            }

            server = row.GetString(0);
            engine = row.IsDBNull(1) ? "" : row.GetString(1);
            created = row.IsDBNull(2) ? null : row.GetString(2);
        }

        if (!engine.Equals("InnoDB", StringComparison.OrdinalIgnoreCase))
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"源表 {database}.{table} 的引擎 {engine} 无法提供本流程需要的一致性快照");
        }

        var columns = await MirrorSync.LoadColumnsAsync(conn, database, table, ct, tx);
        var primaryKey = new List<MirrorColumn>();
        var rawColumns = new List<string?[]>();
        await using (var read = new MySqlCommand("""
            SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, CHARACTER_SET_NAME, COLLATION_NAME, EXTRA, GENERATION_EXPRESSION
            FROM information_schema.COLUMNS
            WHERE BINARY TABLE_SCHEMA = BINARY @db AND BINARY TABLE_NAME = BINARY @table
            ORDER BY ORDINAL_POSITION
            """, conn, tx))
        {
            read.Parameters.AddWithValue("@db", database);
            read.Parameters.AddWithValue("@table", table);
            await using var row = await read.ExecuteReaderAsync(ct);
            while (await row.ReadAsync(ct))
            {
                rawColumns.Add(Enumerable.Range(0, row.FieldCount)
                    .Select(i => row.IsDBNull(i) ? null : row.GetString(i)).ToArray());
            }
        }

        await using (var read = new MySqlCommand("""
            SELECT COLUMN_NAME FROM information_schema.STATISTICS
            WHERE BINARY TABLE_SCHEMA = BINARY @db AND BINARY TABLE_NAME = BINARY @table AND INDEX_NAME = 'PRIMARY'
            ORDER BY SEQ_IN_INDEX
            """, conn, tx))
        {
            read.Parameters.AddWithValue("@db", database);
            read.Parameters.AddWithValue("@table", table);
            await using var row = await read.ExecuteReaderAsync(ct);
            while (await row.ReadAsync(ct))
            {
                var name = row.GetString(0);
                primaryKey.Add(columns.Single(column => column.SourceName == name));
            }
        }

        var schemaDigest = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(
            new { rawColumns, columns, primaryKey })));
        var tableId = await TryReadTableIdAsync(conn, tx, $"{database}/{table}", ct);
        if (tableId is null && created is null)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"源表 {database}.{table} 缺少可核对的世代标识");
        }

        return new MirrorSnapshotSource(database, table, columns, primaryKey,
            new MirrorSourceSignature(server, engine, created, tableId, schemaDigest));
    }

    public async Task<(long Valid, long Bad, bool Canceled)> LoadAsync(MySqlConnection mysql, MySqlTransaction sourceTx,
        NpgsqlConnection pg, MirrorSnapshotRange? range, int pageSize, Func<Task<bool>> isCanceled, CancellationToken ct)
    {
        var names = string.Join(", ", Columns.Select(column => MirrorSync.Guard(column.Name)));
        var definitions = string.Join(", ", Columns.Select(column => $"{MirrorSync.Guard(column.Name)} {column.PgType}"));
        await using (var create = new NpgsqlCommand($"""
            CREATE TEMP TABLE {RowsTable} ({definitions});
            CREATE TEMP TABLE {BadTable} (source_pk text, failed_column text, reason text, raw_values jsonb);
            """, pg))
        {
            await create.ExecuteNonQueryAsync(ct);
        }

        var select = string.Join(", ", Columns.Select(column => MirrorSync.MySqlIdent(column.SourceName)));
        var relation = $"{MirrorSync.MySqlIdent(Database)}.{MirrorSync.MySqlIdent(Table)}";
        await using var read = new MySqlCommand($"SELECT {select} FROM {relation}", mysql, sourceTx)
        {
            CommandTimeout = 300,
        };
        if (range is not null)
        {
            var key = MirrorSync.MySqlIdent(IntegralKey!.SourceName);
            read.CommandText += $" WHERE {key} BETWEEN @first AND @last";
            read.Parameters.AddWithValue("@first", range.First);
            read.Parameters.AddWithValue("@last", range.Last);
        }

        var types = Columns.Select(column => column.PgType == "date" ? NpgsqlDbType.Date : MirrorSync.CopyType(column.PgType)).ToArray();
        var columnIndexes = Columns.Select((column, index) => (column.Name, Index: index)).ToDictionary(column => column.Name, column => column.Index);
        var keyIndexes = PrimaryKey.Select(column => columnIndexes[column.Name]).ToArray();
        var good = new List<object?[]>(pageSize);
        var bad = new List<object?[]>(pageSize);
        long validRows = 0;
        long badRows = 0;
        long bufferedBytes = 0;
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                if (TryNormalize(reader, keyIndexes, out var values))
                {
                    validRows++;
                    good.Add(values);
                }
                else
                {
                    badRows++;
                    bad.Add(values);
                }

                bufferedBytes += values.Sum(value => value switch
                {
                    byte[] bytes => (long)bytes.Length,
                    string text => text.Length * 2L,
                    _ => 32L,
                });
                if (good.Count + bad.Count < pageSize && bufferedBytes < 8 * 1024 * 1024)
                {
                    continue;
                }

                await FlushAsync(pg, names, types, good, bad, ct);
                bufferedBytes = 0;
                await WorkerFaults.TriggerAsync("snapshot-load", ct);
                if (await isCanceled())
                {
                    return (validRows, badRows, true);
                }
            }
        }

        await FlushAsync(pg, names, types, good, bad, ct);
        return (validRows, badRows, false);
    }

    private static async Task<long?> TryReadTableIdAsync(MySqlConnection conn, MySqlTransaction tx, string name, CancellationToken ct)
    {
        await using var read = new MySqlCommand("""
            SELECT TABLE_ID FROM information_schema.INNODB_SYS_TABLES WHERE BINARY NAME = BINARY @name
            """, conn, tx);
        read.Parameters.AddWithValue("@name", name);
        try
        {
            var value = await read.ExecuteScalarAsync(ct);
            return value is null or DBNull ? null : Convert.ToInt64(value, CultureInfo.InvariantCulture);
        }
        catch (MySqlException ex) when (ex.Number is 1109 or 1227 or 1142)
        {
            // 普通只读账号通常不可读 InnoDB 内部目录，使用创建时间和结构签名。
            return null;
        }
    }

    private bool TryNormalize(MySqlDataReader reader, int[] keyIndexes, out object?[] values)
    {
        values = new object?[Columns.Count];
        for (var i = 0; i < Columns.Count; i++)
        {
            try
            {
                values[i] = reader.IsDBNull(i) ? null : Normalize(reader.GetValue(i), Columns[i].PgType);
            }
            catch (Exception ex) when (ex is ArgumentException or OverflowException or InvalidCastException
                or FormatException or JsonException or MySqlConversionException)
            {
                var raw = Enumerable.Range(0, Columns.Count)
                    .ToDictionary(index => Columns[index].SourceName, index => RawValue(reader, index));
                var sourcePk = keyIndexes.Length == 0 ? null : JsonSerializer.Serialize(keyIndexes.Select(index => RawValue(reader, index)));
                var reason = ex.Message.Length <= 500 ? ex.Message : ex.Message[..500];
                values = [sourcePk, Columns[i].SourceName, reason.Replace("\0", "\\0", StringComparison.Ordinal), JsonSerializer.Serialize(raw)];
                return false;
            }
        }

        return true;
    }

    private static object Normalize(object input, string type)
    {
        if (input is MySqlDateTime date)
        {
            if (!date.IsValidDateTime)
            {
                throw new ArgumentException($"无法映射日期 {date}");
            }

            input = date.GetDateTime();
        }

        return type switch
        {
            "boolean" => Convert.ToBoolean(input, CultureInfo.InvariantCulture),
            "smallint" => Convert.ToInt16(input, CultureInfo.InvariantCulture),
            "integer" => Convert.ToInt32(input, CultureInfo.InvariantCulture),
            "bigint" => Convert.ToInt64(input, CultureInfo.InvariantCulture),
            "date" when input is DateTime value => DateOnly.FromDateTime(value),
            "time without time zone" when input is TimeSpan value && (value < TimeSpan.Zero || value >= TimeSpan.FromDays(1))
                => throw new ArgumentException($"无法映射时间 {value}"),
            "bytea" when input is ulong bits => EncodeBits(bits),
            "jsonb" => ValidateJson(input),
            _ when type == "text" || type.StartsWith("varchar(", StringComparison.Ordinal) => TextValue(input),
            _ => TypeMap.Normalize(input)!,
        };
    }

    private static byte[] EncodeBits(ulong bits)
    {
        var bytes = new byte[sizeof(ulong)];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, bits);
        return bytes;
    }

    private static string TextValue(object input)
    {
        var value = input is byte[] bytes ? Convert.ToHexStringLower(bytes)
            : Convert.ToString(input, CultureInfo.InvariantCulture) ?? "";
        if (value.Contains('\0'))
        {
            throw new ArgumentException("文本包含 PostgreSQL 无法存储的 NUL 字符");
        }

        return value;
    }

    private static string ValidateJson(object input)
    {
        var value = TextValue(input);
        using var parsed = JsonDocument.Parse(value);
        if (ContainsNul(parsed.RootElement))
        {
            throw new ArgumentException("JSON 包含 PostgreSQL 无法存储的 NUL 字符");
        }

        return value;
    }

    private static bool ContainsNul(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.String => element.GetString()!.Contains('\0'),
        JsonValueKind.Object => element.EnumerateObject().Any(property => property.Name.Contains('\0') || ContainsNul(property.Value)),
        JsonValueKind.Array => element.EnumerateArray().Any(ContainsNul),
        _ => false,
    };

    private static string? RawValue(MySqlDataReader reader, int index)
    {
        try
        {
            var value = reader.IsDBNull(index) ? null : reader.GetValue(index);
            return value is byte[] bytes ? Convert.ToHexStringLower(bytes)
                : Convert.ToString(value, CultureInfo.InvariantCulture)?.Replace("\0", "\\0", StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is OverflowException or FormatException or MySqlConversionException)
        {
            return $"[{ex.GetType().Name}]";
        }
    }

    private async Task FlushAsync(NpgsqlConnection conn, string columns, NpgsqlDbType[] types,
        List<object?[]> good, List<object?[]> bad, CancellationToken ct)
    {
        if (good.Count > 0)
        {
            await CopyAsync(conn, $"COPY {RowsTable} ({columns}) FROM STDIN (FORMAT BINARY)", types, good, ct);
        }

        if (bad.Count > 0)
        {
            await CopyAsync(conn, $"COPY {BadTable} FROM STDIN (FORMAT BINARY)",
                [NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Jsonb], bad, ct);
        }
    }

    private static async Task CopyAsync(NpgsqlConnection conn, string sql, NpgsqlDbType[] types,
        List<object?[]> rows, CancellationToken ct)
    {
        await using var writer = await conn.BeginBinaryImportAsync(sql, ct);
        foreach (var row in rows)
        {
            await MirrorSync.WriteCopyRowAsync(writer, row, types, ct);
        }

        await writer.CompleteAsync(ct);
        rows.Clear();
    }
}
