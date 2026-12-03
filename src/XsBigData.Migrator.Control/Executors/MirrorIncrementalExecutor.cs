using Microsoft.Extensions.Logging;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

public sealed record ExecutorOutcome(AttemptStatus Status, BatchCounts Counts, string? Error)
{
    public static ExecutorOutcome Succeeded(BatchCounts counts) => new(AttemptStatus.Succeeded, counts, null);
    public static ExecutorOutcome Canceled(BatchCounts counts) => new(AttemptStatus.Canceled, counts, "cancel requested");
}

/// <summary>
/// S1-09 增量镜像:沿用类型映射/流式读取/binary COPY;固定本轮上界,按实际扫描源键翻页,
/// 重叠回读游标独立于已提交检查点;每批经 S1-07 受保护提交,整页坏行同样推进检查点。
/// </summary>
public sealed class MirrorIncrementalExecutor(
    ControlDatabase database,
    ControlOptions options,
    BatchCoordinator coordinator,
    WorkerLease lease,
    Microsoft.Extensions.Logging.ILogger<MirrorIncrementalExecutor> logger)
{
    private const string ConversionVersion = "mirror-v1";
    private const string BadRowIssueVersion = "mirror-normalize-v1";

    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest claimed, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(options.LegacyMySqlConnectionString))
        {
            throw new ControlException(ControlErrors.Unavailable, "缺少老库连接串(Control:LegacyMySqlConnectionString)");
        }

        var source = new MySqlConnectionStringBuilder(options.LegacyMySqlConnectionString)
        {
            AllowZeroDateTime = true,
            ConvertZeroDateTime = true,
            CharacterSet = "utf8mb4",
        };
        var databaseName = source.Database;
        await using var mySql = new MySqlConnection(source.ConnectionString);
        await mySql.OpenAsync(ct);

        var table = claimed.SourceTable
            ?? throw new ControlException(ControlErrors.Invalid, $"镜像请求缺少源表:{claimed.JobKey}");
        var info = (await LegacyCatalog.ListTablesAsync(mySql, databaseName, ct))
            .FirstOrDefault(t => t.Name.Equals(table, StringComparison.OrdinalIgnoreCase))
            ?? throw new ControlException(ControlErrors.NotFound, $"老库中不存在表:{table}");
        if (!info.CanIncremental)
        {
            throw new ControlException(ControlErrors.Invalid, $"{table} 不具备增量条件(需自增列 + 单列主键)");
        }

        var columns = await MirrorSync.LoadColumnsAsync(mySql, databaseName, table, ct);
        await using (var pg = await database.OpenAsync(ct))
        {
            await MirrorSync.EnsureTableAsync(pg, table, columns, info, ct);
            await EnsureBadRowsAsync(pg, ct);
        }

        var scan = await coordinator.GetScanProgressAsync(claimed, options.OverlapIds, options.BatchSize,
            async () => await QueryUpperBoundAsync(mySql, databaseName, table, info.AutoIncColumn!, ct)
                ?? throw new ControlException(ControlErrors.NeedsReconciliation,
                    $"{table} 自增键最大值超出 bigint 水位范围,停在已提交检查点"), ct);
        var upperBound = scan.Upper;
        var pendingPageEnd = scan.PendingPageEnd;

        var staging = await EnsureStagingAsync(claimed.AttemptId, columns, ct);
        var pkBare = info.PrimaryKey[0].ToLowerInvariant();
        var committed = claimed.Checkpoint;
        var scanCursor = scan.Cursor;
        var stepNo = 1;
        var seqNo = scan.CompletedPages;
        var total = BatchCounts.Empty;
        logger.LogInformation("镜像 {Table}:检查点 {Checkpoint},本轮上界 {Upper},起始游标 {Cursor}",
            table, committed, upperBound, scanCursor);

        while (true)
        {
            var page = await ReadPageAsync(mySql, databaseName, table, columns, info, scanCursor, pendingPageEnd ?? upperBound,
                scan.PageSize, ct);
            if (pendingPageEnd is { } plannedEnd && page.LastSourceKey != plannedEnd)
            {
                throw new ControlException(ControlErrors.NeedsReconciliation, $"源页结束键与已登记批次不符: {plannedEnd}");
            }

            if (page.Rows.Count == 0 && page.BadRows.Count == 0)
            {
                break;
            }

            var pageMaxId = page.LastSourceKey > scanCursor ? page.LastSourceKey : scanCursor;
            logger.LogInformation("镜像 {Table} 页 {Seq}:扫描 {Rows}+坏行 {Bad},源键至 {Max}",
                table, seqNo + 1, page.Rows.Count, page.BadRows.Count, pageMaxId);
            seqNo++;
            var batchId = await coordinator.EnsurePlanAsync(
                claimed, stepNo, seqNo, scanCursor, pageMaxId, ConversionVersion, ct, checkpointBefore: committed);

            var result = await coordinator.ExecuteAsync(
                batchId, claimed, pageMaxId, upperBound, null,
                (conn, tx, innerCt) => WriteBatchAsync(
                    conn, tx, staging, table, pkBare, columns, page, innerCt),
                ct);

            total = total.Add(result.Counts);
            scanCursor = pageMaxId;
            committed = result.CheckpointAfter;
            pendingPageEnd = null;

            if (await lease.IsCancelRequestedAsync(claimed.RequestId, ct))
            {
                return ExecutorOutcome.Canceled(total);
            }

            if (scanCursor >= upperBound)
            {
                break;
            }
        }

        return ExecutorOutcome.Succeeded(total);
    }

    private sealed record PageData(
        List<(long Id, object?[] Values)> Rows,
        List<BadRow> BadRows,
        long LastSourceKey);

    private sealed record BadRow(
        string SourceTable, string? SourcePk, string? FailedColumn, string Reason, string RawValues);

    private async Task<PageData> ReadPageAsync(
        MySqlConnection mySql, string databaseName, string table, List<MirrorColumn> columns,
        LegacyTableInfo info, long fromExclusive, long toInclusive, int pageSize, CancellationToken ct)
    {
        var autoColumn = info.AutoIncColumn!;
        var autoIndex = columns.FindIndex(c => c.SourceName == autoColumn);
        var selectList = string.Join(", ", columns.Select(c => MirrorSync.MySqlIdent(c.SourceName)));
        var rows = new List<(long, object?[])>(pageSize);
        var badRows = new List<BadRow>();
        var lastKey = fromExclusive;

        await using var cmd = mySql.CreateCommand();
        cmd.CommandText = $"SELECT {selectList} FROM {MirrorSync.MySqlIdent(databaseName)}.{MirrorSync.MySqlIdent(table)} " +
                          $"WHERE {MirrorSync.MySqlIdent(autoColumn)} > @w AND {MirrorSync.MySqlIdent(autoColumn)} <= @u " +
                          $"ORDER BY {MirrorSync.MySqlIdent(autoColumn)} LIMIT @n";
        cmd.Parameters.AddWithValue("@w", fromExclusive);
        cmd.Parameters.AddWithValue("@u", toInclusive);
        cmd.Parameters.AddWithValue("@n", pageSize);
        cmd.CommandTimeout = 300;
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var id = Convert.ToInt64(reader.GetValue(autoIndex));
            lastKey = id;
            var values = new object?[columns.Count];
            var failed = false;
            for (var i = 0; i < columns.Count; i++)
            {
                if (reader.IsDBNull(i))
                {
                    values[i] = null;
                    continue;
                }

                try
                {
                    values[i] = NormalizeValue(reader.GetValue(i));
                }
                catch (Exception ex)
                {
                    badRows.Add(new BadRow(
                        table,
                        id.ToString(System.Globalization.CultureInfo.InvariantCulture),
                        columns[i].SourceName,
                        Truncate(ex.Message),
                        JsonSerializer.Serialize(RawSnapshot(reader, columns))));
                    failed = true;
                    break;
                }
            }

            if (!failed)
            {
                rows.Add((id, values));
            }
        }

        return new PageData(rows, badRows, lastKey);
    }

    private async Task<BatchCounts> WriteBatchAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string staging, string table, string pkBare,
        List<MirrorColumn> columns, PageData page, CancellationToken ct)
    {
        var safeTable = MirrorSync.Guard(table);
        var names = string.Join(", ", columns.Select(c => MirrorSync.Guard(c.Name)));
        var types = columns.Select(c => MirrorSync.CopyType(c.PgType)).ToArray();

        if (page.Rows.Count > 0)
        {
            await using (var clear = new NpgsqlCommand($"TRUNCATE {staging}", conn, tx))
            {
                await clear.ExecuteNonQueryAsync(ct);
            }

            await using (var writer = await conn.BeginBinaryImportAsync(
                             $"COPY {staging} ({names}) FROM STDIN (FORMAT BINARY)", ct))
            {
                foreach (var (_, values) in page.Rows)
                {
                    await writer.StartRowAsync(ct);
                    for (var i = 0; i < values.Length; i++)
                    {
                        if (values[i] is null)
                        {
                            await writer.WriteNullAsync(ct);
                        }
                        else
                        {
                            await writer.WriteAsync(values[i], types[i], ct);
                        }
                    }
                }

                await writer.CompleteAsync(ct);
            }
        }

        var pk = MirrorSync.Guard(pkBare);
        var updateColumns = columns.Where(c => c.Name != pkBare).ToList();
        var updates = string.Join(", ", updateColumns.Select(c =>
            $"{MirrorSync.Guard(c.Name)} = EXCLUDED.{MirrorSync.Guard(c.Name)}"));
        var changed = updateColumns.Count == 0
            ? string.Empty
            : " WHERE " + string.Join(" OR ", updateColumns.Select(c =>
                $"{safeTable}.{MirrorSync.Guard(c.Name)} IS DISTINCT FROM EXCLUDED.{MirrorSync.Guard(c.Name)}"));
        var mergeSql = updates.Length == 0
            ? $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM {staging} " +
              $"ON CONFLICT ({pk}) DO NOTHING RETURNING (xmax = 0) AS inserted"
            : $"INSERT INTO legacy_mirror.{safeTable} ({names}) SELECT {names} FROM {staging} " +
              $"ON CONFLICT ({pk}) DO UPDATE SET {updates}{changed} RETURNING (xmax = 0) AS inserted";

        long inserted = 0;
        long updated = 0;
        if (page.Rows.Count > 0)
        {
            await using var merge = new NpgsqlCommand(mergeSql, conn, tx);
            await using var reader = await merge.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                if (reader.GetBoolean(0))
                {
                    inserted++;
                }
                else
                {
                    updated++;
                }
            }
        }

        await WriteBadRowsAsync(conn, tx, table, page.BadRows, ct);

        var scanned = page.Rows.Count + page.BadRows.Count;
        var unchanged = page.Rows.Count - inserted - updated;
        return new BatchCounts(scanned, inserted, updated, Math.Max(0, unchanged), page.BadRows.Count);
    }

    private async Task<string> EnsureStagingAsync(Guid attemptId, List<MirrorColumn> columns, CancellationToken ct)
    {
        var name = "staging." + MirrorSync.Guard("a_" + attemptId.ToString("N"));
        var defs = string.Join(", ", columns.Select(c => $"{MirrorSync.Guard(c.Name)} {MirrorSync.StagingPgType(c.PgType)}"));
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"""
            CREATE SCHEMA IF NOT EXISTS staging;
            CREATE TABLE IF NOT EXISTS {name} ({defs});
            """, conn);
        await cmd.ExecuteNonQueryAsync(ct);
        return name;
    }

    private async Task EnsureBadRowsAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;
            CREATE TABLE IF NOT EXISTS legacy_mirror.mirror_bad_rows (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                source_table text NOT NULL, source_pk text, failed_column text,
                reason text NOT NULL, raw_values jsonb, batched_at timestamp NOT NULL DEFAULT now());
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS source_epoch integer NOT NULL DEFAULT 1;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS bad_row_key text;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS issue_version text NOT NULL DEFAULT 'mirror-normalize-v1';
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS occurrence_count integer NOT NULL DEFAULT 1;
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS first_seen_at timestamp NOT NULL DEFAULT now();
            ALTER TABLE legacy_mirror.mirror_bad_rows ADD COLUMN IF NOT EXISTS last_seen_at timestamp NOT NULL DEFAULT now();
            CREATE UNIQUE INDEX IF NOT EXISTS ux_mirror_bad_rows_key
                ON legacy_mirror.mirror_bad_rows(bad_row_key) WHERE bad_row_key IS NOT NULL;
            """, pg);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task WriteBadRowsAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string table, List<BadRow> rows, CancellationToken ct)
    {
        foreach (var row in rows)
        {
            var key = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(
                $"{table}|1|{row.SourcePk ?? "#"}|{row.FailedColumn ?? "#"}|{row.Reason}|{BadRowIssueVersion}"))).ToLowerInvariant();
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO legacy_mirror.mirror_bad_rows
                    (source_table, source_pk, failed_column, reason, raw_values, source_epoch, bad_row_key, issue_version)
                VALUES ($1, $2, $3, $4, $5::jsonb, 1, $6, $7)
                ON CONFLICT (bad_row_key) WHERE bad_row_key IS NOT NULL DO UPDATE SET
                    occurrence_count = legacy_mirror.mirror_bad_rows.occurrence_count + 1,
                    last_seen_at = now()
                """, conn, tx);
            cmd.Parameters.AddWithValue(table);
            cmd.Parameters.AddWithValue((object?)row.SourcePk ?? DBNull.Value);
            cmd.Parameters.AddWithValue((object?)row.FailedColumn ?? DBNull.Value);
            cmd.Parameters.AddWithValue(row.Reason);
            cmd.Parameters.AddWithValue(row.RawValues);
            cmd.Parameters.AddWithValue(key);
            cmd.Parameters.AddWithValue(BadRowIssueVersion);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task<long?> QueryUpperBoundAsync(
        MySqlConnection mySql, string database, string table, string idColumn, CancellationToken ct)
    {
        await using var cmd = mySql.CreateCommand();
        cmd.CommandText = $"SELECT COALESCE(MAX({MirrorSync.MySqlIdent(idColumn)}), 0) FROM {MirrorSync.MySqlIdent(database)}.{MirrorSync.MySqlIdent(table)}";
        cmd.CommandTimeout = 120;
        try
        {
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        }
        catch (OverflowException)
        {
            return null;
        }
    }

    private static object? NormalizeValue(object? value) => value switch
    {
        MySqlDateTime mysqlDate when mysqlDate.IsValidDateTime => mysqlDate.GetDateTime(),
        MySqlDateTime => DateTime.MinValue,
        _ => TypeMap.Normalize(value),
    };

    private static Dictionary<string, string?> RawSnapshot(MySqlDataReader reader, List<MirrorColumn> columns)
    {
        var raw = new Dictionary<string, string?>(columns.Count);
        for (var i = 0; i < columns.Count; i++)
        {
            raw[columns[i].SourceName] = reader.IsDBNull(i) ? null : reader.GetValue(i)?.ToString();
        }

        return raw;
    }

    private static string Truncate(string message) => message.Length <= 500 ? message : message[..500];
}
