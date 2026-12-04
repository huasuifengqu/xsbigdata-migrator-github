using System.Data;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

internal sealed partial class CensusInput(ControlDatabase database, ControlOptions options, WorkerLease lease)
{
    public async Task<Guid?> FreezeAsync(ClaimedRequest request, string mappingVersion, CancellationToken ct)
    {
        await using var pg = await database.OpenAsync(ct);
        await using (var read = new NpgsqlCommand("""
            SELECT generation_id, source_epoch, mapping_version FROM control.census_input WHERE request_id = $1
            """, pg))
        {
            read.Parameters.AddWithValue(request.RequestId);
            await using var row = await read.ExecuteReaderAsync(ct);
            if (await row.ReadAsync(ct))
            {
                if (row.GetInt32(1) != request.SourceEpoch || row.GetString(2) != mappingVersion)
                {
                    throw new ControlException(ControlErrors.NeedsReconciliation, "普查冻结输入的源世代或映射版本已变化");
                }

                return row.GetGuid(0);
            }
        }

        await using var mysql = await SensorLiveExecutor.OpenSourceAsync(options, ct);
        var sourceDatabase = string.IsNullOrEmpty(mysql.Database) ? options.LegacySensorDatabase : mysql.Database;
        await using var sourceTx = await mysql.BeginTransactionAsync(IsolationLevel.RepeatableRead, isReadOnly: true, ct);
        var sources = new List<MirrorSnapshotSource>();
        foreach (var table in CensusImporter.SourceTables)
        {
            var source = await MirrorSnapshotSource.ReadAsync(mysql, sourceTx, sourceDatabase, table, ct);
            sources.Add(source with { StageSuffix = $"_census{sources.Count}" });
        }

        await using var tx = await pg.BeginTransactionAsync(ct);
        var generation = Guid.NewGuid();
        await using (var insert = new NpgsqlCommand("""
            INSERT INTO control.census_input (request_id, generation_id, source_epoch, source_database, mapping_version)
            VALUES ($1, $2, $3, $4, $5)
            """, pg, tx))
        {
            insert.Parameters.AddWithValue(request.RequestId);
            insert.Parameters.AddWithValue(generation);
            insert.Parameters.AddWithValue(request.SourceEpoch);
            insert.Parameters.AddWithValue(sourceDatabase);
            insert.Parameters.AddWithValue(mappingVersion);
            await insert.ExecuteNonQueryAsync(ct);
        }

        foreach (var source in sources)
        {
            var loaded = await source.LoadAsync(mysql, sourceTx, pg, null, Math.Clamp(options.BatchSize, 1, 5_000),
                () => lease.IsCancelRequestedAsync(request.RequestId, ct), ct);
            if (loaded.Canceled || await lease.IsCancelRequestedAsync(request.RequestId, ct))
            {
                return null;
            }

            if (loaded.Bad > 0)
            {
                throw new ControlException(ControlErrors.NeedsReconciliation,
                    $"普查源表 {source.Table} 有 {loaded.Bad} 行无法无损转换，源快照未发布");
            }

            await SaveTableAsync(pg, tx, request.RequestId, source, loaded.Valid, ct);
        }

        await sourceTx.CommitAsync(ct);
        await using (var check = new NpgsqlCommand("""
            SELECT true FROM control.attempt a JOIN control.request r ON r.request_id = a.request_id
            WHERE a.attempt_id = $1 AND r.request_id = $2 AND a.status = 'running'
              AND r.status = 'running' AND a.lease_until > clock_timestamp()
            FOR UPDATE OF a, r
            """, pg, tx))
        {
            check.Parameters.AddWithValue(request.AttemptId);
            check.Parameters.AddWithValue(request.RequestId);
            if (await check.ExecuteScalarAsync(ct) is not true)
            {
                if (await lease.IsCancelRequestedAsync(request.RequestId, ct))
                {
                    return null;
                }

                throw new ControlException(ControlErrors.LeaseLost, "普查快照冻结前作业已失去租约");
            }
        }

        await tx.CommitAsync(ct);
        return generation;
    }

    private static async Task SaveTableAsync(NpgsqlConnection pg, NpgsqlTransaction tx, Guid request,
        MirrorSnapshotSource source, long expected, CancellationToken ct)
    {
        await using (var data = new NpgsqlCommand($"""
            INSERT INTO control.census_input_row (request_id, source_table, ordinal, payload)
            SELECT $1, $2, row_number() OVER (ORDER BY to_jsonb(s)::text COLLATE "C"), to_jsonb(s)
            FROM {source.RowsTable} s
            """, pg, tx) { CommandTimeout = 300 })
        {
            BindTable(data, request, source.Table);
            await data.ExecuteNonQueryAsync(ct);
        }

        var (count, digest) = await InputDigestAsync(pg, tx, request, source.Table, ct);
        if (count != expected)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"普查源表 {source.Table} 的冻结行数不符");
        }

        await using var manifest = new NpgsqlCommand("""
            INSERT INTO control.census_input_table (request_id, source_table, source_signature, columns, row_count, input_digest)
            VALUES ($1, $2, $3, $4, $5, $6)
            """, pg, tx);
        BindTable(manifest, request, source.Table);
        manifest.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(source.Signature, ControlContract.Json));
        manifest.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(source.Columns, ControlContract.Json));
        manifest.Parameters.AddWithValue(count);
        manifest.Parameters.AddWithValue(digest);
        await manifest.ExecuteNonQueryAsync(ct);

        await using var remove = new NpgsqlCommand($"DROP TABLE {source.RowsTable}, {source.BadTable}", pg, tx);
        await remove.ExecuteNonQueryAsync(ct);
    }

    public static async Task RestoreAsync(NpgsqlConnection pg, NpgsqlTransaction tx, Guid request, CancellationToken ct)
    {
        var tables = new Dictionary<string, (MirrorColumn[] Columns, long Rows, string Digest)>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand("""
            SELECT source_table, columns::text, row_count, input_digest FROM control.census_input_table WHERE request_id = $1
            """, pg, tx))
        {
            read.Parameters.AddWithValue(request);
            await using var row = await read.ExecuteReaderAsync(ct);
            while (await row.ReadAsync(ct))
            {
                tables.Add(row.GetString(0), (JsonSerializer.Deserialize<MirrorColumn[]>(row.GetString(1), ControlContract.Json)!,
                    row.GetInt64(2), row.GetString(3)));
            }
        }

        if (!tables.Keys.ToHashSet(StringComparer.Ordinal).SetEquals(CensusImporter.SourceTables))
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, "普查冻结输入缺少完整源表清单");
        }

        foreach (var (table, manifest) in tables)
        {
            var (count, digest) = await InputDigestAsync(pg, tx, request, table, ct);
            if (manifest.Rows != count || manifest.Digest != digest)
            {
                throw new ControlException(ControlErrors.NeedsReconciliation, $"普查恢复时发现 {table} 冻结快照摘要不一致");
            }

            var target = "pg_temp." + MirrorSync.Guard(table);
            var definitions = string.Join(", ", manifest.Columns.Select(column => $"{MirrorSync.Guard(column.Name)} {SqlType(column.PgType)}"));
            await using var create = new NpgsqlCommand($"CREATE TEMP TABLE {target} ({definitions}) ON COMMIT DROP", pg, tx);
            await create.ExecuteNonQueryAsync(ct);
            await using var restore = new NpgsqlCommand($"""
                INSERT INTO {target}
                SELECT (jsonb_populate_record(NULL::{target}, payload)).*
                FROM control.census_input_row WHERE request_id = $1 AND source_table = $2
                """, pg, tx) { CommandTimeout = 300 };
            BindTable(restore, request, table);
            await restore.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task<(long Count, string Digest)> InputDigestAsync(NpgsqlConnection pg, NpgsqlTransaction tx,
        Guid request, string table, CancellationToken ct)
    {
        await using var select = new NpgsqlCommand("""
            SELECT payload::text FROM control.census_input_row
            WHERE request_id = $1 AND source_table = $2 ORDER BY ordinal
            """, pg, tx) { CommandTimeout = 300 };
        BindTable(select, request, table);
        await using var row = await select.ExecuteReaderAsync(ct);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var count = 0L;
        while (await row.ReadAsync(ct))
        {
            hash.AppendData(Encoding.UTF8.GetBytes(row.GetString(0)));
            hash.AppendData("\n"u8);
            count++;
        }

        return (count, Convert.ToHexStringLower(hash.GetHashAndReset()));
    }

    private static void BindTable(NpgsqlCommand command, Guid request, string table)
    {
        command.Parameters.AddWithValue(request);
        command.Parameters.AddWithValue(table);
    }

    private static string SqlType(string type)
    {
        if (type is "boolean" or "smallint" or "integer" or "bigint" or "real" or "double precision"
            or "date" or "timestamp without time zone" or "time without time zone" or "text" or "bytea" or "jsonb"
            || SizedType().IsMatch(type))
        {
            return type;
        }

        throw new ControlException(ControlErrors.NeedsReconciliation, "普查冻结输入含未识别的列类型");
    }

    [GeneratedRegex(@"^(varchar\([0-9]+\)|numeric\([0-9]+(,[0-9]+)?\))$", RegexOptions.CultureInvariant)]
    private static partial Regex SizedType();
}
