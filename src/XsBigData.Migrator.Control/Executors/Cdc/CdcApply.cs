using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors.Cdc;

internal static class CdcApply
{
    public static async Task<CdcCounts> ApplyAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        CdcTransaction source, CancellationToken ct)
    {
        long inserted = 0;
        long updated = 0;
        long deleted = 0;
        foreach (var change in source.Changes)
        {
            var columns = change.Table.Source.Columns;
            var relation = "legacy_mirror." + MirrorSync.Guard(change.Table.Source.Table);
            var names = columns.Select(column => MirrorSync.Guard(column.Name)).ToArray();
            var keys = change.Table.Source.PrimaryKey.Select(column => column.Name).ToHashSet(StringComparer.Ordinal);
            var predicates = string.Join(" AND ", names.Select((name, index) => keys.Contains(columns[index].Name)
                ? $"{name} = ${index + 1}" : $"{name} IS NOT DISTINCT FROM ${index + 1}"));
            var count = names.Length;
            var afterOffset = change.Before is null ? 0 : count;
            var afterPredicates = string.Join(" AND ", names.Select((name, index) => $"{name} IS NOT DISTINCT FROM ${afterOffset + index + 1}"));
            var sql = change.Before is null
                ? $"INSERT INTO {relation} ({string.Join(", ", names)}) VALUES ({string.Join(", ", Enumerable.Range(1, count).Select(i => $"${i}"))}) RETURNING {afterPredicates}"
                : change.After is null
                    ? $"DELETE FROM {relation} WHERE {predicates} RETURNING true"
                    : $"UPDATE {relation} SET {string.Join(", ", names.Select((name, index) => $"{name} = ${count + index + 1}"))} WHERE {predicates} RETURNING {afterPredicates}";
            await using var cmd = new NpgsqlCommand(sql, conn, tx) { CommandTimeout = 120 };
            Bind(cmd, columns, change.Before);
            Bind(cmd, columns, change.After);
            try
            {
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                if (!await reader.ReadAsync(ct) || !reader.GetBoolean(0) || await reader.ReadAsync(ct))
                {
                    throw new CdcPauseException($"目标前后镜像与源事务不符：{change.Table.Source.Table}");
                }
            }
            catch (PostgresException ex) when (ex.SqlState.StartsWith("23", StringComparison.Ordinal))
            {
                throw new CdcPauseException($"目标约束拒绝源事务：{change.Table.Source.Table}（{ex.SqlState}）");
            }

            if (change.Before is null)
            {
                inserted++;
            }
            else if (change.After is null)
            {
                deleted++;
            }
            else
            {
                updated++;
            }
        }

        return new CdcCounts(inserted, updated, deleted);
    }

    private static void Bind(NpgsqlCommand cmd, IReadOnlyList<MirrorColumn> columns, object?[]? values)
    {
        if (values is null)
        {
            return;
        }

        for (var i = 0; i < columns.Count; i++)
        {
            cmd.Parameters.AddWithValue(MirrorSync.CopyType(columns[i].PgType), values[i] ?? DBNull.Value);
        }
    }
}
