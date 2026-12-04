using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

public sealed class SensorMapExecutor(ControlOptions options, BatchCoordinator batches)
{
    private sealed record Device(long Id, string Code);

    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest request, CancellationToken ct)
    {
        var batchId = BatchCoordinator.PlanId(request.RequestId, 1, 1);
        if (await batches.TryGetCommittedAsync(batchId, ct) is { } committed)
        {
            return ExecutorOutcome.Succeeded(committed.Counts);
        }

        await using var source = await SensorLiveExecutor.OpenSourceAsync(options, ct);
        await using var select = source.CreateCommand();
        select.CommandText = $"""
            SELECT ID, Code FROM {MirrorSync.MySqlIdent(options.LegacySensorDatabase)}.yw_d_sensor_tbl
            WHERE Code IS NOT NULL AND Code <> '' ORDER BY ID
            """;
        var legacy = new List<Device>();
        await using (var row = await select.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                legacy.Add(new Device(row.GetInt64(0), row.GetString(1).Trim()));
            }
        }

        var next = checked(request.Checkpoint + 1);
        await batches.EnsurePlanAsync(request, 1, 1, request.Checkpoint, next, "sensor-map-v1", ct);
        var result = await batches.ExecuteAsync(batchId, request, next, null, null,
            (conn, tx, token) => ApplyAsync(conn, tx, legacy, token), ct);
        return ExecutorOutcome.Succeeded(result.Counts);
    }

    private static async Task<BatchCounts> ApplyAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        List<Device> legacy, CancellationToken ct)
    {
        var modern = new Dictionary<string, int?>(StringComparer.OrdinalIgnoreCase);
        await using (var read = new NpgsqlCommand("SELECT id, code FROM sensors", conn, tx))
        await using (var row = await read.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                var code = row.GetString(1).Trim();
                if (!modern.TryAdd(code, row.GetInt32(0)))
                {
                    modern[code] = null;
                }
            }
        }

        var matches = legacy.Where(device => device.Code.Length > 0 && modern.GetValueOrDefault(device.Code).HasValue).ToArray();
        var ids = matches.Select(device => device.Id).ToArray();
        var codes = matches.Select(device => device.Code).ToArray();
        var sensors = matches.Select(device => modern[device.Code]!.Value).ToArray();
        const string insertSql = """
            INSERT INTO legacy_mirror.legacy_device_map (legacy_device_id, legacy_code, sensor_id, source)
            SELECT m.id, m.code, m.sensor, 'auto' FROM unnest($1::bigint[], $2::text[], $3::integer[]) AS m(id, code, sensor)
            ORDER BY m.id ON CONFLICT (legacy_device_id) DO NOTHING
            """;
        const string updateSql = """
            UPDATE legacy_mirror.legacy_device_map d SET legacy_code = m.code, sensor_id = m.sensor,
                source = 'auto', mapped_at = now()
            FROM unnest($1::bigint[], $2::text[], $3::integer[]) AS m(id, code, sensor)
            WHERE d.legacy_device_id = m.id AND d.source <> 'manual'
              AND (d.legacy_code, d.sensor_id, d.source) IS DISTINCT FROM (m.code, m.sensor, 'auto')
            """;
        var inserted = await WriteAsync(insertSql);
        var updated = await WriteAsync(updateSql);
        return new BatchCounts(legacy.Count, inserted, updated, legacy.Count - inserted - updated, 0);

        async Task<int> WriteAsync(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql, conn, tx);
            cmd.Parameters.AddWithValue(ids);
            cmd.Parameters.AddWithValue(codes);
            cmd.Parameters.AddWithValue(sensors);
            return await cmd.ExecuteNonQueryAsync(ct);
        }
    }
}
