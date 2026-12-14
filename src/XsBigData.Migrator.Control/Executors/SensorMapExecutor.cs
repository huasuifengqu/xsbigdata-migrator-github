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
        await batches.EnsurePlanAsync(request, 1, 1, request.Checkpoint, next, "sensor-map-v2", ct);
        var result = await batches.ExecuteAsync(batchId, request, next, null, null,
            (conn, tx, token) => ApplyAsync(conn, tx, legacy, token), ct);
        return ExecutorOutcome.Succeeded(result.Counts);
    }

    private static async Task<BatchCounts> ApplyAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        List<Device> legacy, CancellationToken ct)
    {
        var byLegacyId = new Dictionary<long, int>();
        var byCode = new Dictionary<string, int?>(StringComparer.OrdinalIgnoreCase);
        await using (var read = new NpgsqlCommand("SELECT id, code, legacy_id FROM sensors", conn, tx))
        await using (var row = await read.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                var code = row.GetString(1).Trim();
                var sensorId = row.GetInt32(0);
                if (!row.IsDBNull(2))
                {
                    byLegacyId.Add(row.GetInt64(2), sensorId);
                }

                // 已绑定老 ID 的测点不能再按编码借给另一台设备。
                if (!byCode.TryAdd(code, row.IsDBNull(2) ? sensorId : null))
                {
                    byCode[code] = null;
                }
            }
        }

        var matches = new List<(Device Device, int SensorId)>();
        foreach (var device in legacy)
        {
            if (byLegacyId.TryGetValue(device.Id, out var linked))
            {
                matches.Add((device, linked));
            }
            else if (device.Code.Length > 0 && byCode.GetValueOrDefault(device.Code) is int fallback)
            {
                matches.Add((device, fallback));
            }
        }

        var ids = matches.Select(m => m.Device.Id).ToArray();
        var codes = matches.Select(m => m.Device.Code).ToArray();
        var sensors = matches.Select(m => m.SensorId).ToArray();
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
        // 旧版可能把已删除的同码设备绑到了在用测点。只撤销本轮已核实归属冲突的自动映射。
        await using var unlink = new NpgsqlCommand("""
            DELETE FROM legacy_mirror.legacy_device_map d USING sensors s
            WHERE d.source = 'auto' AND d.legacy_device_id = ANY($1)
              AND d.sensor_id = s.id AND s.legacy_id <> d.legacy_device_id
            """, conn, tx);
        unlink.Parameters.AddWithValue(legacy.Select(d => d.Id).ToArray());
        updated += await unlink.ExecuteNonQueryAsync(ct);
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
