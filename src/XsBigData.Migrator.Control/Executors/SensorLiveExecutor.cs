using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using MySqlConnector;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.Control.Executors;

/// <summary>
/// S1-10 实时传感器读数:尝试私有 staging;PG 唯一约束 (sensor_id, recorded_at) 仲裁并发同键;
/// 未映射/坏值/越界进隔离;同键异值写冲突证据;缺分区时抛错并保留检查点。
/// </summary>
public sealed class SensorLiveExecutor(
    ControlDatabase database,
    ControlStore control,
    ControlOptions options,
    BatchCoordinator coordinator,
    WorkerLease lease,
    PartitionRequester partitionRequester)
{
    private const string ConversionVersion = "sensor-v1";
    private static readonly Regex NumericPattern = new(SensorValue.PgRegex, RegexOptions.Compiled);

    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest claimed, CancellationToken ct = default)
    {
        await using var mySql = await OpenSourceAsync(options, ct);
        return await ExecuteSegmentAsync(mySql, claimed, options.LegacySensorDatabase, options.LegacySensorTable,
            stepNo: 1, options.OverlapIds, limit: null, ct);
    }

    public async Task<ExecutorOutcome> ExecuteHistoryAsync(ClaimedRequest claimed, CancellationToken ct)
    {
        long? limit = null;
        if (claimed.Parameters.TryGetProperty("limit", out var raw))
        {
            if (raw.ValueKind != JsonValueKind.Number || !raw.TryGetInt64(out var value) || value < 0)
            {
                throw new ControlException(ControlErrors.Invalid, "历史导入额度需要非负整数");
            }

            limit = value;
        }

        var total = await coordinator.GetRequestCountsAsync(claimed.RequestId, ct);
        if (limit <= total.Inserted + total.Quarantined)
        {
            return ExecutorOutcome.Succeeded(total);
        }

        var front = SensorReadingPipeline.Front;
        var archive = SensorReadingPipeline.Archive;
        var segments = new[]
        {
            (Source: options.LegacyHistoryFrontDatabase, front.Table, front.StateKey, Name: "front", Step: 2),
            (Source: options.LegacySensorDatabase, archive.Table, archive.StateKey, Name: "copy2", Step: 3),
        };
        await using var mySql = await OpenSourceAsync(options, ct);
        await using var pg = await database.OpenAsync(ct);
        foreach (var segment in segments)
        {
            if (claimed.JobKey.StartsWith("$history/", StringComparison.Ordinal) && claimed.JobKey != segment.StateKey)
            {
                continue;
            }

            var key = segment.StateKey + "/default";
            var cursor = await control.GetCheckpointAsync(key, pg, ct);
            var context = claimed with { CheckpointKey = key, Segment = segment.Name, Checkpoint = cursor };
            var outcome = await ExecuteSegmentAsync(mySql, context, segment.Source, segment.Table, segment.Step,
                overlap: 0, limit - total.Inserted - total.Quarantined, ct);
            total = total.Add(outcome.Counts);
            if (outcome.Status == AttemptStatus.Canceled || limit <= total.Inserted + total.Quarantined)
            {
                return outcome with { Counts = total };
            }
        }

        return ExecutorOutcome.Succeeded(total);
    }

    internal static async Task<MySqlConnection> OpenSourceAsync(ControlOptions options, CancellationToken ct)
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
        var mySql = new MySqlConnection(source.ConnectionString);
        try
        {
            await mySql.OpenAsync(ct);
            return mySql;
        }
        catch
        {
            await mySql.DisposeAsync();
            throw;
        }
    }

    private async Task<ExecutorOutcome> ExecuteSegmentAsync(MySqlConnection mySql, ClaimedRequest claimed,
        string sourceDb, string sourceTable, int stepNo, long overlap, long? limit, CancellationToken ct)
    {
        var upperTime = UpperBound();
        var scan = await coordinator.GetScanProgressAsync(claimed, overlap, Math.Max(1, options.BatchSize),
            () => QueryUpperBoundAsync(mySql, sourceDb, sourceTable, ct), ct, stepNo);
        var upperId = scan.Upper;
        var committed = claimed.Checkpoint;
        var scanCursor = scan.Cursor;
        var seqNo = scan.CompletedPages;
        var pendingPageEnd = scan.PendingPageEnd;
        var total = BatchCounts.Empty;

        while (limit is null || total.Inserted + total.Quarantined < limit)
        {
            // 每个输入行最多消耗一个额度。重复行不占额度，继续从本页结尾读取。
            var pageSize = limit is null
                ? scan.PageSize : (int)Math.Min(scan.PageSize, limit.Value - total.Inserted - total.Quarantined);
            var page = new List<Reading>();
            await using (var cmd = mySql.CreateCommand())
            {
                cmd.CommandText = $"""
                    SELECT ID, Device_ID, Device_Code, ReportTime, ReportValue
                    FROM {MirrorSync.MySqlIdent(sourceDb)}.{MirrorSync.MySqlIdent(sourceTable)}
                    WHERE ID > @w AND ID <= @u ORDER BY ID LIMIT @n
                    """;
                cmd.Parameters.AddWithValue("@w", scanCursor);
                cmd.Parameters.AddWithValue("@u", pendingPageEnd ?? upperId);
                cmd.Parameters.AddWithValue("@n", pageSize);
                cmd.CommandTimeout = 300;
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    page.Add(new Reading(
                        reader.GetInt64(0),
                        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2),
                        reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                        reader.IsDBNull(4) ? null : reader.GetString(4)));
                }
            }

            if (pendingPageEnd is { } plannedEnd && (page.Count == 0 || page[^1].Id != plannedEnd))
            {
                throw new ControlException(ControlErrors.NeedsReconciliation, $"源页结束键与已登记批次不符: {plannedEnd}");
            }

            if (page.Count == 0)
            {
                break;
            }

            var pageMaxId = page[^1].Id;
            var map = await LoadDeviceMapAsync(page.Select(r => r.DeviceId).Distinct().ToList(), ct);
            var classified = Classify(page, map, upperTime, sourceDb, sourceTable);
            await EnsurePartitionsAsync(classified.Good.Select(g => g.Time), ct);

            seqNo++;
            var batchId = await coordinator.EnsurePlanAsync(
                claimed, stepNo, seqNo, scanCursor, pageMaxId, ConversionVersion, ct, checkpointBefore: committed);
            var result = await coordinator.ExecuteAsync(
                batchId, claimed, pageMaxId, upperId, null,
                (conn, tx, innerCt) => WriteBatchAsync(conn, tx, page.Count, classified, innerCt),
                ct);

            total = total.Add(result.Counts);
            scanCursor = pageMaxId;
            committed = result.CheckpointAfter;
            pendingPageEnd = null;

            if (await lease.IsCancelRequestedAsync(claimed.RequestId, ct))
            {
                return ExecutorOutcome.Canceled(total);
            }

            if (scanCursor >= upperId)
            {
                break;
            }
        }

        return ExecutorOutcome.Succeeded(total);
    }

    private sealed record Reading(long Id, long DeviceId, string? Code, DateTime? Time, string? Value);

    private sealed record GoodReading(int SensorId, long LegacyId, DateTime Time, double Value);

    private sealed record QuarantinedReading(
        long LegacyId, long DeviceId, string? Code, DateTime? Time, string? Value, string Reason);

    private sealed record Classification(
        List<GoodReading> Good,
        List<QuarantinedReading> Quarantined,
        string LegacyTable);

    private static Classification Classify(
        List<Reading> page, Dictionary<long, int> map, DateTime upperTime, string liveDb, string liveTable)
    {
        var good = new List<GoodReading>(page.Count);
        var bad = new List<QuarantinedReading>();
        var legacyTable = $"{liveDb}.{liveTable}";
        foreach (var row in page)
        {
            if (!map.TryGetValue(row.DeviceId, out var sensorId))
            {
                bad.Add(new QuarantinedReading(row.Id, row.DeviceId, row.Code, row.Time, row.Value, EtlSchema.ReasonUnmappedDevice));
                continue;
            }

            if (row.Value is null
                || !NumericPattern.IsMatch(row.Value)
                || !double.TryParse(row.Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
                || double.IsNaN(value) || double.IsInfinity(value))
            {
                bad.Add(new QuarantinedReading(row.Id, row.DeviceId, row.Code, row.Time, row.Value, EtlSchema.ReasonBadValue));
                continue;
            }

            if (row.Time is not { } time || time < QuarantineSql.MinDataTime || time >= upperTime)
            {
                bad.Add(new QuarantinedReading(row.Id, row.DeviceId, row.Code, row.Time, row.Value, EtlSchema.ReasonTimeOutOfRange));
                continue;
            }

            good.Add(new GoodReading(sensorId, row.Id, time, value));
        }

        return new Classification(good, bad, legacyTable);
    }

    private async Task<BatchCounts> WriteBatchAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, int scanned, Classification l, CancellationToken ct)
    {
        // 与重放保持同一加锁顺序：先锁隔离行，再写目标读数。
        long quarantinedNew = 0;
        foreach (var row in l.Quarantined)
        {
            await using var bad = new NpgsqlCommand("""
                INSERT INTO legacy_mirror.quarantine_readings
                    (legacy_table, legacy_id, device_id, device_code, report_time, report_value, reason)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (legacy_table, legacy_id) DO NOTHING
                """, conn, tx);
            bad.Parameters.AddWithValue(l.LegacyTable);
            bad.Parameters.AddWithValue(row.LegacyId);
            bad.Parameters.AddWithValue(row.DeviceId);
            bad.Parameters.AddWithValue((object?)row.Code ?? DBNull.Value);
            bad.Parameters.AddWithValue(NpgsqlDbType.Timestamp, (object?)row.Time ?? DBNull.Value);
            bad.Parameters.AddWithValue((object?)row.Value ?? DBNull.Value);
            bad.Parameters.AddWithValue(row.Reason);
            quarantinedNew += await bad.ExecuteNonQueryAsync(ct);
        }

        const string staging = "pg_temp.migrator_sensor_page";
        const string names = "legacy_id, sensor_id, recorded_at, value";
        if (l.Good.Count > 0)
        {
            await using (var stage = new NpgsqlCommand("""
                CREATE TEMP TABLE migrator_sensor_page (
                    legacy_id bigint PRIMARY KEY,
                    sensor_id integer NOT NULL,
                    recorded_at timestamp NOT NULL,
                    value double precision NOT NULL
                ) ON COMMIT DROP
                """, conn, tx))
            {
                await stage.ExecuteNonQueryAsync(ct);
            }

            await using (var writer = await conn.BeginBinaryImportAsync(
                             $"COPY {staging} ({names}) FROM STDIN (FORMAT BINARY)", ct))
            {
                foreach (var row in l.Good)
                {
                    await writer.StartRowAsync(ct);
                    await writer.WriteAsync(row.LegacyId, NpgsqlDbType.Bigint, ct);
                    await writer.WriteAsync(row.SensorId, NpgsqlDbType.Integer, ct);
                    await writer.WriteAsync(row.Time, NpgsqlDbType.Timestamp, ct);
                    await writer.WriteAsync(row.Value, NpgsqlDbType.Double, ct);
                }

                await writer.CompleteAsync(ct);
            }
        }

        long inserted = 0;
        if (l.Good.Count > 0)
        {
            await using var good = new NpgsqlCommand($"""
                INSERT INTO sensor_readings (sensor_id, recorded_at, value)
                SELECT DISTINCT ON (sensor_id, recorded_at) sensor_id, recorded_at, value
                FROM {staging}
                ORDER BY sensor_id, recorded_at, legacy_id
                ON CONFLICT (sensor_id, recorded_at) DO NOTHING
                """, conn, tx);
            inserted = await good.ExecuteNonQueryAsync(ct);

            // 同设备同时间但值不同:留下双方原始值与裁决依据(先提交者保留)
            await using (var evidence = new NpgsqlCommand($"""
                INSERT INTO legacy_mirror.sensor_conflict_evidence
                    (sensor_id, recorded_at, existing_value, incoming_value, source_table, legacy_id)
                SELECT s.sensor_id, s.recorded_at, r.value, s.value, $1, s.legacy_id
                FROM {staging} s
                JOIN sensor_readings r ON r.sensor_id = s.sensor_id AND r.recorded_at = s.recorded_at
                WHERE r.value IS DISTINCT FROM s.value
                ON CONFLICT (sensor_id, recorded_at, source_table, legacy_id) DO NOTHING
                """, conn, tx))
            {
                evidence.Parameters.AddWithValue(l.LegacyTable);
                await evidence.ExecuteNonQueryAsync(ct);
            }
        }

        var unchanged = scanned - inserted - quarantinedNew;
        return new BatchCounts(scanned, inserted, 0, Math.Max(0, unchanged), quarantinedNew);
    }

    private async Task<Dictionary<long, int>> LoadDeviceMapAsync(List<long> deviceIds, CancellationToken ct)
    {
        var map = new Dictionary<long, int>();
        if (deviceIds.Count == 0)
        {
            return map;
        }

        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT legacy_device_id, sensor_id FROM legacy_mirror.legacy_device_map WHERE legacy_device_id = ANY ($1)", conn);
        cmd.Parameters.AddWithValue(deviceIds.ToArray());
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            map[reader.GetInt64(0)] = reader.GetInt32(1);
        }

        return map;
    }

    internal async Task EnsurePartitionsAsync(IEnumerable<DateTime> times, CancellationToken ct)
    {
        var months = times.Select(t => new DateTime(t.Year, t.Month, 1)).Distinct().ToList();
        if (months.Count == 0)
        {
            return;
        }

        await using var conn = await database.OpenAsync(ct);
        var missing = new List<DateTime>();
        foreach (var month in months)
        {
            if (!await PartitionExistsAsync(conn, month, ct))
            {
                missing.Add(month);
            }
        }

        if (missing.Count > 0)
        {
            await using var recheck = await database.OpenAsync(ct);
            foreach (var month in missing)
            {
                await partitionRequester.TryEnsureAsync("sensor_readings", month, month, ct);
                if (!await PartitionExistsAsync(recheck, month, ct))
                {
                    throw new ControlException(ControlErrors.Unavailable,
                        $"missing-partition:sensor_readings_{month:yyyy_MM};保留检查点,等待主系统补建分区");
                }
            }
        }
    }

    private static async Task<bool> PartitionExistsAsync(
        NpgsqlConnection conn, DateTime month, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT FROM pg_inherits
                WHERE inhparent = to_regclass('public.sensor_readings')
                  AND inhrelid = to_regclass($1) AND NOT inhdetachpending
            )
            """, conn);
        cmd.Parameters.AddWithValue($"public.sensor_readings_{month:yyyy_MM}");
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private static async Task<long> QueryUpperBoundAsync(
        MySqlConnection mySql, string database, string table, CancellationToken ct)
    {
        await using var cmd = mySql.CreateCommand();
        cmd.CommandText = $"SELECT COALESCE(MAX(ID), 0) FROM {MirrorSync.MySqlIdent(database)}.{MirrorSync.MySqlIdent(table)}";
        cmd.CommandTimeout = 120;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static DateTime UpperBound()
    {
        var now = DateTime.UtcNow.AddHours(8);
        return new DateTime(now.Year, now.Month, 1).AddMonths(QuarantineSql.UpperBoundAheadMonths);
    }
}
