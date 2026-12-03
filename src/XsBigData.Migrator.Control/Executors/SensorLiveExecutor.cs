using System.Globalization;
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
    ControlOptions options,
    BatchCoordinator coordinator,
    WorkerLease lease,
    PartitionRequester partitionRequester)
{
    private const string ConversionVersion = "sensor-v1";
    private static readonly Regex NumericPattern = new(SensorValue.PgRegex, RegexOptions.Compiled);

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
        await using var mySql = new MySqlConnection(source.ConnectionString);
        await mySql.OpenAsync(ct);

        var liveDb = options.LegacySensorDatabase;
        var liveTable = options.LegacySensorTable;
        var upperTime = UpperBound();
        await using (var pg = await database.OpenAsync(ct))
        {
            await EnsureInfrastructureAsync(pg, ct);
        }

        var upperId = await QueryUpperBoundAsync(mySql, liveDb, liveTable, ct);
        var staging = await EnsureStagingAsync(claimed.AttemptId, ct);
        var committed = claimed.Checkpoint;
        var scanCursor = Math.Max(0, committed - options.OverlapIds);
        var seqNo = 0;
        var total = BatchCounts.Empty;

        while (true)
        {
            var page = new List<Reading>();
            await using (var cmd = mySql.CreateCommand())
            {
                cmd.CommandText = $"""
                    SELECT ID, Device_ID, Device_Code, ReportTime, ReportValue
                    FROM {MirrorSync.MySqlIdent(liveDb)}.{MirrorSync.MySqlIdent(liveTable)}
                    WHERE ID > @w AND ID <= @u ORDER BY ID LIMIT @n
                    """;
                cmd.Parameters.AddWithValue("@w", scanCursor);
                cmd.Parameters.AddWithValue("@u", upperId);
                cmd.Parameters.AddWithValue("@n", options.BatchSize);
                cmd.CommandTimeout = 300;
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    page.Add(new Reading(
                        reader.GetInt64(0),
                        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2),
                        reader.GetDateTime(3),
                        reader.IsDBNull(4) ? null : reader.GetString(4)));
                }
            }

            if (page.Count == 0)
            {
                break;
            }

            var pageMaxId = page[^1].Id;
            var map = await LoadDeviceMapAsync(page.Select(r => r.DeviceId).Distinct().ToList(), ct);
            var classified = Classify(page, map, upperTime, liveDb, liveTable);
            await EnsurePartitionsAsync(classified.Good.Select(g => g.Time), ct);

            seqNo++;
            var batchId = await coordinator.EnsurePlanAsync(
                claimed, 1, seqNo, scanCursor, pageMaxId, ConversionVersion, ct);
            var result = await coordinator.ExecuteAsync(
                batchId, claimed, pageMaxId, pageMaxId, null,
                (conn, tx, innerCt) => WriteBatchAsync(conn, tx, staging, page.Count, classified, innerCt),
                ct);

            total = total.Add(result.Counts);
            scanCursor = pageMaxId;

            if (await lease.IsCancelRequestedAsync(claimed.RequestId, ct))
            {
                return ExecutorOutcome.Canceled(total);
            }

            if (page.Count < options.BatchSize || scanCursor >= upperId)
            {
                break;
            }
        }

        return ExecutorOutcome.Succeeded(total);
    }

    private sealed record Reading(long Id, long DeviceId, string? Code, DateTime Time, string? Value);

    private sealed record GoodReading(int SensorId, long LegacyId, DateTime Time, double Value);

    private sealed record QuarantinedReading(
        long LegacyId, long DeviceId, string? Code, DateTime Time, string? Value, string Reason);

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

            if (row.Time < QuarantineSql.MinDataTime || row.Time >= upperTime)
            {
                bad.Add(new QuarantinedReading(row.Id, row.DeviceId, row.Code, row.Time, row.Value, EtlSchema.ReasonTimeOutOfRange));
                continue;
            }

            good.Add(new GoodReading(sensorId, row.Id, row.Time, value));
        }

        return new Classification(good, bad, legacyTable);
    }

    private async Task<BatchCounts> WriteBatchAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string staging, int scanned, Classification l, CancellationToken ct)
    {
        const string names = "legacy_id, sensor_id, recorded_at, value";
        if (l.Good.Count > 0)
        {
            await using (var clear = new NpgsqlCommand($"TRUNCATE {staging}", conn, tx))
            {
                await clear.ExecuteNonQueryAsync(ct);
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

            // 同设备同时间但值不同:留下双方原始值与裁决依据(先提交者保留)
            await using (var evidence = new NpgsqlCommand($"""
                INSERT INTO legacy_mirror.sensor_conflict_evidence
                    (sensor_id, recorded_at, existing_value, incoming_value, source_table, legacy_id)
                SELECT s.sensor_id, s.recorded_at, r.value, s.value, $1, s.legacy_id
                FROM {staging} s
                JOIN sensor_readings r ON r.sensor_id = s.sensor_id AND r.recorded_at = s.recorded_at
                WHERE r.value IS DISTINCT FROM s.value
                ON CONFLICT (sensor_id, recorded_at, legacy_id) DO NOTHING
                """, conn, tx))
            {
                evidence.Parameters.AddWithValue(l.LegacyTable);
                await evidence.ExecuteNonQueryAsync(ct);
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
        }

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
            bad.Parameters.AddWithValue(row.Time);
            bad.Parameters.AddWithValue((object?)row.Value ?? DBNull.Value);
            bad.Parameters.AddWithValue(row.Reason);
            quarantinedNew += await bad.ExecuteNonQueryAsync(ct);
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

    private async Task EnsurePartitionsAsync(IEnumerable<DateTime> times, CancellationToken ct)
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
            await partitionRequester.TryEnsureAsync("sensor_readings", missing.Min(), missing.Max(), ct);
            await using var recheck = await database.OpenAsync(ct);
            foreach (var month in missing)
            {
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
        await using var cmd = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", conn);
        cmd.Parameters.AddWithValue($"public.sensor_readings_{month:yyyy_MM}");
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private async Task EnsureInfrastructureAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;
            CREATE TABLE IF NOT EXISTS legacy_mirror.legacy_device_map (
                legacy_device_id bigint PRIMARY KEY,
                legacy_code      text,
                sensor_id        integer NOT NULL,
                source           text NOT NULL DEFAULT 'auto',
                mapped_at        timestamp NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS legacy_mirror.sensor_conflict_evidence (
                id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                sensor_id      integer NOT NULL,
                recorded_at    timestamp NOT NULL,
                existing_value double precision,
                incoming_value double precision,
                source_table   text NOT NULL,
                legacy_id      bigint NOT NULL,
                observed_at    timestamptz NOT NULL DEFAULT now(),
                UNIQUE (sensor_id, recorded_at, legacy_id)
            );
            """, pg);
        await cmd.ExecuteNonQueryAsync(ct);

        await new SensorReadingPipeline(
                Microsoft.Extensions.Options.Options.Create(
                    new MigratorOptions { BatchSize = options.BatchSize, CreateAheadMonths = 3 }),
                Microsoft.Extensions.Logging.Abstractions.NullLogger<SensorReadingPipeline>.Instance)
            .EnsureInfrastructureAsync(pg, ct);
    }

    private async Task<string> EnsureStagingAsync(Guid attemptId, CancellationToken ct)
    {
        var name = "staging." + MirrorSync.Guard("s_" + attemptId.ToString("N"));
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"""
            CREATE SCHEMA IF NOT EXISTS staging;
            CREATE TABLE IF NOT EXISTS {name} (
                legacy_id bigint PRIMARY KEY,
                sensor_id integer NOT NULL,
                recorded_at timestamp without time zone NOT NULL,
                value double precision
            );
            """, conn);
        await cmd.ExecuteNonQueryAsync(ct);
        return name;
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
