using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

internal sealed class MirrorSnapshotPublisher(MirrorSnapshotSource source, MirrorSnapshotRange? range)
{
    private readonly string target = "legacy_mirror." + MirrorSync.Guard(source.Table);
    private readonly string[] columns = source.Columns.Select(column => MirrorSync.Guard(column.Name)).ToArray();
    private readonly string[] keys = source.PrimaryKey.Select(column => MirrorSync.Guard(column.Name)).ToArray();
    private string RowsTable => source.RowsTable;
    private string BadTable => source.BadTable;
    internal sealed record CdcBaselineResult(string Table, BatchCounts Counts, long Deleted, string Digest);

    internal const int SegmentSize = 100_000;
    private static readonly Segment Empty = new(0, Convert.ToHexStringLower(SHA256.HashData([])));

    public sealed record Segment(long Rows, string Digest);
    public sealed record Digest(Dictionary<string, Segment> Segments, string Value);
    private sealed record SegmentComparison(string Key, Segment Source, Segment Before, Segment After);

    public async Task FreezeSourceAsync(NpgsqlConnection conn, ClaimedRequest claimed, CancellationToken ct)
    {
        await using (var freeze = new NpgsqlCommand("""
            INSERT INTO control.mirror_snapshot_input
                (request_id, source_epoch, source_database, source_table, source_signature)
            SELECT r.request_id, $3, $4, $5, $6
            FROM control.request r JOIN control.attempt a ON a.request_id = r.request_id
            WHERE r.request_id = $1 AND a.attempt_id = $2 AND r.status = 'running'
                AND a.status = 'running' AND a.lease_until > clock_timestamp()
            ON CONFLICT (request_id) DO NOTHING
            """, conn))
        {
            freeze.Parameters.AddWithValue(claimed.RequestId);
            freeze.Parameters.AddWithValue(claimed.AttemptId);
            freeze.Parameters.AddWithValue(claimed.SourceEpoch);
            freeze.Parameters.AddWithValue(source.Database);
            freeze.Parameters.AddWithValue(source.Table);
            freeze.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(source.Signature, ControlContract.Json));
            await freeze.ExecuteNonQueryAsync(ct);
        }

        await using var read = new NpgsqlCommand("""
            SELECT source_epoch, source_database, source_table, source_signature::text
            FROM control.mirror_snapshot_input WHERE request_id = $1
            """, conn);
        read.Parameters.AddWithValue(claimed.RequestId);
        await using var row = await read.ExecuteReaderAsync(ct);
        if (!await row.ReadAsync(ct))
        {
            throw new ControlException(ControlErrors.LeaseLost, "领取资格已变更，无法登记快照来源");
        }

        if (row.GetInt32(0) != claimed.SourceEpoch || row.GetString(1) != source.Database || row.GetString(2) != source.Table
            || !JsonSerializer.Deserialize<MirrorSourceSignature>(row.GetString(3), ControlContract.Json)!.Matches(source.Signature))
        {
            throw new ControlException(ControlErrors.NeedsReconciliation,
                "待恢复请求的源签名已变化；请核对结构、发布新源世代并重新提交");
        }
    }

    public async Task ValidateLineageAsync(NpgsqlConnection conn, NpgsqlTransaction? tx,
        ClaimedRequest claimed, uint? targetOid, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT s.source_epoch, s.source_database, s.source_table, s.source_signature::text, s.target_oid
            FROM control.mirror_snapshot s JOIN control.request r ON r.job_id = s.job_id
            WHERE r.request_id = $1
            ORDER BY s.published_at DESC, s.batch_id DESC LIMIT 1
            """, conn, tx);
        cmd.Parameters.AddWithValue(claimed.RequestId);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        if (!await row.ReadAsync(ct))
        {
            return;
        }

        var previousEpoch = row.GetInt32(0);
        var previous = JsonSerializer.Deserialize<MirrorSourceSignature>(row.GetString(3), ControlContract.Json)!;
        if (previousEpoch > claimed.SourceEpoch
            || (previousEpoch == claimed.SourceEpoch && (row.GetString(1) != source.Database || row.GetString(2) != source.Table
                || !previous.Matches(source.Signature) || (targetOid is { } oid && oid != row.GetFieldValue<uint>(4)))))
        {
            throw new ControlException(ControlErrors.NeedsReconciliation,
                $"源签名、目标对象或世代已变化：{source.Database}.{source.Table}，请核对结构并发布新源世代");
        }

        if (range is not null && previousEpoch != claimed.SourceEpoch)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, "新源世代需先建立全量基线，再进行分段补读");
        }
    }

    public Task<Digest> DigestSourceAsync(NpgsqlConnection conn, CancellationToken ct) =>
        ReadDigestAsync(conn, null, RowsTable, ct);

    public async Task<BatchCounts> PublishAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest claimed,
        Guid batchId, long valid, long quarantined, Digest sourceDigest, CancellationToken ct)
    {
        await ExecuteAsync(conn, tx, "SET LOCAL lock_timeout = '5s'", ct);
        var targetOid = await EnsureTargetAsync(conn, tx, ct);
        await ValidateLineageAsync(conn, tx, claimed, targetOid, ct);
        var dependencies = await ReadDependenciesAsync(conn, tx, targetOid, ct);
        var before = await ReadDigestAsync(conn, tx, target, ct);
        var changedSegments = sourceDigest.Segments
            .Where(pair => pair.Value != before.Segments.GetValueOrDefault(pair.Key, Empty))
            .Select(pair => pair.Key).ToArray();

        var (inserted, updated, deleted) = before.Value == sourceDigest.Value
            ? (0L, 0L, 0L)
            : range is not null
                ? (await InsertMissingAsync(conn, tx, changedSegments, ct), 0L, 0L)
                : keys.Length == 0
                    ? await ReplaceMultisetAsync(conn, tx, ct)
                    : await MergeKeyedAsync(conn, tx, ct);

        var after = inserted + updated + deleted == 0 ? before : await ReadDigestAsync(conn, tx, target, ct);
        if (range is null && sourceDigest.Value != after.Value)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"发布后摘要与源快照不一致：{source.Table}");
        }

        var segments = sourceDigest.Segments.Keys.Union(before.Segments.Keys).Union(after.Segments.Keys).ToArray();
        var comparison = segments.Order(StringComparer.Ordinal).Select(key => new SegmentComparison(key,
            sourceDigest.Segments.GetValueOrDefault(key, Empty), before.Segments.GetValueOrDefault(key, Empty),
            after.Segments.GetValueOrDefault(key, Empty)));
        await RecordPublicationAsync(conn, tx, claimed, batchId, targetOid, dependencies, deleted, comparison, ct);
        await PublishBadRowsAsync(conn, tx, claimed, batchId, ct);
        return new BatchCounts(valid + quarantined, inserted, updated, valid - inserted - updated, quarantined);
    }

    public async Task<CdcBaselineResult> PublishCdcBaselineAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        ClaimedRequest claimed, Guid batchId, long valid, long quarantined, Digest digest, CancellationToken ct)
    {
        _ = await EnsureTargetAsync(conn, tx, ct);
        var before = await ReadDigestAsync(conn, tx, target, ct);
        var (inserted, updated, deleted) = before.Value == digest.Value ? (0L, 0L, 0L)
            : keys.Length == 0 ? await ReplaceMultisetAsync(conn, tx, ct) : await MergeKeyedAsync(conn, tx, ct);
        if (inserted + updated + deleted > 0 && (await ReadDigestAsync(conn, tx, target, ct)).Value != digest.Value)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, $"CDC 基线发布后摘要不一致：{source.Table}");
        }

        if (quarantined > 0)
        {
            await PublishBadRowsAsync(conn, tx, claimed, batchId, ct, cdcBaseline: true);
        }

        return new CdcBaselineResult(source.Table,
            new BatchCounts(valid + quarantined, inserted, updated, valid - inserted - updated, quarantined), deleted, digest.Value);
    }

    private async Task<uint> EnsureTargetAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var oid = await TargetOidAsync(conn, tx, ct);
        if (oid is null)
        {
            if (range is not null)
            {
                throw new ControlException(ControlErrors.NotFound, $"尚未建立目标镜像：{source.Table}");
            }

            var defs = string.Join(", ", source.Columns.Select(column => $"{MirrorSync.Guard(column.Name)} {column.PgType}"));
            var pk = keys.Length == 0 ? "" : $", PRIMARY KEY ({string.Join(", ", keys)})";
            await ExecuteAsync(conn, tx, $"CREATE TABLE {target} ({defs}{pk})", ct);
        }

        // 与普通 SELECT 兼容，避免并行写入或 DDL 混入本次摘要和发布。
        await ExecuteAsync(conn, tx, $"LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE", ct);
        var lockedOid = await TargetOidAsync(conn, tx, ct)
            ?? throw new ControlException(ControlErrors.NotFound, $"目标表已不可用：{source.Table}");

        await using var validate = new NpgsqlCommand("""
            SELECT c.relkind = 'r' AND NOT c.relispartition AND NOT c.relrowsecurity
                AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhparent = c.oid OR h.inhrelid = c.oid)
                AND NOT EXISTS (
                    SELECT 1 FROM pg_attribute s
                    LEFT JOIN pg_attribute t ON t.attrelid = c.oid AND t.attname = s.attname
                        AND t.attnum > 0 AND NOT t.attisdropped
                    WHERE s.attrelid = to_regclass($3)
                        AND s.attnum > 0 AND NOT s.attisdropped
                        AND (t.atttypid IS DISTINCT FROM s.atttypid OR t.atttypmod IS DISTINCT FROM s.atttypmod
                             OR t.attgenerated <> '')
                )
                AND (cardinality($2::text[]) = 0 OR EXISTS (
                    SELECT 1 FROM pg_index i
                    WHERE i.indrelid = c.oid AND i.indisunique AND i.indisvalid AND i.indpred IS NULL
                        AND i.indexprs IS NULL AND i.indnkeyatts = cardinality($2::text[])
                        AND (SELECT array_agg(a.attname::text ORDER BY k.ordinality)
                             FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ordinality)
                             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                             WHERE k.ordinality <= i.indnkeyatts) = $2::text[]
                ))
            FROM pg_class c WHERE c.oid = $1
            """, conn, tx);
        validate.Parameters.AddWithValue(NpgsqlDbType.Oid, lockedOid);
        validate.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, source.PrimaryKey.Select(column => column.Name).ToArray());
        validate.Parameters.AddWithValue(RowsTable);
        if (await validate.ExecuteScalarAsync(ct) is not true)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation,
                $"目标表 {source.Table} 的列、键或对象类型与当前发布不兼容；请先核对结构");
        }

        return lockedOid;
    }

    private async Task<uint?> TargetOidAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT to_regclass($1)::oid", conn, tx);
        cmd.Parameters.AddWithValue(target);
        return await cmd.ExecuteScalarAsync(ct) is uint oid ? oid : null;
    }

    private static async Task<string> ReadDependenciesAsync(NpgsqlConnection conn, NpgsqlTransaction tx, uint oid, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT jsonb_build_object(
                'strategy', 'in-place',
                'owner', pg_get_userbyid(c.relowner),
                'acl', to_jsonb(COALESCE(c.relacl, acldefault('r', c.relowner))),
                'columnAcl', COALESCE((SELECT jsonb_object_agg(a.attname, a.attacl)
                    FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attacl IS NOT NULL), '{}'::jsonb),
                'views', COALESCE((SELECT jsonb_agg(v ORDER BY v) FROM (
                    SELECT DISTINCT format('%I.%I', n.nspname, cv.relname) AS v
                    FROM pg_depend d JOIN pg_rewrite r ON d.objid = r.oid
                    JOIN pg_class cv ON cv.oid = r.ev_class
                    JOIN pg_namespace n ON n.oid = cv.relnamespace
                    WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass
                      AND d.refobjid = c.oid AND cv.oid <> c.oid AND cv.relkind IN ('v', 'm')
                ) views), '[]'::jsonb),
                'foreignKeys', COALESCE((SELECT jsonb_agg(jsonb_build_object('name', k.conname,
                    'table', k.conrelid::regclass::text, 'definition', pg_get_constraintdef(k.oid))
                    ORDER BY k.oid) FROM pg_constraint k WHERE k.contype = 'f'
                      AND (k.conrelid = c.oid OR k.confrelid = c.oid)), '[]'::jsonb),
                'indexes', COALESCE((SELECT jsonb_agg(pg_get_indexdef(i.indexrelid) ORDER BY i.indexrelid)
                    FROM pg_index i WHERE i.indrelid = c.oid), '[]'::jsonb)
            )::text FROM pg_class c WHERE c.oid = $1
            """, conn, tx);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Oid, oid);
        return (string)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private async Task<Digest> ReadDigestAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, string table, CancellationToken ct)
    {
        var where = table == target && range is not null ? $" WHERE {keys[0]} BETWEEN $1 AND $2" : "";
        var names = string.Join(", ", source.Columns.Select(column =>
        {
            var name = MirrorSync.Guard(column.Name);
            return column.PgType == "jsonb" ? $"control.mirror_canonical_jsonb({name}) AS {name}" : name;
        }));
        var segment = SegmentSql("r");
        var sql = $"""
            SELECT bucket, payload
            FROM (SELECT {segment} AS bucket, to_jsonb(r)::text AS payload
                  FROM (SELECT {names} FROM {table}{where}) r) records
            ORDER BY bucket COLLATE "C", payload COLLATE "C"
            """;
        await using var cmd = new NpgsqlCommand(sql, conn, tx) { CommandTimeout = 300 };
        if (where.Length > 0)
        {
            cmd.Parameters.AddWithValue(range!.First);
            cmd.Parameters.AddWithValue(range.Last);
        }

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        using var total = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var result = new Dictionary<string, Segment>(StringComparer.Ordinal);
        var length = new byte[sizeof(int)];
        string? current = null;
        long rows = 0;
        while (await reader.ReadAsync(ct))
        {
            var bucket = reader.GetString(0);
            if (bucket != current)
            {
                if (current is not null)
                {
                    result.Add(current, new Segment(rows, Convert.ToHexStringLower(hash.GetHashAndReset())));
                }

                current = bucket;
                rows = 0;
            }

            var bytes = Encoding.UTF8.GetBytes(reader.GetString(1));
            BinaryPrimitives.WriteInt32BigEndian(length, bytes.Length);
            hash.AppendData(length);
            hash.AppendData(bytes);
            total.AppendData(length);
            total.AppendData(bytes);
            rows++;
        }

        if (current is not null)
        {
            result.Add(current, new Segment(rows, Convert.ToHexStringLower(hash.GetHashAndReset())));
        }
        else if (keys.Length == 0)
        {
            result.Add("all", Empty);
        }

        return new Digest(result, Convert.ToHexStringLower(total.GetHashAndReset()));
    }

    private string SegmentSql(string alias) => source.IntegralKey is not null
        ? $"floor({alias}.{keys[0]}::numeric / {SegmentSize})::text"
        : keys.Length == 0 ? "'all'::text"
        : $"left(jsonb_build_array({string.Join(", ", keys.Select(key => $"{alias}.{key}"))})::text, 4)";

    private string KeyMatch(string left, string right) => string.Join(" AND ", keys.Select(key => $"{left}.{key} = {right}.{key}"));

    private async Task<(long Inserted, long Updated, long Deleted)> MergeKeyedAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var deleted = await ExecuteAsync(conn, tx, $"""
            DELETE FROM {target} t WHERE NOT EXISTS (SELECT 1 FROM {RowsTable} s WHERE {KeyMatch("t", "s")})
            """, ct);
        var updated = 0;
        var nonKeys = columns.Except(keys).ToArray();
        if (nonKeys.Length > 0)
        {
            var assignments = string.Join(", ", nonKeys.Select(column => $"{column} = s.{column}"));
            var changed = string.Join(" OR ", nonKeys.Select(column => $"t.{column} IS DISTINCT FROM s.{column}"));
            updated = await ExecuteAsync(conn, tx, $"""
                UPDATE {target} t SET {assignments} FROM {RowsTable} s WHERE {KeyMatch("t", "s")} AND ({changed})
                """, ct);
        }

        return (await InsertMissingAsync(conn, tx, null, ct), updated, deleted);
    }

    private async Task<long> InsertMissingAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string[]? segments, CancellationToken ct)
    {
        if (segments is { Length: 0 })
        {
            return 0;
        }

        var extra = segments is null ? "" : $" AND {SegmentSql("s")} = ANY($1)";
        var names = string.Join(", ", columns);
        var projection = string.Join(", ", columns.Select(column => $"s.{column}"));
        await using var cmd = new NpgsqlCommand($"""
            INSERT INTO {target} ({names})
            SELECT {projection} FROM {RowsTable} s
            WHERE NOT EXISTS (SELECT 1 FROM {target} t WHERE {KeyMatch("t", "s")}){extra}
            """, conn, tx) { CommandTimeout = 300 };
        if (segments is not null)
        {
            cmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, segments);
        }

        return await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task<(long Inserted, long Updated, long Deleted)> ReplaceMultisetAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var names = string.Join(", ", columns);
        var deleted = await ExecuteAsync(conn, tx, $"""
            WITH wanted AS (
                SELECT to_jsonb(s) AS payload, count(*) AS quantity FROM (SELECT {names} FROM {RowsTable}) s GROUP BY 1
            ), observed AS (
                SELECT t.ctid, row_number() OVER (PARTITION BY p.payload ORDER BY t.ctid) AS occurrence, p.payload
                FROM {target} t CROSS JOIN LATERAL (SELECT to_jsonb(r) AS payload FROM (SELECT
                    {string.Join(", ", columns.Select(column => $"t.{column}"))}) r) p
            )
            DELETE FROM {target} t USING observed o LEFT JOIN wanted w ON o.payload = w.payload
            WHERE t.ctid = o.ctid AND o.occurrence > COALESCE(w.quantity, 0)
            """, ct);
        var inserted = await ExecuteAsync(conn, tx, $"""
            INSERT INTO {target} ({names}) SELECT {names} FROM {RowsTable}
            EXCEPT ALL SELECT {names} FROM {target}
            """, ct);
        return (inserted, 0, deleted);
    }

    private async Task RecordPublicationAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest claimed,
        Guid batchId, uint oid, string dependencies, long deleted, IEnumerable<SegmentComparison> comparison, CancellationToken ct)
    {
        await using (var manifest = new NpgsqlCommand("""
            INSERT INTO control.mirror_snapshot (batch_id, job_id, source_epoch, operation, source_database,
                source_table, source_signature, target_oid, target_dependencies, first_id, last_id, deleted_rows)
            SELECT $1, r.job_id, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
            FROM control.request r WHERE r.request_id = $12
            """, conn, tx))
        {
            manifest.Parameters.AddWithValue(batchId);
            manifest.Parameters.AddWithValue(claimed.SourceEpoch);
            manifest.Parameters.AddWithValue(range is null ? "snapshot" : "reconcile");
            manifest.Parameters.AddWithValue(source.Database);
            manifest.Parameters.AddWithValue(source.Table);
            manifest.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(source.Signature, ControlContract.Json));
            manifest.Parameters.AddWithValue(NpgsqlDbType.Oid, oid);
            manifest.Parameters.AddWithValue(NpgsqlDbType.Jsonb, dependencies);
            manifest.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)range?.First ?? DBNull.Value);
            manifest.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)range?.Last ?? DBNull.Value);
            manifest.Parameters.AddWithValue(deleted);
            manifest.Parameters.AddWithValue(claimed.RequestId);
            await manifest.ExecuteNonQueryAsync(ct);
        }

        await using var segments = new NpgsqlCommand("""
            INSERT INTO control.mirror_snapshot_segment
                (batch_id, segment_key, source_rows, source_digest, before_rows, before_digest, after_rows, after_digest)
            SELECT $1, key, (source->>'rows')::bigint, source->>'digest',
                (before->>'rows')::bigint, before->>'digest', (after->>'rows')::bigint, after->>'digest'
            FROM jsonb_to_recordset($2) AS x(key text, source jsonb, before jsonb, after jsonb)
            """, conn, tx);
        segments.Parameters.AddWithValue(batchId);
        segments.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(comparison, ControlContract.Json));
        await segments.ExecuteNonQueryAsync(ct);
    }

    private async Task PublishBadRowsAsync(NpgsqlConnection conn, NpgsqlTransaction tx, ClaimedRequest claimed, Guid batchId, CancellationToken ct,
        bool cdcBaseline = false)
    {
        var manifest = cdcBaseline ? "control.mirror_cdc_bad_row" : "control.mirror_snapshot_bad_row";
        await using var cmd = new NpgsqlCommand($"""
            WITH evidence AS (
                SELECT source_pk, failed_column, reason, raw_values,
                    encode(sha256(convert_to(jsonb_build_array($1, $2, $3, $4, source_pk, failed_column, reason,
                        CASE WHEN source_pk IS NULL THEN raw_values END)::text, 'UTF8')), 'hex') AS key
                FROM {BadTable}
            ), grouped AS (
                SELECT key, min(source_pk) AS source_pk, min(failed_column) AS failed_column, min(reason) AS reason,
                    min(raw_values::text)::jsonb AS raw_values, count(*)::integer AS observations
                FROM evidence GROUP BY key
            ), saved AS (
                INSERT INTO legacy_mirror.mirror_bad_rows
                    (source_table, source_pk, failed_column, reason, raw_values, source_epoch, bad_row_key, issue_version, occurrence_count)
                SELECT $2, source_pk, failed_column, reason, raw_values, $3, key, 'mirror-snapshot-v1', observations FROM grouped
                ON CONFLICT (bad_row_key) WHERE bad_row_key IS NOT NULL DO UPDATE SET
                    occurrence_count = legacy_mirror.mirror_bad_rows.occurrence_count + EXCLUDED.occurrence_count,
                    last_seen_at = now()
                RETURNING id, bad_row_key
            )
            INSERT INTO {manifest} (batch_id, bad_row_id, observations, raw_values)
            SELECT $5, saved.id, grouped.observations, grouped.raw_values FROM saved JOIN grouped ON saved.bad_row_key = grouped.key
            """, conn, tx) { CommandTimeout = 300 };
        cmd.Parameters.AddWithValue(source.Database);
        cmd.Parameters.AddWithValue(source.Table);
        cmd.Parameters.AddWithValue(claimed.SourceEpoch);
        cmd.Parameters.AddWithValue(claimed.JobKey);
        cmd.Parameters.AddWithValue(batchId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> ExecuteAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx) { CommandTimeout = 300 };
        return await cmd.ExecuteNonQueryAsync(ct);
    }
}
