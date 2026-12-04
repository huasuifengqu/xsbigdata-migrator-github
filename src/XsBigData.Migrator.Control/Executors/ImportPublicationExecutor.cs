using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control.Executors;

public sealed class ImportPublicationExecutor(ControlDatabase database, ControlOptions options,
    BatchCoordinator batches, WorkerLease lease)
{
    public async Task<ExecutorOutcome> ExecuteAsync(ClaimedRequest request, CancellationToken ct)
    {
        var batchId = BatchCoordinator.PlanId(request.RequestId, 1, 1);
        if (await batches.TryGetCommittedAsync(batchId, ct) is { } already)
        {
            return ExecutorOutcome.Succeeded(already.Counts);
        }

        var census = request.Kind == "census";
        var steps = census ? CensusImporter.BuildTransforms() : CatalogSeeder.BuildTransforms();
        var version = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            request.Kind,
            Steps = steps,
            CatalogWhitelist = census ? null : CatalogSeeder.BaseWhitelist,
        }, ControlContract.Json)));
        Guid? generation = census
            ? await new CensusInput(database, options, lease).FreezeAsync(request, version, ct)
            : request.RequestId;
        if (generation is null || await lease.IsCancelRequestedAsync(request.RequestId, ct))
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }

        var next = checked(request.Checkpoint + 1);
        await batches.EnsurePlanAsync(request, 1, 1, request.Checkpoint, next, version, ct);
        try
        {
            var published = await batches.ExecuteAsync(batchId, request, next, null, null,
                (pg, tx, token) => PublishAsync(pg, tx, request, batchId, generation.Value, version, steps, census, token), ct);
            return ExecutorOutcome.Succeeded(published.Counts);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.RaiseException
            && ex.MessageText is "request-cancel-requested" or "request-not-running:cancel-requested")
        {
            return ExecutorOutcome.Canceled(BatchCounts.Empty);
        }
    }

    private static async Task<BatchCounts> PublishAsync(NpgsqlConnection pg, NpgsqlTransaction tx,
        ClaimedRequest request, Guid batch, Guid generation, string version, SqlPublicationStep[] steps,
        bool census, CancellationToken ct)
    {
        await using (var timeout = new NpgsqlCommand("SET LOCAL lock_timeout = '5s'; SET LOCAL TIME ZONE 'Asia/Shanghai'", pg, tx))
        {
            await timeout.ExecuteNonQueryAsync(ct);
        }

        if (census)
        {
            await CensusInput.RestoreAsync(pg, tx, request.RequestId, ct);
        }
        else
        {
            var tables = CatalogSeeder.SourceTables.Order(StringComparer.Ordinal)
                .Select(table => "legacy_mirror." + MirrorSync.Guard(table));
            await using var pin = new NpgsqlCommand($"LOCK TABLE {string.Join(", ", tables)} IN SHARE MODE", pg, tx);
            await pin.ExecuteNonQueryAsync(ct);
        }

        var counts = BatchCounts.Empty;
        for (var index = 0; index < steps.Length; index++)
        {
            var step = steps[index];
            var (result, digest) = await RunStepAsync(pg, tx, step, census, ct);
            var diagnostics = "{}";
            if (step.Diagnostics is { } query)
            {
                await using var select = new NpgsqlCommand(SqlForMode(query, census), pg, tx) { CommandTimeout = 300 };
                diagnostics = (string)(await select.ExecuteScalarAsync(ct))!;
            }

            await RecordStepAsync(pg, tx, batch, generation, request.SourceEpoch, version, index + 1,
                step, result.Scanned, digest, diagnostics, ct);
            counts = counts.Add(result);
            if (census && index == 2)
            {
                await WorkerFaults.TriggerAsync("census-step", ct);
            }
        }

        if (census)
        {
            await using var cleanup = new NpgsqlCommand("DELETE FROM control.census_input_row WHERE request_id = $1", pg, tx);
            cleanup.Parameters.AddWithValue(request.RequestId);
            await cleanup.ExecuteNonQueryAsync(ct);
        }

        return counts;
    }

    private static async Task<(BatchCounts Counts, string Digest)> RunStepAsync(NpgsqlConnection pg, NpgsqlTransaction tx,
        SqlPublicationStep step, bool census, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand($"""
            WITH output_rows AS (
                {SqlForMode(step.Sql, census)}
                RETURNING WITH (OLD AS prior, NEW AS current)
                    prior.id IS NULL AS inserted, to_jsonb(prior) IS DISTINCT FROM to_jsonb(current) AS changed,
                    current.legacy_id AS legacy_key, to_jsonb(current)::text AS payload
            )
            SELECT inserted, changed, payload FROM output_rows ORDER BY legacy_key
            """, pg, tx) { CommandTimeout = 300 };
        if (step.Sql.Contains("@whitelisted", StringComparison.Ordinal))
        {
            cmd.Parameters.AddWithValue("whitelisted", CatalogSeeder.BaseWhitelist);
        }

        await using var rows = await cmd.ExecuteReaderAsync(ct);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        long inserted = 0, updated = 0, unchanged = 0;
        while (await rows.ReadAsync(ct))
        {
            if (rows.GetBoolean(0))
            {
                inserted++;
            }
            else if (rows.GetBoolean(1))
            {
                updated++;
            }
            else
            {
                unchanged++;
            }

            hash.AppendData(Encoding.UTF8.GetBytes(rows.GetString(2)));
            hash.AppendData("\n"u8);
        }

        return (new BatchCounts(inserted + updated + unchanged, inserted, updated, unchanged, 0),
            Convert.ToHexStringLower(hash.GetHashAndReset()));
    }

    private static string SqlForMode(string sql, bool census) =>
        census ? sql.Replace("legacy_mirror.", "pg_temp.", StringComparison.Ordinal) : sql;

    private static async Task RecordStepAsync(NpgsqlConnection pg, NpgsqlTransaction tx, Guid batch,
        Guid generation, int epoch, string version, int ordinal, SqlPublicationStep step, long rows,
        string digest, string diagnostics, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.import_publication_step
            (batch_id, ordinal, step_name, target_table, input_generation, source_epoch, mapping_version, rows, output_digest, diagnostics)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            """, pg, tx);
        cmd.Parameters.AddWithValue(batch);
        cmd.Parameters.AddWithValue(ordinal);
        cmd.Parameters.AddWithValue(step.Name);
        cmd.Parameters.AddWithValue(step.Target);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.AddWithValue(epoch);
        cmd.Parameters.AddWithValue(version);
        cmd.Parameters.AddWithValue(rows);
        cmd.Parameters.AddWithValue(digest);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, diagnostics);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
