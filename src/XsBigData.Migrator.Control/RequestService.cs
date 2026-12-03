using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 持久提交、按编号查询与取消(S1-05)。提交成功即代表请求行已提交;
/// 同键同参返回原编号,异参报冲突;viewer 一律拒绝写入口。
/// </summary>
public sealed class RequestService(ControlDatabase database, ControlStore store)
{
    public async Task<RequestAccepted> SubmitAsync(
        ActorContext actor, SubmitRequest request, TriggerSource source, CancellationToken ct = default)
    {
        if (!actor.IsOperator)
        {
            throw new ControlException(ControlErrors.Forbidden, "仅 operator 角色可提交或取消作业");
        }

        var parameters = CanonicalParameters(request);
        var fingerprint = Fingerprint(parameters);
        var idempotencyKey = string.IsNullOrWhiteSpace(request.IdempotencyKey)
            ? $"auto-{Guid.NewGuid():N}"
            : request.IdempotencyKey;

        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var job = await store.GetActiveJobAsync(request.JobKey, conn, tx, ct)
            ?? throw new ControlException(ControlErrors.NotFound, $"作业不存在:{request.JobKey}");
        if (!job.Enabled)
        {
            throw new ControlException(ControlErrors.Conflict, $"作业已停用,不再受理新的提交:{request.JobKey}");
        }

        var requestId = RequestId.New();
        try
        {
            await InsertRequestAsync(conn, tx, requestId, job, actor.CallerId, idempotencyKey,
                fingerprint, parameters, source, request.ParentRequestId, ct);
            await EnsureResourcesAsync(conn, tx, requestId, job, ct);
            await WriteAuditAsync(conn, tx, actor.CallerId, "提交作业",
                $"作业 {job.JobKey},请求 {requestId},来源 {source}", ct);
            await tx.CommitAsync(ct);
            return new RequestAccepted(requestId, "queued", false, "排队中");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation
                                           && ex.ConstraintName == "ux_request_manual_idempotency")
        {
            await tx.RollbackAsync(ct);
            await using var read = new NpgsqlCommand("""
                SELECT request_id, parameter_fingerprint, status
                FROM control.request
                WHERE caller_id = $1 AND idempotency_key = $2
                """, conn);
            read.Parameters.AddWithValue(actor.CallerId);
            read.Parameters.AddWithValue(idempotencyKey);
            await using var reader = await read.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.Unavailable, "幂等重放时找不到原请求");
            }

            var existingId = reader.GetGuid(0);
            var existingFingerprint = reader.GetString(1);
            var status = reader.GetString(2);
            if (!string.Equals(existingFingerprint, fingerprint, StringComparison.Ordinal))
            {
                throw new ControlException(ControlErrors.Conflict,
                    $"同一幂等键已用于不同参数:原请求 {existingId}");
            }

            return new RequestAccepted(existingId, status, true, "同键同参,返回原请求");
        }
    }

    public async Task<RequestView?> GetAsync(Guid requestId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        string? queueReason;
        await using (var head = new NpgsqlCommand("""
            SELECT r.status, r.next_eligible_at, r.last_error
            FROM control.request r WHERE r.request_id = $1
            """, conn))
        {
            head.Parameters.AddWithValue(requestId);
            await using var reader = await head.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return null;
            }

            queueReason = null;
            if (reader.GetString(0) == "queued")
            {
                var lastError = reader.IsDBNull(2) ? null : reader.GetString(2);
                queueReason = lastError?.StartsWith("missing-partition:", StringComparison.Ordinal) == true
                    ? lastError
                    : reader.IsDBNull(1) ? "排队中" : $"等待资源空闲(可领取时间 {reader.GetDateTime(1):O})";
            }
        }

        RequestView? view = null;
        await using (var cmd = new NpgsqlCommand("""
            SELECT r.request_id, r.job_id, j.job_key, j.kind, r.status, r.trigger_source, r.caller_id,
                   r.parameter_fingerprint, r.params::text, r.created_at, r.started_at, r.finished_at,
                   r.last_error
            FROM control.request r JOIN control.job j ON j.job_id = r.job_id
            WHERE r.request_id = $1
            """, conn))
        {
            cmd.Parameters.AddWithValue(requestId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                using var doc = JsonDocument.Parse(reader.GetString(8));
                view = new RequestView(
                    reader.GetGuid(0), reader.GetGuid(1), reader.GetString(2), reader.GetString(3),
                    reader.GetString(4), reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.GetString(7), doc.RootElement.Clone(),
                    reader.GetFieldValue<DateTimeOffset>(9),
                    reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10),
                    reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11),
                    reader.IsDBNull(12) ? null : reader.GetString(12),
                    queueReason, Array.Empty<AttemptView>(), Array.Empty<BatchView>());
            }
        }

        if (view is null)
        {
            return null;
        }

        var attempts = new List<AttemptView>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT a.attempt_id, a.attempt_no, a.worker_instance, a.status, a.started_at,
                   a.lease_until, a.finished_at, a.last_error,
                   (SELECT max(p.seq_no) FROM control.batch_plan p
                    JOIN control.batch_commit c ON c.batch_id = p.batch_id
                    WHERE p.request_id = a.request_id)
            FROM control.attempt a WHERE a.request_id = $1 ORDER BY a.attempt_no
            """, conn))
        {
            cmd.Parameters.AddWithValue(requestId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                attempts.Add(new AttemptView(
                    reader.GetGuid(0), reader.GetInt32(1), reader.GetString(2), reader.GetString(3),
                    reader.GetFieldValue<DateTimeOffset>(4),
                    reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
                    reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.IsDBNull(8) ? null : reader.GetInt32(8)));
            }
        }

        var batches = new List<BatchView>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT p.batch_id, p.step_no, p.seq_no, p.input_from, p.input_to,
                   c.scanned_rows, c.inserted_rows, c.updated_rows, c.unchanged_rows, c.quarantined_rows,
                   c.checkpoint_after, c.committed_at
            FROM control.batch_plan p
            JOIN control.batch_commit c ON c.batch_id = p.batch_id
            WHERE p.request_id = $1 ORDER BY p.step_no, p.seq_no
            """, conn))
        {
            cmd.Parameters.AddWithValue(requestId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batches.Add(new BatchView(
                    reader.GetGuid(0), reader.GetInt32(1), reader.GetInt32(2),
                    reader.GetInt64(3), reader.GetInt64(4),
                    reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7), reader.GetInt64(8), reader.GetInt64(9),
                    reader.GetInt64(10), reader.GetFieldValue<DateTimeOffset>(11)));
            }
        }

        return view with { Attempts = attempts, Batches = batches };
    }

    public async Task<CancelRequestResult> CancelAsync(
        ActorContext actor, Guid requestId, CancellationToken ct = default)
    {
        if (!actor.IsOperator)
        {
            throw new ControlException(ControlErrors.Forbidden, "仅 operator 角色可取消作业");
        }

        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        string status;
        await using (var read = new NpgsqlCommand(
                         "SELECT status FROM control.request WHERE request_id = $1 FOR UPDATE", conn, tx))
        {
            read.Parameters.AddWithValue(requestId);
            var value = await read.ExecuteScalarAsync(ct);
            if (value is null)
            {
                throw new ControlException(ControlErrors.NotFound, $"请求不存在:{requestId}");
            }

            status = (string)value;
        }

        if (status is "succeeded" or "failed" or "canceled")
        {
            await tx.CommitAsync(ct);
            return new CancelRequestResult(requestId, status, false);
        }

        var newStatus = status == "queued" ? "canceled" : "cancel-requested";
        await using (var update = new NpgsqlCommand("""
            UPDATE control.request
            SET status = $2,
                cancel_requested_at = now(),
                finished_at = CASE WHEN $2 = 'canceled' THEN now() ELSE finished_at END
            WHERE request_id = $1
            """, conn, tx))
        {
            update.Parameters.AddWithValue(requestId);
            update.Parameters.AddWithValue(newStatus);
            await update.ExecuteNonQueryAsync(ct);
        }

        await WriteAuditAsync(conn, tx, actor.CallerId, "取消作业",
            $"请求 {requestId}:{status} → {newStatus}", ct);
        await tx.CommitAsync(ct);
        return new CancelRequestResult(requestId, newStatus, newStatus == "cancel-requested");
    }

    public async Task<IReadOnlyList<RequestView>> ListRecentAsync(int limit = 50, CancellationToken ct = default)
    {
        var ids = new List<Guid>();
        await using var conn = await database.OpenAsync(ct);
        await using (var cmd = new NpgsqlCommand(
                         "SELECT request_id FROM control.request ORDER BY created_at DESC LIMIT $1", conn))
        {
            cmd.Parameters.AddWithValue(Math.Clamp(limit, 1, 500));
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                ids.Add(reader.GetGuid(0));
            }
        }

        var result = new List<RequestView>(ids.Count);
        foreach (var id in ids)
        {
            if (await GetAsync(id, ct) is { } view)
            {
                result.Add(view);
            }
        }

        return result;
    }

    private static JsonElement CanonicalParameters(SubmitRequest request)
    {
        var node = new JsonObject();
        if (request.Parameters is { ValueKind: JsonValueKind.Object } element)
        {
            foreach (var property in element.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal))
            {
                node[property.Name] = JsonNode.Parse(property.Value.GetRawText());
            }
        }

        if (request.Mode is not null)
        {
            node["mode"] = request.Mode;
        }

        if (request.Limit is not null)
        {
            node["limit"] = request.Limit;
        }

        using var doc = JsonDocument.Parse(node.ToJsonString());
        return doc.RootElement.Clone();
    }

    private static string Fingerprint(JsonElement parameters) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(parameters.GetRawText()))).ToLowerInvariant();

    private static async Task InsertRequestAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Guid requestId, JobSnapshot job,
        string callerId, string idempotencyKey, string fingerprint, JsonElement parameters,
        TriggerSource source, Guid? parentRequestId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.request
                (request_id, job_id, revision_id, trigger_source, caller_id, idempotency_key,
                 parameter_fingerprint, params, parent_request_id, status, priority)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, 'queued', 0)
            """, conn, tx);
        cmd.Parameters.AddWithValue(requestId);
        cmd.Parameters.AddWithValue(job.JobId);
        cmd.Parameters.AddWithValue(job.RevisionId);
        cmd.Parameters.AddWithValue(SourceText(source));
        cmd.Parameters.AddWithValue(callerId);
        cmd.Parameters.AddWithValue(idempotencyKey);
        cmd.Parameters.AddWithValue(fingerprint);
        cmd.Parameters.AddWithValue(parameters.GetRawText());
        cmd.Parameters.AddWithValue((object?)parentRequestId ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task EnsureResourcesAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Guid requestId, JobSnapshot job, CancellationToken ct)
    {
        var resourceKey = ResourceKeys.ForJob(job);
        await using (var resource = new NpgsqlCommand("""
            INSERT INTO control.resource (resource_key, display_name)
            VALUES ($1, $2)
            ON CONFLICT (resource_key) DO NOTHING
            """, conn, tx))
        {
            resource.Parameters.AddWithValue(resourceKey);
            resource.Parameters.AddWithValue(ResourceKeys.DisplayName(resourceKey));
            await resource.ExecuteNonQueryAsync(ct);
        }

        await using var link = new NpgsqlCommand("""
            INSERT INTO control.request_resource (request_id, resource_key, seq)
            VALUES ($1, $2, 1)
            ON CONFLICT DO NOTHING
            """, conn, tx);
        link.Parameters.AddWithValue(requestId);
        link.Parameters.AddWithValue(resourceKey);
        await link.ExecuteNonQueryAsync(ct);
    }

    private static async Task WriteAuditAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string callerId, string action, string detail, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO control.audit_log (action, detail) VALUES ($1, $2)", conn, tx);
        cmd.Parameters.AddWithValue($"{action}({callerId})");
        cmd.Parameters.AddWithValue(detail);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static string SourceText(TriggerSource source) => source switch
    {
        TriggerSource.Web => "web",
        TriggerSource.Cli => "cli",
        TriggerSource.Api => "api",
        _ => "schedule",
    };
}
