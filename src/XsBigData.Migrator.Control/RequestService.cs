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
    public Task<RequestAccepted> SubmitAsync(
        ActorContext actor, SubmitRequest request, TriggerSource source, CancellationToken ct = default) =>
        SubmitCoreAsync(actor, request, source, CanonicalParameters(request), [], ct);

    public Task<RequestAccepted> SubmitCliAsync(ActorContext actor, IReadOnlyList<JobDefinition> targets,
        string? key, string? mode, long? limit, JsonElement? arguments = null, CancellationToken ct = default)
    {
        if (targets.Count == 0)
        {
            throw new ControlException(ControlErrors.Invalid, "缺少作业目标");
        }

        var request = new SubmitRequest(targets[0].JobKey, key, Parameters: arguments, Mode: mode, Limit: limit);
        var parameters = targets.Count == 1 ? CanonicalParameters(request) : JsonSerializer.SerializeToElement(new
        {
            orderedJobs = targets.Select(target => target.JobKey),
            arguments = CanonicalParameters(request),
        }, ControlContract.Json);
        return SubmitCoreAsync(actor, request, TriggerSource.Cli, parameters, targets, ct);
    }

    private async Task<RequestAccepted> SubmitCoreAsync(ActorContext actor, SubmitRequest request, TriggerSource source,
        JsonElement parameters, IReadOnlyList<JobDefinition> cliTargets, CancellationToken ct)
    {
        if (!actor.IsOperator)
        {
            throw new ControlException(ControlErrors.Forbidden, "仅 operator 角色可提交或取消作业");
        }

        var fingerprint = Fingerprint(parameters);
        var idempotencyKey = string.IsNullOrWhiteSpace(request.IdempotencyKey)
            ? $"auto-{Guid.NewGuid():N}"
            : request.IdempotencyKey;

        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ControlAccounts.RequireOperatorAsync(conn, tx, actor, ct);
        if (await ReadReplayAsync(conn, tx, actor, request, idempotencyKey, fingerprint, ct) is { } replay)
        {
            return replay;
        }

        var jobs = new Dictionary<string, JobSnapshot>(StringComparer.Ordinal);
        foreach (var target in cliTargets.DistinctBy(target => target.JobKey).OrderBy(target => target.JobKey, StringComparer.Ordinal))
        {
            var existing = await store.GetActiveJobAsync(target.JobKey, conn, tx, ct);
            if (existing is null)
            {
                JobConfigurationService.ValidateSource(target.SourceTable, target.Kind);
                await store.EnsureJobAsync(target with { Enabled = false, Selected = false }, actor.CallerId, conn, tx, ct);
                existing = await store.GetActiveJobAsync(target.JobKey, conn, tx, ct);
            }

            jobs.Add(target.JobKey, existing ?? throw new ControlException(ControlErrors.NotFound, $"作业不存在:{target.JobKey}"));
        }

        var job = jobs.GetValueOrDefault(request.JobKey) ?? await store.GetActiveJobAsync(request.JobKey, conn, tx, ct)
            ?? throw new ControlException(ControlErrors.NotFound, $"作业不存在:{request.JobKey}");
        if (!job.Enabled && cliTargets.Count == 0)
        {
            throw new ControlException(ControlErrors.Conflict, $"作业已停用,不再受理新的提交:{request.JobKey}");
        }

        var requestId = RequestId.New();
        var grouped = cliTargets.Count > 1;
        try
        {
            await InsertRequestAsync(conn, tx, requestId, job, actor.CallerId, idempotencyKey,
                fingerprint, parameters, source, request.ParentRequestId, grouped ? 0 : null, ct);
            if (grouped)
            {
                var childParameters = CanonicalParameters(request);
                var childFingerprint = Fingerprint(childParameters);
                var children = new List<(Guid Id, JobSnapshot Job)>();
                for (var i = 0; i < cliTargets.Count; i++)
                {
                    var child = (Id: RequestId.New(), Job: jobs[cliTargets[i].JobKey]);
                    await InsertRequestAsync(conn, tx, child.Id, child.Job, actor.CallerId, $"child:{requestId:D}:{i + 1}",
                        childFingerprint, childParameters, source, requestId, i + 1, ct);
                    children.Add(child);
                }

                await AttachResourcesAsync(conn, tx, children, ct);
            }
            else
            {
                await AttachResourcesAsync(conn, tx, [(requestId, job)], ct);
            }

            await ControlAccounts.WriteAuditAsync(conn, tx, actor.UserId, $"提交作业({actor.CallerId})",
                $"作业 {job.JobKey},请求 {requestId},来源 {source}", ct);
            await tx.CommitAsync(ct);
            return new RequestAccepted(requestId, "queued", false, "排队中");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation
                                           && ex.ConstraintName == "ux_request_manual_idempotency")
        {
            await tx.RollbackAsync(ct);
            return await ReadReplayAsync(conn, null, actor, request, idempotencyKey, fingerprint, ct)
                ?? throw new ControlException(ControlErrors.Unavailable, "幂等重放时找不到原请求");
        }
    }

    private static async Task<RequestAccepted?> ReadReplayAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, ActorContext actor, SubmitRequest request,
        string key, string fingerprint, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("""
            SELECT r.request_id, r.parameter_fingerprint, r.status, j.job_key, r.parent_request_id, r.group_position
            FROM control.request r JOIN control.job j ON j.job_id = r.job_id
            WHERE r.caller_id = $1 AND r.idempotency_key = $2 AND r.trigger_source <> 'schedule'
            """, conn, tx);
        read.Parameters.AddWithValue(actor.CallerId);
        read.Parameters.AddWithValue(key);
        await using var row = await read.ExecuteReaderAsync(ct);
        if (!await row.ReadAsync(ct))
        {
            return null;
        }

        var id = row.GetGuid(0);
        var parentId = row.IsDBNull(4) ? (Guid?)null : row.GetGuid(4);
        if (row.GetString(1) != fingerprint || row.GetString(3) != request.JobKey || parentId != request.ParentRequestId)
        {
            throw new ControlException(ControlErrors.Conflict, $"同一幂等键已用于不同参数:原请求 {id}");
        }

        var status = row.GetString(2);
        var grouped = !row.IsDBNull(5) && row.GetInt32(5) == 0;
        await row.DisposeAsync();
        if (grouped)
        {
            status = (await GetGroupAsync(conn, tx, id, ct))?.Status ?? status;
        }

        return new RequestAccepted(id, status, true, "同键同参,返回原请求");
    }

    public async Task<RequestGroupView?> GetGroupAsync(Guid id, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        return await GetGroupAsync(conn, null, id, ct);
    }

    private static async Task<RequestGroupView?> GetGroupAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, Guid id, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT c.request_id, c.group_position, j.job_key, c.status, c.last_error
            FROM control.request p JOIN control.request c ON c.parent_request_id = p.request_id
            JOIN control.job j ON j.job_id = c.job_id
            WHERE p.request_id = $1 AND p.group_position = 0 AND c.group_position > 0
            ORDER BY c.group_position
            """, conn, tx);
        cmd.Parameters.AddWithValue(id);
        var children = new List<RequestChildView>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            children.Add(new RequestChildView(row.GetGuid(0), row.GetInt32(1), row.GetString(2),
                row.GetString(3), row.IsDBNull(4) ? null : row.GetString(4)));
        }

        if (children.Count == 0)
        {
            return null;
        }

        var status = children.All(child => child.Status == "queued") ? "queued"
            : children.Any(child => child.Status == "cancel-requested") ? "cancel-requested"
            : children.Any(child => child.Status is "queued" or "running") ? "running"
            : children.Any(child => child.Status == "failed") ? "failed"
            : children.Any(child => child.Status == "canceled") ? "canceled" : "succeeded";
        return new RequestGroupView(id, status, children);
    }

    public async Task<RequestView?> GetAsync(Guid requestId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        RequestView? view = null;
        var grouped = false;
        await using (var cmd = new NpgsqlCommand("""
            SELECT r.request_id, r.job_id, j.job_key, j.kind, r.status, r.trigger_source, r.caller_id,
                   r.parameter_fingerprint, r.params::text, r.created_at, r.started_at, r.finished_at,
                   r.last_error, r.next_eligible_at, r.group_position
            FROM control.request r JOIN control.job j ON j.job_id = r.job_id
            WHERE r.request_id = $1
            """, conn))
        {
            cmd.Parameters.AddWithValue(requestId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                using var doc = JsonDocument.Parse(reader.GetString(8));
                var status = reader.GetString(4);
                grouped = !reader.IsDBNull(14) && reader.GetInt32(14) == 0;
                var error = reader.IsDBNull(12) ? null : reader.GetString(12);
                var queueReason = status == "queued" ? QueueReason(reader.IsDBNull(13) ? null : reader.GetDateTime(13), error) : null;
                view = new RequestView(
                    reader.GetGuid(0), reader.GetGuid(1), reader.GetString(2), reader.GetString(3),
                    status, reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.GetString(7), doc.RootElement.Clone(),
                    reader.GetFieldValue<DateTimeOffset>(9),
                    reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10),
                    reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11),
                    error, queueReason, Array.Empty<AttemptView>(), Array.Empty<BatchView>());
            }
        }

        if (view is null)
        {
            return null;
        }

        if (grouped && await GetGroupAsync(conn, null, requestId, ct) is { } group)
        {
            return view with { Status = group.Status, QueueReason = group.Status == "queued" ? "排队中" : null };
        }

        var attempts = new List<AttemptView>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT a.attempt_id, a.attempt_no, a.worker_instance, a.status, a.started_at,
                   a.lease_until, a.finished_at, a.last_error,
                   (SELECT max(p.seq_no) FROM control.batch_plan p
                    JOIN control.batch_commit c ON c.batch_id = p.batch_id
                    WHERE p.request_id = a.request_id AND c.attempt_id = a.attempt_id)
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
        await ControlAccounts.RequireOperatorAsync(conn, tx, actor, ct);
        string status;
        var grouped = false;
        await using (var read = new NpgsqlCommand(
                         "SELECT status, group_position FROM control.request WHERE request_id = $1 FOR UPDATE", conn, tx))
        {
            read.Parameters.AddWithValue(requestId);
            await using var row = await read.ExecuteReaderAsync(ct);
            if (!await row.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.NotFound, $"请求不存在:{requestId}");
            }

            status = row.GetString(0);
            grouped = !row.IsDBNull(1) && row.GetInt32(1) == 0;
        }

        if (grouped && await GetGroupAsync(conn, tx, requestId, ct) is { } group)
        {
            foreach (var child in group.Children.Where(child => child.Status is "queued" or "running"))
            {
                await using var cmd = new NpgsqlCommand("""
                    UPDATE control.request
                    SET status = CASE WHEN status = 'queued' THEN 'canceled' ELSE 'cancel-requested' END,
                        cancel_requested_at = now(),
                        finished_at = CASE WHEN status = 'queued' THEN now() ELSE finished_at END
                    WHERE request_id = $1 AND status IN ('queued', 'running')
                    """, conn, tx);
                cmd.Parameters.AddWithValue(child.RequestId);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            var current = await GetGroupAsync(conn, tx, requestId, ct);
            await ControlAccounts.WriteAuditAsync(conn, tx, actor.UserId, $"取消作业({actor.CallerId})",
                $"取消批量请求 {requestId}", ct);
            await tx.CommitAsync(ct);
            var result = current?.Status ?? group.Status;
            return new CancelRequestResult(requestId, result, result == "cancel-requested");
        }

        if (status is "succeeded" or "failed" or "canceled" or "cancel-requested")
        {
            await tx.CommitAsync(ct);
            return new CancelRequestResult(requestId, status, status == "cancel-requested");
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

        await ControlAccounts.WriteAuditAsync(conn, tx, actor.UserId, $"取消作业({actor.CallerId})",
            $"请求 {requestId}:{status} → {newStatus}", ct);
        await tx.CommitAsync(ct);
        return new CancelRequestResult(requestId, newStatus, newStatus == "cancel-requested");
    }

    public async Task<IReadOnlyList<RequestSummary>> ListSummariesAsync(string? jobKey, CancellationToken ct = default)
    {
        var items = new List<RequestSummary>();
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT r.request_id, j.job_key, r.status, r.created_at, v.revision_no
            FROM control.request r
            JOIN control.job j ON j.job_id = r.job_id
            JOIN control.job_revision v ON v.revision_id = r.revision_id
            WHERE r.group_position IS DISTINCT FROM 0 AND ($1::text IS NULL OR j.job_key = $1)
            ORDER BY r.created_at DESC, r.request_id DESC LIMIT 50
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)jobKey ?? DBNull.Value });
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            items.Add(new RequestSummary(row.GetGuid(0), row.GetString(1), row.GetString(2),
                row.GetFieldValue<DateTimeOffset>(3), row.GetInt32(4)));
        }

        return items;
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

    private static string QueueReason(DateTime? eligibleAt, string? error)
    {
        if (error is not null)
        {
            return error.StartsWith("missing-partition:", StringComparison.Ordinal) ? error : $"等待重试：{error}";
        }

        return eligibleAt is null ? "排队中" : $"等待资源空闲(可领取时间 {eligibleAt:O})";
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
        TriggerSource source, Guid? parentRequestId, int? groupPosition, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.request
                (request_id, job_id, revision_id, trigger_source, caller_id, idempotency_key,
                 parameter_fingerprint, params, parent_request_id, status, priority, group_position)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, 'queued', 0, $10)
            """, conn, tx);
        cmd.Parameters.AddWithValue(requestId);
        cmd.Parameters.AddWithValue(job.JobId);
        cmd.Parameters.AddWithValue(job.RevisionId);
        cmd.Parameters.AddWithValue(SourceText(source));
        cmd.Parameters.AddWithValue(callerId);
        cmd.Parameters.AddWithValue(idempotencyKey);
        cmd.Parameters.AddWithValue(fingerprint);
        cmd.Parameters.AddWithValue(parameters.GetRawText());
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, Value = (object?)parentRequestId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)groupPosition ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task AttachResourcesAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        IEnumerable<(Guid Id, JobSnapshot Job)> requests, CancellationToken ct)
    {
        var links = requests.SelectMany(request => ResourceKeys.ForJobResources(request.Job)
                .Select(key => (request.Id, Key: key)))
            .OrderBy(link => link.Key, StringComparer.Ordinal).ToArray();
        foreach (var key in links.Select(link => link.Key).Distinct(StringComparer.Ordinal))
        {
            await using var resource = new NpgsqlCommand("""
                INSERT INTO control.resource (resource_key, display_name) VALUES ($1, $1)
                ON CONFLICT (resource_key) DO NOTHING
                """, conn, tx);
            resource.Parameters.AddWithValue(key);
            await resource.ExecuteNonQueryAsync(ct);
        }

        foreach (var (id, key) in links)
        {
            await using var link = new NpgsqlCommand("""
                INSERT INTO control.request_resource (request_id, resource_key, seq)
                VALUES ($1, $2, 1) ON CONFLICT DO NOTHING
                """, conn, tx);
            link.Parameters.AddWithValue(id);
            link.Parameters.AddWithValue(key);
            await link.ExecuteNonQueryAsync(ct);
        }
    }

    private static string SourceText(TriggerSource source) => source switch
    {
        TriggerSource.Web => "web",
        TriggerSource.Cli => "cli",
        TriggerSource.Api => "api",
        _ => "schedule",
    };
}
