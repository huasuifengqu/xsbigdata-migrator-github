using System.Text.Json;
using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>
/// Worker 领取、租约与接管(S1-06)。锁序:请求行 → 排序后的资源行 → 检查点(由提交函数持有)。
/// 租约一律以 PG 时钟判断;旧代次不能续租、写终态或写正式数据。
/// </summary>
public sealed class WorkerLease(ControlDatabase database, ControlStore store, ControlOptions options)
{
    public string InstanceId => options.ResolvedInstanceId;

    public async Task HeartbeatAsync(string kind, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.worker_instance (instance_id, kind, heartbeat_at)
            VALUES ($1, $2, now())
            ON CONFLICT (instance_id) DO UPDATE SET heartbeat_at = now(), kind = EXCLUDED.kind
            """, conn);
        cmd.Parameters.AddWithValue(kind == "relay" ? $"relay:{InstanceId}" : InstanceId);
        cmd.Parameters.AddWithValue(kind);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>把租约过期的运行尝试结束为 interrupted,释放资源并把请求退回排队。</summary>
    public async Task<int> RecoverExpiredAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        var candidates = new List<Guid>();
        await using (var scan = new NpgsqlCommand("""
            SELECT attempt_id FROM control.attempt
            WHERE status = 'running' AND lease_until < now()
            ORDER BY lease_until LIMIT 100
            """, conn))
        {
            await using var reader = await scan.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                candidates.Add(reader.GetGuid(0));
            }
        }

        var recovered = 0;
        foreach (var attemptId in candidates)
        {
            await using var tx = await conn.BeginTransactionAsync(ct);
            await using (var lockAttempt = new NpgsqlCommand(
                             "SELECT request_id FROM control.attempt WHERE attempt_id = $1 AND status = 'running' AND lease_until < now() FOR UPDATE",
                             conn, tx))
            {
                lockAttempt.Parameters.AddWithValue(attemptId);
                if (await lockAttempt.ExecuteScalarAsync(ct) is null)
                {
                    await tx.RollbackAsync(ct);
                    continue;
                }
            }

            DateTimeOffset? cancelRequested;
            await using (var read = new NpgsqlCommand(
                             "SELECT cancel_requested_at FROM control.request WHERE request_id = (SELECT request_id FROM control.attempt WHERE attempt_id = $1) FOR UPDATE",
                             conn, tx))
            {
                read.Parameters.AddWithValue(attemptId);
                var value = await read.ExecuteScalarAsync(ct);
                cancelRequested = value is DateTimeOffset dto ? dto : null;
                if (value is DateTime dt)
                {
                    cancelRequested = new DateTimeOffset(dt, TimeSpan.Zero);
                }
            }

            await using (var attempt = new NpgsqlCommand("""
                UPDATE control.attempt
                SET status = 'interrupted', finished_at = now(), last_error = 'lease expired'
                WHERE attempt_id = $1
                """, conn, tx))
            {
                attempt.Parameters.AddWithValue(attemptId);
                await attempt.ExecuteNonQueryAsync(ct);
            }

            await using (var resource = new NpgsqlCommand("""
                UPDATE control.resource SET owner_attempt_id = NULL, lease_until = NULL
                WHERE owner_attempt_id = $1
                """, conn, tx))
            {
                resource.Parameters.AddWithValue(attemptId);
                await resource.ExecuteNonQueryAsync(ct);
            }

            var nextStatus = cancelRequested is not null ? "canceled" : "queued";
            await using (var request = new NpgsqlCommand("""
                UPDATE control.request
                SET status = $2,
                    next_eligible_at = now(),
                    finished_at = CASE WHEN $2 = 'canceled' THEN now() ELSE finished_at END,
                    last_error = CASE WHEN $2 = 'canceled' THEN 'canceled after lease expiry' ELSE last_error END
                WHERE request_id = (SELECT request_id FROM control.attempt WHERE attempt_id = $1)
                  AND status IN ('running', 'cancel-requested')
                """, conn, tx))
            {
                request.Parameters.AddWithValue(attemptId);
                request.Parameters.AddWithValue(nextStatus);
                await request.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
            recovered++;
        }

        return recovered;
    }

    /// <summary>领取一条排队请求;资源冲突时保留排队并设置下次可领取时间。</summary>
    public async Task<ClaimedRequest?> ClaimAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var found = false;
        var requestId = Guid.Empty;
        var jobId = Guid.Empty;
        var revisionId = Guid.Empty;
        DateTimeOffset? cancelRequested = null;
        await using (var pick = new NpgsqlCommand("""
            SELECT request_id, job_id, revision_id, cancel_requested_at
            FROM control.request r
            WHERE status = 'queued' AND (next_eligible_at IS NULL OR next_eligible_at <= now())
              AND (r.group_position IS NULL OR r.group_position = 1 OR (
                   r.group_position > 1 AND EXISTS (
                       SELECT 1 FROM control.request p WHERE p.parent_request_id = r.parent_request_id
                         AND p.group_position = r.group_position - 1 AND p.status = 'succeeded'
                   )))
            ORDER BY priority DESC, created_at, request_id
            FOR UPDATE OF r SKIP LOCKED
            LIMIT 1
            """, conn, tx))
        {
            await using var reader = await pick.ExecuteReaderAsync(ct);
            found = await reader.ReadAsync(ct);
            if (found)
            {
                requestId = reader.GetGuid(0);
                jobId = reader.GetGuid(1);
                revisionId = reader.GetGuid(2);
                cancelRequested = reader.IsDBNull(3) ? null : reader.GetFieldValue<DateTimeOffset>(3);
            }
        }

        if (!found)
        {
            await tx.RollbackAsync(ct);
            return null;
        }

        if (cancelRequested is not null)
        {
            await using var cancel = new NpgsqlCommand(
                "UPDATE control.request SET status = 'canceled', finished_at = now() WHERE request_id = $1", conn, tx);
            cancel.Parameters.AddWithValue(requestId);
            await cancel.ExecuteNonQueryAsync(ct);
            await tx.CommitAsync(ct);
            return null;
        }

        JobSnapshot? job = null;
        await using (var jobRead = new NpgsqlCommand("""
            SELECT j.job_key, j.kind, r.enabled, r.interval_seconds, r.mode, r.source_table, r.source_epoch
            FROM control.job j JOIN control.job_revision r ON r.job_id = j.job_id
            WHERE j.job_id = $1 AND r.revision_id = $2
            """, conn, tx))
        {
            jobRead.Parameters.AddWithValue(jobId);
            jobRead.Parameters.AddWithValue(revisionId);
            await using var reader = await jobRead.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                job = new JobSnapshot(jobId, reader.GetString(0), reader.GetString(1), reader.GetBoolean(2),
                    reader.GetInt32(3), reader.GetString(4), reader.IsDBNull(5) ? null : reader.GetString(5),
                    revisionId, reader.GetInt32(6), null);
            }
        }

        if (job is null)
        {
            await tx.RollbackAsync(ct);
            throw new ControlException(ControlErrors.Unavailable, $"请求 {requestId} 的作业不存在");
        }

        var resources = new List<string>();
        await using (var resRead = new NpgsqlCommand(
                         "SELECT resource_key FROM control.request_resource WHERE request_id = $1 ORDER BY resource_key", conn, tx))
        {
            resRead.Parameters.AddWithValue(requestId);
            await using var reader = await resRead.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                resources.Add(reader.GetString(0));
            }
        }

        foreach (var key in resources)
        {
            Guid? owner = null;
            bool ownerLeaseValid = false;
            await using (var lockResource = new NpgsqlCommand(
                             "SELECT owner_attempt_id, lease_until FROM control.resource WHERE resource_key = $1 FOR UPDATE",
                             conn, tx))
            {
                lockResource.Parameters.AddWithValue(key);
                await using var reader = await lockResource.ExecuteReaderAsync(ct);
                if (!await reader.ReadAsync(ct))
                {
                    throw new ControlException(ControlErrors.Unavailable, $"资源行缺失:{key}");
                }

                owner = reader.IsDBNull(0) ? null : reader.GetGuid(0);
                if (owner is not null && !reader.IsDBNull(1))
                {
                    ownerLeaseValid = reader.GetFieldValue<DateTimeOffset>(1) > DateTimeOffset.UtcNow;
                }
            }

            if (owner is not null && ownerLeaseValid)
            {
                await using var defer = new NpgsqlCommand(
                    "UPDATE control.request SET next_eligible_at = now() + interval '5 seconds' WHERE request_id = $1", conn, tx);
                defer.Parameters.AddWithValue(requestId);
                await defer.ExecuteNonQueryAsync(ct);
                await tx.CommitAsync(ct);
                return null;
            }
        }

        var attemptId = RequestId.New();
        DateTimeOffset leaseUntil;
        int attemptNo;
        await using (var attempt = new NpgsqlCommand("""
            INSERT INTO control.attempt (attempt_id, request_id, attempt_no, worker_instance, status, lease_until, heartbeat_at)
            SELECT $1, $2, COALESCE(max(attempt_no), 0) + 1, $3, 'running',
                   now() + make_interval(secs => $4), now()
            FROM control.attempt WHERE request_id = $2
            RETURNING attempt_no, started_at, lease_until
            """, conn, tx))
        {
            attempt.Parameters.AddWithValue(attemptId);
            attempt.Parameters.AddWithValue(requestId);
            attempt.Parameters.AddWithValue(InstanceId);
            attempt.Parameters.AddWithValue(options.LeaseDuration.TotalSeconds);
            await using var reader = await attempt.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            attemptNo = reader.GetInt32(0);
            leaseUntil = reader.GetFieldValue<DateTimeOffset>(2);
        }

        var generations = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var key in resources)
        {
            await using var update = new NpgsqlCommand("""
                UPDATE control.resource
                SET owner_attempt_id = $2,
                    generation = generation + 1,
                    lease_until = $3,
                    updated_at = now()
                WHERE resource_key = $1
                RETURNING generation
                """, conn, tx);
            update.Parameters.AddWithValue(key);
            update.Parameters.AddWithValue(attemptId);
            update.Parameters.AddWithValue(leaseUntil);
            generations[key] = Convert.ToInt64(await update.ExecuteScalarAsync(ct));
        }

        await using (var running = new NpgsqlCommand("""
            UPDATE control.request
            SET status = 'running', started_at = COALESCE(started_at, now()), next_eligible_at = NULL
            WHERE request_id = $1
            """, conn, tx))
        {
            running.Parameters.AddWithValue(requestId);
            await running.ExecuteNonQueryAsync(ct);
        }

        var checkpointInfo = ControlStore.CheckpointOf(job);
        var checkpoint = await store.GetCheckpointAsync(checkpointInfo.Key, conn, ct);
        JsonElement parameters;
        string callerId;
        await using (var read = new NpgsqlCommand("SELECT params::text, caller_id FROM control.request WHERE request_id = $1", conn, tx))
        {
            read.Parameters.AddWithValue(requestId);
            await using var reader = await read.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            using var doc = JsonDocument.Parse(reader.GetString(0));
            parameters = doc.RootElement.Clone();
            callerId = reader.IsDBNull(1) ? "scheduler" : reader.GetString(1);
        }

        await tx.CommitAsync(ct);
        var mode = parameters.TryGetProperty("mode", out var overrideMode) && overrideMode.ValueKind == JsonValueKind.String
            ? overrideMode.GetString() ?? job.Mode
            : job.Mode;
        return new ClaimedRequest(
            requestId, attemptId, attemptNo, job.JobKey, job.Kind, job.SourceTable, job.SourceEpoch,
            mode, callerId, parameters, generations,
            checkpointInfo.Key, checkpointInfo.Segment, checkpointInfo.Projection, checkpoint, leaseUntil);
    }

    public async Task<bool> RenewAsync(Guid attemptId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        int updated;
        await using (var attempt = new NpgsqlCommand("""
            UPDATE control.attempt
            SET lease_until = now() + make_interval(secs => $2), heartbeat_at = now()
            WHERE attempt_id = $1 AND status = 'running'
            """, conn, tx))
        {
            attempt.Parameters.AddWithValue(attemptId);
            attempt.Parameters.AddWithValue(options.LeaseDuration.TotalSeconds);
            updated = await attempt.ExecuteNonQueryAsync(ct);
        }

        if (updated == 0)
        {
            await tx.RollbackAsync(ct);
            return false;
        }

        await using (var resource = new NpgsqlCommand("""
            UPDATE control.resource
            SET lease_until = now() + make_interval(secs => $2)
            WHERE owner_attempt_id = $1
            """, conn, tx))
        {
            resource.Parameters.AddWithValue(attemptId);
            resource.Parameters.AddWithValue(options.LeaseDuration.TotalSeconds);
            await resource.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return true;
    }

    public async Task<bool> FinishAsync(
        ClaimedRequest claimed, AttemptStatus status, string? error, CancellationToken ct = default,
        TimeSpan? retryDelay = null)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        int updated;
        await using (var attempt = new NpgsqlCommand("""
            UPDATE control.attempt
            SET status = $2, finished_at = now(), last_error = $3
            WHERE attempt_id = $1 AND status = 'running'
            """, conn, tx))
        {
            attempt.Parameters.AddWithValue(claimed.AttemptId);
            attempt.Parameters.AddWithValue(AttemptText(status));
            attempt.Parameters.AddWithValue((object?)error ?? DBNull.Value);
            updated = await attempt.ExecuteNonQueryAsync(ct);
        }

        if (updated == 0)
        {
            await tx.RollbackAsync(ct);
            return false;
        }

        await using (var resource = new NpgsqlCommand("""
            UPDATE control.resource SET owner_attempt_id = NULL, lease_until = NULL
            WHERE owner_attempt_id = $1
            """, conn, tx))
        {
            resource.Parameters.AddWithValue(claimed.AttemptId);
            await resource.ExecuteNonQueryAsync(ct);
        }

        var requestStatus = status switch
        {
            AttemptStatus.Succeeded => "succeeded",
            AttemptStatus.Canceled => "canceled",
            AttemptStatus.Interrupted => "queued",
            _ => "failed",
        };
        await using (var request = new NpgsqlCommand("""
            UPDATE control.request
            SET status = CASE WHEN $2 = 'queued' AND cancel_requested_at IS NOT NULL THEN 'canceled' ELSE $2 END,
                finished_at = CASE WHEN $2 <> 'queued' OR cancel_requested_at IS NOT NULL THEN now() ELSE finished_at END,
                next_eligible_at = CASE WHEN $2 = 'queued' AND cancel_requested_at IS NULL
                                       THEN now() + make_interval(secs => $4) END,
                last_error = $3
            WHERE request_id = $1 AND status IN ('running', 'cancel-requested')
            """, conn, tx))
        {
            request.Parameters.AddWithValue(claimed.RequestId);
            request.Parameters.AddWithValue(requestStatus);
            request.Parameters.AddWithValue((object?)error ?? DBNull.Value);
            request.Parameters.AddWithValue(retryDelay?.TotalSeconds ?? 0);
            await request.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return true;
    }

    public async Task<bool> IsCancelRequestedAsync(Guid requestId, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT cancel_requested_at IS NOT NULL FROM control.request WHERE request_id = $1", conn);
        cmd.Parameters.AddWithValue(requestId);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    public static string AttemptText(AttemptStatus status) => status switch
    {
        AttemptStatus.Running => "running",
        AttemptStatus.Succeeded => "succeeded",
        AttemptStatus.Failed => "failed",
        AttemptStatus.Interrupted => "interrupted",
        AttemptStatus.Canceled => "canceled",
        _ => "legacy-running",
    };
}
