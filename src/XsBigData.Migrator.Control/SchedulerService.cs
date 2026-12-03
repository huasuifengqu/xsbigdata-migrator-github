using Npgsql;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

/// <summary>
/// 定时合并(S1-05):同一作业最多一条待执行定时请求;调度指针推进与请求合并同事务。
/// 两个调度器并发扫描同一窗口时,行锁 + SKIP LOCKED + 部分唯一索引保证只覆盖一次。
/// </summary>
public sealed class SchedulerService(ControlDatabase database)
{
    public async Task<int> ScanDueAsync(DateTimeOffset now, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var due = new List<(Guid JobId, Guid RevisionId, DateTimeOffset NextDue, int Interval, string JobKey, string Kind, string? SourceTable)>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT p.job_id, p.revision_id, p.next_due_at, j.interval_seconds, j.job_key, j.kind, j.source_table
            FROM control.schedule_pointer p
            JOIN control.job j ON j.job_id = p.job_id
            WHERE j.enabled AND p.next_due_at <= $1
            ORDER BY p.next_due_at
            FOR UPDATE OF p SKIP LOCKED
            LIMIT 50
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue(now);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                due.Add((reader.GetGuid(0), reader.GetGuid(1), reader.GetFieldValue<DateTimeOffset>(2),
                    reader.GetInt32(3), reader.GetString(4), reader.GetString(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6)));
            }
        }

        foreach (var item in due)
        {
            Guid requestId;
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO control.request
                    (request_id, job_id, revision_id, trigger_source, caller_id, idempotency_key,
                     parameter_fingerprint, params, status, scheduled_window_start, scheduled_window_end)
                VALUES ($1, $2, $3, 'schedule', 'scheduler', NULL, '', '{}'::jsonb, 'queued', $4, $5)
                ON CONFLICT (job_id) WHERE trigger_source = 'schedule' AND status = 'queued'
                DO UPDATE SET
                    scheduled_window_start = LEAST(control.request.scheduled_window_start, EXCLUDED.scheduled_window_start),
                    scheduled_window_end = GREATEST(control.request.scheduled_window_end, EXCLUDED.scheduled_window_end)
                RETURNING request_id
                """, conn, tx))
            {
                insert.Parameters.AddWithValue(RequestId.New());
                insert.Parameters.AddWithValue(item.JobId);
                insert.Parameters.AddWithValue(item.RevisionId);
                insert.Parameters.AddWithValue(item.NextDue);
                insert.Parameters.AddWithValue(now);
                requestId = (Guid)(await insert.ExecuteScalarAsync(ct))!;
            }

            var resourceKey = ResourceKeys.ForJob(new JobSnapshot(
                item.JobId, item.JobKey, item.Kind, true, item.Interval, "auto", item.SourceTable,
                item.RevisionId, 1, null));
            await using (var resource = new NpgsqlCommand("""
                INSERT INTO control.resource (resource_key, display_name) VALUES ($1, $1)
                ON CONFLICT (resource_key) DO NOTHING
                """, conn, tx))
            {
                resource.Parameters.AddWithValue(resourceKey);
                await resource.ExecuteNonQueryAsync(ct);
            }

            await using (var link = new NpgsqlCommand("""
                INSERT INTO control.request_resource (request_id, resource_key, seq)
                VALUES ($1, $2, 1) ON CONFLICT DO NOTHING
                """, conn, tx))
            {
                link.Parameters.AddWithValue(requestId);
                link.Parameters.AddWithValue(resourceKey);
                await link.ExecuteNonQueryAsync(ct);
            }

            await using (var pointer = new NpgsqlCommand("""
                UPDATE control.schedule_pointer
                SET revision_id = $3,
                    next_due_at = $2 + make_interval(secs => $4),
                    last_window_start = $5,
                    last_window_end = $2,
                    updated_at = now()
                WHERE job_id = $1
                """, conn, tx))
            {
                pointer.Parameters.AddWithValue(item.JobId);
                pointer.Parameters.AddWithValue(now);
                pointer.Parameters.AddWithValue(item.RevisionId);
                pointer.Parameters.AddWithValue(item.Interval);
                pointer.Parameters.AddWithValue(item.NextDue);
                await pointer.ExecuteNonQueryAsync(ct);
            }
        }

        await tx.CommitAsync(ct);
        return due.Count;
    }
}
