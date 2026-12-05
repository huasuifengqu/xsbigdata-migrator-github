using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

public sealed record JobHealthIncidentView(
    Guid IncidentId, string JobKey, int SourceEpoch, string Reason, DateTimeOffset OpenedAt,
    DateTimeOffset? ResolvedAt, long AlertId);

public sealed class JobHealthAlerts(ControlDatabase database, JobHealthService health, TimeProvider clock)
{
    private const long ScanLock = 0x5853424A4F42484C;
    private sealed record Incident(Guid Id, int SourceEpoch, long AlertId, DateTime AlertAt, string Reason);

    public async Task<IReadOnlyList<JobHealthIncidentView>> ListIncidentsAsync(
        bool includeResolved, int limit, DateTimeOffset? beforeOpenedAt = null, Guid? beforeIncidentId = null,
        CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT i.incident_id, j.job_key, i.source_epoch, i.reason, i.opened_at, i.resolved_at, i.alert_id
            FROM control.job_health_incident i JOIN control.job j ON j.job_id = i.job_id
            WHERE ($1 OR i.resolved_at IS NULL)
              AND ($2::timestamptz IS NULL OR (i.opened_at, i.incident_id) < ($2, $3))
            ORDER BY i.opened_at DESC, i.incident_id DESC LIMIT $4
            """, conn);
        cmd.Parameters.AddWithValue(includeResolved);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.TimestampTz,
            Value = (object?)beforeOpenedAt ?? DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Uuid,
            Value = (object?)beforeIncidentId ?? DBNull.Value,
        });
        cmd.Parameters.AddWithValue(Math.Clamp(limit, 1, 100));
        var incidents = new List<JobHealthIncidentView>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            incidents.Add(new JobHealthIncidentView(row.GetGuid(0), row.GetString(1), row.GetInt32(2),
                row.GetString(3), row.GetFieldValue<DateTimeOffset>(4),
                row.IsDBNull(5) ? null : row.GetFieldValue<DateTimeOffset>(5), row.GetInt64(6)));
        }

        return incidents;
    }

    public async Task<IReadOnlyList<JobHealthDetail>?> ScanAsync(CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await using (var advisory = new NpgsqlCommand("SELECT pg_try_advisory_xact_lock($1)", conn, tx))
        {
            advisory.Parameters.AddWithValue(ScanLock);
            if (await advisory.ExecuteScalarAsync(ct) is not true)
            {
                return null;
            }
        }

        var now = clock.GetUtcNow();
        var alertTime = BeijingTime(now);
        var jobs = await health.ReadJobsAsync(conn, tx, now, ct);
        var active = new Dictionary<Guid, Incident>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT job_id, incident_id, source_epoch, alert_id, alert_occurred_at, reason
            FROM control.job_health_incident WHERE resolved_at IS NULL
            """, conn, tx))
        await using (var row = await cmd.ExecuteReaderAsync(ct))
        {
            while (await row.ReadAsync(ct))
            {
                active.Add(row.GetGuid(0), new(row.GetGuid(1), row.GetInt32(2), row.GetInt64(3), row.GetDateTime(4), row.GetString(5)));
            }
        }

        foreach (var job in jobs)
        {
            var incident = active.GetValueOrDefault(job.JobId);
            if (incident is not null && (job.Issue is null || incident.SourceEpoch != job.SourceEpoch))
            {
                var note = incident.SourceEpoch != job.SourceEpoch ? "源世代已变更"
                    : job.State == "disabled" ? "作业已停用"
                    : "作业已恢复";
                await ResolveAsync(conn, tx, job, incident, now, alertTime, note, ct);
                incident = null;
            }

            if (job.Issue is { } issue)
            {
                if (incident is null)
                {
                    var id = await WriteAlertAsync(conn, tx, job, alertTime, IssueText(issue), false, ct);
                    await using var insert = new NpgsqlCommand("""
                        INSERT INTO control.job_health_incident
                            (incident_id, job_id, source_epoch, opened_at, opened_reason, reason, alert_id, alert_occurred_at)
                        VALUES ($1, $2, $3, $4, $5, $5, $6, $7)
                        """, conn, tx);
                    insert.Parameters.AddWithValue(RequestId.New());
                    insert.Parameters.AddWithValue(job.JobId);
                    insert.Parameters.AddWithValue(job.SourceEpoch);
                    insert.Parameters.AddWithValue(now);
                    insert.Parameters.AddWithValue(issue);
                    insert.Parameters.AddWithValue(id);
                    insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, alertTime);
                    await insert.ExecuteNonQueryAsync(ct);
                }
                else if (incident.Reason != issue)
                {
                    await using var update = new NpgsqlCommand("UPDATE control.job_health_incident SET reason=$2 WHERE incident_id=$1", conn, tx);
                    update.Parameters.AddWithValue(incident.Id);
                    update.Parameters.AddWithValue(issue);
                    await update.ExecuteNonQueryAsync(ct);
                }
            }
        }

        await tx.CommitAsync(ct);
        return jobs;
    }

    private static async Task ResolveAsync(NpgsqlConnection conn, NpgsqlTransaction tx, JobHealthDetail job,
        Incident incident, DateTimeOffset now, DateTime at, string note, CancellationToken ct)
    {
        await using (var close = new NpgsqlCommand("""
            UPDATE public.alert_events SET resolved_at=$3 WHERE id=$1 AND occurred_at=$2
            """, conn, tx))
        {
            close.Parameters.AddWithValue(incident.AlertId);
            close.Parameters.AddWithValue(NpgsqlDbType.Timestamp, incident.AlertAt);
            close.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
            await close.ExecuteNonQueryAsync(ct);
        }

        var recoveryId = await WriteAlertAsync(conn, tx, job, at, $"【已恢复】{note}", true, ct);
        await using var resolve = new NpgsqlCommand("""
            UPDATE control.job_health_incident SET resolved_at=$2, recovery_alert_id=$3 WHERE incident_id=$1
            """, conn, tx);
        resolve.Parameters.AddWithValue(incident.Id);
        resolve.Parameters.AddWithValue(now);
        resolve.Parameters.AddWithValue(recoveryId);
        await resolve.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> WriteAlertAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        JobHealthDetail job, DateTime at, string note, bool recovered, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO public.alert_events
                (occurred_at, target_type, target_id, target_name, alert_type, content, notify_state, memo, resolved_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CASE WHEN $9 THEN $1 END)
            RETURNING id
            """, conn, tx);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        cmd.Parameters.AddWithValue(AlertContract.SyncTargetType);
        cmd.Parameters.AddWithValue(AlertContract.SyncTargetId);
        cmd.Parameters.AddWithValue(job.JobKey);
        cmd.Parameters.AddWithValue(AlertContract.SyncAlertType);
        cmd.Parameters.AddWithValue($"{job.JobKey}：{note}");
        cmd.Parameters.AddWithValue(AlertContract.SyncNotifyState);
        cmd.Parameters.AddWithValue($"sync-job:{job.JobId:D}");
        cmd.Parameters.AddWithValue(recovered);
        return (long)(await cmd.ExecuteScalarAsync(ct))!;
    }

    public static string IssueText(string issue) => issue switch
    {
        "failed" => "最近一次有效执行失败",
        "lagging" => "源位置领先已提交检查点",
        "overdue" => "超过预期调度周期，尚未成功同步",
        "source-stale" => "超过配置的源更新周期，未见实质变化",
        "paused" => "CDC 作业暂停，需核对可信位点",
        _ => issue,
    };

    private static DateTime BeijingTime(DateTimeOffset value) => value.ToOffset(TimeSpan.FromHours(8)).DateTime;
}
