using System.Globalization;
using Npgsql;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Control;

public sealed record JobHealthDetail(
    Guid JobId, string JobKey, string Kind, int SourceEpoch, string? SourceTable, string State, string? Issue,
    bool Scheduled, int IntervalSeconds, DateTimeOffset? LastAttemptAt, string? LastAttemptStatus, Guid? LastRequestId,
    DateTimeOffset? LastSuccessAt, DateTimeOffset? LastChangedAt, string? SourcePosition, string? Checkpoint,
    long? Backlog, string? BacklogUnit, DateTimeOffset? OldestQueuedAt, int ConsecutiveFailures, string? LastError);

public sealed record WorkerHealth(string Kind, string Status, DateTimeOffset? LastHeartbeatAt);

public sealed record JobHealthReport(bool DatabaseReady, DateTimeOffset ObservedAt,
    IReadOnlyList<JobHealthDetail> Jobs, IReadOnlyList<WorkerHealth> Workers)
{
    public string Status => !DatabaseReady ? "unhealthy" : Jobs.Any(job => job.Issue is not null) ? "degraded" : "healthy";
}

public sealed class JobHealthService(ControlDatabase database, ControlOptions options, TimeProvider clock)
{
    public const int RequiredSchemaVersion = 13;

    public async Task<JobHealthReport> ProbeAsync(bool includeJobs, CancellationToken ct = default)
    {
        var now = clock.GetUtcNow();
        if (!string.IsNullOrWhiteSpace(database.ConnectionString))
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            deadline.CancelAfter(TimeSpan.FromSeconds(options.HealthProbeTimeoutSeconds));
            try
            {
                await using var conn = await database.OpenAsync(deadline.Token);
                await using var version = new NpgsqlCommand("SELECT COALESCE(max(version), 0) FROM control.schema_migration", conn);
                if (await version.ExecuteScalarAsync(deadline.Token) is int current && current >= RequiredSchemaVersion)
                {
                    if (!includeJobs)
                    {
                        return new(true, now, [], []);
                    }

                    var jobs = await ReadJobsAsync(conn, null, now, deadline.Token);
                    var workers = await ReadWorkersAsync(conn, now, deadline.Token);
                    return new(true, now, jobs, workers);
                }
            }
            catch (Exception ex) when (ex is NpgsqlException or TimeoutException
                || (ex is OperationCanceledException && deadline.IsCancellationRequested && !ct.IsCancellationRequested))
            {
                // 匿名探针只暴露状态；数据库异常、指令和连接参数保持在服务端。
            }
        }

        return new(false, now, [], []);
    }

    internal async Task<IReadOnlyList<JobHealthDetail>> ReadJobsAsync(NpgsqlConnection conn,
        NpgsqlTransaction? tx, DateTimeOffset now, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(JobsSql, conn, tx);
        cmd.Parameters.AddWithValue(now);
        var jobs = new List<JobHealthDetail>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            var key = row.GetString(1);
            var kind = row.GetString(2);
            var scheduled = row.GetBoolean(6);
            var interval = row.GetInt32(7);
            var lastSuccess = Optional<DateTimeOffset>(row, 20);
            var lastChange = Optional<DateTimeOffset>(row, 24);
            var sourceMax = Optional<long>(row, 25);
            var cursor = Optional<long>(row, 26);
            var cdcPolicy = Text(row, 28);
            var remainingBytes = Optional<long>(row, 33);
            var backlog = cdcPolicy == "cdc" ? remainingBytes
                : sourceMax is { } max ? Math.Max(0, max - Math.Max(0, cursor ?? 0)) : null;
            var unit = backlog is null ? null : cdcPolicy == "cdc" ? "bytes" : "source-keys";
            var checkpoints = Text(row, 27);
            var source = ToPosition(Text(row, 29), Optional<long>(row, 30))
                ?? sourceMax?.ToString(CultureInfo.InvariantCulture) ?? Text(row, 35)
                ?? (Optional<DateTimeOffset>(row, 34) is { } snapshot ? $"快照 {snapshot:O}" : null);
            var checkpoint = ToPosition(Text(row, 31), Optional<long>(row, 32)) ?? checkpoints;
            var assessment = HealthEvaluator.Evaluate(new JobHealthInput(
                Disabled: row.GetBoolean(5) && kind is ("mirror" or "sensor-pipeline"),
                Scheduled: scheduled, Paused: cdcPolicy == "paused",
                ActivatedAt: row.GetFieldValue<DateTimeOffset>(8), IntervalSeconds: interval, FirstDueAt: Optional<DateTimeOffset>(row, 9),
                LastSuccessAt: lastSuccess, FirstSuccessAt: Optional<DateTimeOffset>(row, 19), LastChangeAt: lastChange,
                LastSuccessChanged: row.GetBoolean(21), LastOutcome: Text(row, 18), LastFinishedStatus: Text(row, 16),
                Activity: Text(row, 11), Backlog: backlog, ExpectedUpdateSeconds: options.ExpectedUpdateSeconds.GetValueOrDefault(key), Now: now));
            var error = Text(row, 15) ?? Text(row, 17);
            jobs.Add(new(row.GetGuid(0), key, kind, row.GetInt32(3), Text(row, 4), assessment.State, assessment.Issue,
                scheduled, interval, Optional<DateTimeOffset>(row, 12), Text(row, 13), Optional<Guid>(row, 14),
                lastSuccess, lastChange, source, checkpoint, backlog, unit, Optional<DateTimeOffset>(row, 10),
                row.GetInt32(22), error is null ? null : ExceptionRedactor.Redact(error)));
        }

        return jobs;
    }

    private static async Task<WorkerHealth[]> ReadWorkersAsync(NpgsqlConnection conn, DateTimeOffset now, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT max(heartbeat_at) FILTER (WHERE kind='etl'), max(heartbeat_at) FILTER (WHERE kind='relay')
            FROM control.worker_instance WHERE kind IN ('etl','relay')
            """, conn);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        return [Describe("etl", Optional<DateTimeOffset>(row, 0)), Describe("relay", Optional<DateTimeOffset>(row, 1))];

        WorkerHealth Describe(string kind, DateTimeOffset? heartbeat) => new(kind,
            heartbeat is null ? "not-seen" : (now - heartbeat.Value).TotalSeconds > 35 ? "stale" : "healthy", heartbeat);
    }

    private static string? ToPosition(string? file, long? position) =>
        file is null || position is null ? null : FormattableString.Invariant($"{file}:{position.Value}");

    private static T? Optional<T>(NpgsqlDataReader reader, int index) where T : struct =>
        reader.IsDBNull(index) ? null : reader.GetFieldValue<T>(index);

    private static string? Text(NpgsqlDataReader reader, int index) => reader.IsDBNull(index) ? null : reader.GetString(index);

    private const string JobsSql = """
        SELECT j.job_id, j.job_key, j.kind, rev.source_epoch, j.source_table, NOT j.enabled OR NOT j.selected,
               j.enabled AND j.selected AND schedule.job_id IS NOT NULL, j.interval_seconds, rev.created_at,
               COALESCE(backlog.first_window, schedule.last_window_start, schedule.next_due_at), backlog.oldest,
               active.activity, COALESCE(attempt.started_at, legacy.started_at), COALESCE(attempt.status, legacy.status),
               COALESCE(attempt.request_id, terminal.request_id), attempt.last_error, terminal.status, terminal.last_error,
               outcome.status, success.first_at, COALESCE(success.last_at, legacy.finished_at), COALESCE(success.changed, false),
               failures.count, success.request_id, changes.last_at, observed.scan_upper, checkpoint.incremental, checkpoint.positions,
               cdc.policy, cdc.observed_file, cdc.observed_position, cdc.log_file, cdc.log_position, cdc.remaining_bytes,
               snapshot.published_at, history.positions
        FROM control.job j
        JOIN control.job_revision rev ON rev.revision_id=j.active_revision_id
        LEFT JOIN control.schedule_pointer schedule ON schedule.job_id=j.job_id AND schedule.revision_id=rev.revision_id
        LEFT JOIN LATERAL (
            SELECT min(r.created_at) FILTER (WHERE r.status='queued') AS oldest,
                   min(r.scheduled_window_start) FILTER (WHERE r.revision_id=rev.revision_id) AS first_window
            FROM control.request r WHERE r.job_id=j.job_id AND
                (r.status='queued' OR (r.revision_id=rev.revision_id AND r.trigger_source='schedule'))
        ) backlog ON true
        LEFT JOIN LATERAL (
            SELECT CASE WHEN r.status='cancel-requested' THEN 'cancel-requested'
                WHEN r.status='running' AND NOT EXISTS (
                    SELECT FROM control.attempt a WHERE a.request_id=r.request_id AND a.status='running' AND a.lease_until>$1)
                    THEN 'retrying'
                WHEN r.status='queued' AND r.last_error IS NOT NULL THEN 'retrying' ELSE r.status END AS activity
            FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch
                AND r.status IN ('queued','running','cancel-requested')
            ORDER BY (r.status<>'queued') DESC, r.created_at, r.request_id LIMIT 1
        ) active ON true
        LEFT JOIN LATERAL (
            SELECT a.started_at, a.status, a.request_id, a.last_error
            FROM control.request r JOIN control.job_revision rr USING (revision_id) JOIN control.attempt a USING (request_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch
            ORDER BY a.started_at DESC, a.attempt_id DESC LIMIT 1
        ) attempt ON true
        LEFT JOIN LATERAL (
            SELECT s.started_at, s.status,
                (SELECT max(l.finished_at) FROM control.legacy_run l WHERE l.job_id=j.job_id AND l.status='succeeded') AS finished_at
            FROM control.legacy_run s WHERE s.job_id=j.job_id AND rev.source_epoch=1
            ORDER BY s.started_at DESC NULLS LAST, s.legacy_run_id DESC LIMIT 1
        ) legacy ON true
        LEFT JOIN LATERAL (
            SELECT r.request_id, r.status, r.last_error
            FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch AND r.finished_at IS NOT NULL
            ORDER BY r.finished_at DESC, r.request_id DESC LIMIT 1
        ) terminal ON true
        LEFT JOIN LATERAL (
            SELECT r.status FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch
                AND r.finished_at IS NOT NULL AND r.status IN ('succeeded','failed')
            ORDER BY r.finished_at DESC, r.request_id DESC LIMIT 1
        ) outcome ON true
        LEFT JOIN LATERAL (
            SELECT r.request_id, r.finished_at AS last_at, min(r.finished_at) OVER () AS first_at,
                EXISTS (SELECT FROM control.batch_plan p JOIN control.batch_commit b USING (batch_id)
                    LEFT JOIN control.mirror_snapshot s USING (batch_id)
                    WHERE p.request_id=r.request_id AND
                        b.inserted_rows+b.updated_rows+b.quarantined_rows+COALESCE(s.deleted_rows,0)>0) AS changed
            FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch AND r.finished_at IS NOT NULL AND r.status='succeeded'
            ORDER BY r.finished_at DESC, r.request_id DESC LIMIT 1
        ) success ON true
        LEFT JOIN LATERAL (
            SELECT count(*)::int FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch AND r.status='failed'
                AND r.finished_at IS NOT NULL AND (success.last_at IS NULL OR (r.finished_at,r.request_id)>(success.last_at,success.request_id))
        ) failures ON true
        LEFT JOIN LATERAL (
            SELECT max(b.committed_at) AS last_at
            FROM control.request r JOIN control.batch_plan p USING (request_id) JOIN control.batch_commit b USING (batch_id)
            LEFT JOIN control.mirror_snapshot s USING (batch_id)
            WHERE r.job_id=j.job_id AND p.source_epoch=rev.source_epoch AND
                b.inserted_rows+b.updated_rows+b.quarantined_rows+COALESCE(s.deleted_rows,0)>0
        ) changes ON true
        LEFT JOIN LATERAL (
            SELECT r.scan_upper FROM control.request r JOIN control.job_revision rr USING (revision_id)
            WHERE r.job_id=j.job_id AND rr.source_epoch=rev.source_epoch AND r.scan_upper IS NOT NULL
            ORDER BY r.created_at DESC, r.request_id DESC LIMIT 1
        ) observed ON true
        LEFT JOIN LATERAL (
            SELECT max(c.cursor_value) FILTER (WHERE c.segment IN ('default','live')) AS incremental,
                   string_agg(c.segment || ': ' || c.cursor_value, ' / ' ORDER BY c.segment) AS positions
            FROM control.checkpoint c WHERE c.source_epoch=rev.source_epoch AND
                (c.job_id=j.job_id OR (j.job_key='$history' AND c.checkpoint_key IN ('$history/front/default','$history/copy2/default')))
        ) checkpoint ON true
        LEFT JOIN control.mirror_cdc_state cdc ON cdc.job_id=j.job_id AND cdc.source_epoch=rev.source_epoch
        LEFT JOIN LATERAL (
            SELECT s.published_at FROM control.mirror_snapshot s
            WHERE s.job_id=j.job_id AND s.source_epoch=rev.source_epoch ORDER BY s.published_at DESC LIMIT 1
        ) snapshot ON true
        LEFT JOIN LATERAL (
            SELECT string_agg((CASE h.step_no WHEN 2 THEN 'front' ELSE 'copy2' END) || ': ' || h.scan_upper,
                ' / ' ORDER BY h.step_no) AS positions
            FROM control.history_scan h WHERE h.request_id=success.request_id
        ) history ON j.kind='history'
        ORDER BY j.job_key
        """;
}
