using System.Data;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Control;

public sealed record CutoverFence(string Database, IReadOnlyList<string> LoginRoles);
public sealed record LegacyRollbackResult(int Jobs, int Users, int Audits, int Watermarks);

/// <summary>维护窗口里的写入隔离检查和兼容旧版交接。数据库登录态的切换由运维单独执行。</summary>
public sealed class EtlCutoverService(ControlDatabase database)
{
    public async Task CheckAsync(CutoverFence fence, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        await tx.CommitAsync(ct);
    }

    public async Task<string> ExportAsync(CutoverFence fence, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT jsonb_pretty(jsonb_build_object(
                'database', current_database(),
                'frozenLoginRoles', $1::text[],
                'schemaVersion', (SELECT max(version) FROM control.schema_migration),
                'jobs', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('jobKey', j.job_key, 'kind', j.kind, 'selected', j.selected,
                               'enabled', r.enabled, 'intervalSeconds', r.interval_seconds, 'mode', r.mode,
                               'sourceTable', r.source_table, 'sourceEpoch', r.source_epoch, 'revision', r.revision_no)
                               ORDER BY j.job_key)
                    FROM control.job j JOIN control.job_revision r ON r.revision_id=j.active_revision_id
                ), '[]'::jsonb),
                'users', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('userId',user_id,'username',username,'role',role,
                               'locked',COALESCE(lockout_until > now(),false)) ORDER BY username) FROM control.app_user
                ), '[]'::jsonb),
                'audits', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('auditId',audit_id,'legacyAuditId',legacy_audit_id,
                               'userId',user_id,'action',action,'createdAt',created_at) ORDER BY audit_id)
                    FROM control.audit_log
                ), '[]'::jsonb),
                'checkpoints', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('jobKey',j.job_key,'checkpointKey',c.checkpoint_key,
                        'sourceEpoch',c.source_epoch,'segment',c.segment,'projection',c.projection,'cursor',c.cursor_value)
                        ORDER BY c.checkpoint_key)
                    FROM control.checkpoint c JOIN control.job j USING(job_id)
                ), '[]'::jsonb),
                'cdc', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('jobKey',j.job_key,'epoch',s.source_epoch,'policy',s.policy,
                               'logFile',s.log_file,'logPosition',s.log_position,'disposition','retain-for-forward')
                               ORDER BY j.job_key,s.source_epoch)
                    FROM control.mirror_cdc_state s JOIN control.job j USING(job_id)
                ), '[]'::jsonb),
                'snapshots', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('jobKey',j.job_key,'batchId',s.batch_id,'epoch',s.source_epoch,
                               'publishedAt',s.published_at,'disposition','retain-for-forward') ORDER BY s.published_at,s.batch_id)
                    FROM control.mirror_snapshot s JOIN control.job j USING(job_id) WHERE s.operation='snapshot'
                ), '[]'::jsonb),
                'unfinishedRequests', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object('requestId',q.request_id,'jobKey',j.job_key,'status',q.status,
                                'triggerSource',q.trigger_source,'revision',r.revision_no,'sourceEpoch',r.source_epoch,
                                'parentRequestId',q.parent_request_id,'position',q.group_position,
                                'scanUpper',q.scan_upper,'legacyDisposition','requires-operator-disposition',
                                'forwardDisposition','retain-original-request',
                                'attempts',COALESCE((SELECT jsonb_agg(jsonb_build_object('attemptId',a.attempt_id,
                                  'attemptNo',a.attempt_no,'status',a.status) ORDER BY a.attempt_no)
                                  FROM control.attempt a WHERE a.request_id=q.request_id),'[]'::jsonb),
                                'committedBatches',COALESCE((SELECT jsonb_agg(jsonb_build_object('batchId',b.batch_id,
                                   'step',p.step_no,'sequence',p.seq_no,'inputFrom',p.input_from,'inputTo',p.input_to,
                                   'checkpointAfter',b.checkpoint_after) ORDER BY p.step_no,p.seq_no)
                                   FROM control.batch_plan p JOIN control.batch_commit b USING(batch_id)
                                   WHERE p.request_id=q.request_id),'[]'::jsonb))
                                   ORDER BY q.created_at,q.request_id)
                    FROM control.request q JOIN control.job j USING(job_id)
                    JOIN control.job_revision r ON r.revision_id=q.revision_id
                    WHERE q.status IN ('queued','running','cancel-requested')
                ), '[]'::jsonb)))
            """, conn, tx);
        cmd.Parameters.AddWithValue(fence.LoginRoles.ToArray());
        var json = (string)(await cmd.ExecuteScalarAsync(ct))!;
        await tx.CommitAsync(ct);
        return json;
    }

    public async Task<int> ConfirmLegacyStoppedAsync(CutoverFence fence, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        await using var cmd = new NpgsqlCommand("""
            WITH stopped AS (
                UPDATE control.legacy_run SET status='interrupted',confirmed_stopped_at=now(),finished_at=now()
                WHERE status='legacy-running'
                RETURNING legacy_run_id,job_key
            ), updated AS (
                UPDATE legacy_mirror.etl_sync_runs r
                SET status='interrupted',finished_at=now() AT TIME ZONE 'Asia/Shanghai',
                    error='S3-01: 已核实旧写入方退出，保留已提交批次'
                FROM stopped s WHERE r.id=s.legacy_run_id AND r.job_key=s.job_key AND r.status='running'
                RETURNING r.id
            )
            SELECT (SELECT count(*) FROM stopped)::int
            """, conn, tx);
        var count = (int)(await cmd.ExecuteScalarAsync(ct))!;
        await tx.CommitAsync(ct);
        return count;
    }

    public async Task<IReadOnlyList<string>> TransferMirrorOwnersAsync(
        CutoverFence fence, string owner, IReadOnlyCollection<string> tables, CancellationToken ct = default)
    {
        if (!fence.LoginRoles.Contains(owner, StringComparer.Ordinal) || tables.Count == 0 ||
            tables.Any(string.IsNullOrWhiteSpace) || tables.Distinct(StringComparer.Ordinal).Count() != tables.Count)
        {
            throw new ControlException(ControlErrors.Invalid, "镜像表清单不可为空、重复，所有者必须是已冻结的登录身份");
        }

        using var quote = new NpgsqlCommandBuilder();
        var ownerSql = quote.QuoteIdentifier(owner);
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        var changed = new List<string>();
        foreach (var table in tables)
        {
            var published = $"legacy_mirror.{MirrorSync.Guard(table)}";
            var staging = $"legacy_mirror.{MirrorSync.StagingTable(table)}";
            foreach (var relation in new[] { published, staging })
            {
                await using var find = new NpgsqlCommand("""
                    SELECT relkind='r' FROM pg_class WHERE oid=to_regclass($1)
                    """, conn, tx);
                find.Parameters.AddWithValue(relation);
                var found = await find.ExecuteScalarAsync(ct);
                if (found is null && relation == staging) { continue; }
                if (found is not true)
                {
                    throw new ControlException(ControlErrors.NeedsReconciliation, $"目标不存在或不是普通镜像表 {relation}");
                }

                await using var transfer = new NpgsqlCommand($"ALTER TABLE {relation} OWNER TO {ownerSql}", conn, tx);
                await transfer.ExecuteNonQueryAsync(ct);
                changed.Add(relation);
            }
        }
        await tx.CommitAsync(ct);
        return changed;
    }

    public async Task<bool> RecordLegacyContinuationAsync(
        CutoverFence fence, Guid requestId, long legacyRunId, CancellationToken ct = default)
    {
        var note = $"兼容旧版已续接，旧运行 ID {legacyRunId}；保留新执行器已提交批次";
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        await using var cmd = new NpgsqlCommand("""
            WITH covered AS (
                SELECT q.request_id
                FROM control.request q JOIN control.job j USING(job_id)
                JOIN control.job_revision revision ON revision.revision_id=q.revision_id
                JOIN legacy_mirror.etl_sync_runs legacy ON legacy.job_key=j.job_key AND legacy.id=$2
                WHERE q.request_id=$1 AND q.parent_request_id IS NULL AND q.group_position IS NULL
                  AND q.status IN ('queued','running','cancel-requested')
                  AND q.scan_upper IS NOT NULL AND j.kind='mirror' AND revision.source_epoch=1
                  AND revision.mode='incremental' AND j.job_key='mirror/' || revision.source_table
                  AND legacy.status='success' AND legacy.watermark_after >= q.scan_upper
                  AND legacy.watermark_before = (
                      SELECT max(b.checkpoint_after) FROM control.batch_plan p
                      JOIN control.batch_commit b USING(batch_id) WHERE p.request_id=q.request_id)
            ), canceled AS (
                UPDATE control.request q SET status='canceled',cancel_requested_at=now(),finished_at=now(),
                    last_error=$3,updated_at=now() FROM covered WHERE q.request_id=covered.request_id
                RETURNING q.request_id
            ), interrupted AS (
                UPDATE control.attempt a SET status='interrupted',finished_at=now(),last_error=$3
                FROM canceled WHERE a.request_id=canceled.request_id AND a.status='running'
                RETURNING a.attempt_id
            ), released AS (
                UPDATE control.resource r SET owner_attempt_id=NULL,lease_until=NULL,updated_at=now()
                FROM interrupted WHERE r.owner_attempt_id=interrupted.attempt_id
            )
            INSERT INTO control.audit_log(action,detail)
            SELECT '兼容旧版续接',jsonb_build_object('requestId',request_id,'legacyRunId',$2::bigint)::text FROM canceled
            """, conn, tx);
        cmd.Parameters.AddWithValue(requestId);
        cmd.Parameters.AddWithValue(legacyRunId);
        cmd.Parameters.AddWithValue(note);
        var changed = await cmd.ExecuteNonQueryAsync(ct) == 1;
        if (!changed)
        {
            await using var prior = new NpgsqlCommand(
                "SELECT EXISTS (SELECT FROM control.request WHERE request_id=$1 AND status='canceled' AND last_error=$2)", conn, tx);
            prior.Parameters.AddWithValue(requestId);
            prior.Parameters.AddWithValue(note);
            if (await prior.ExecuteScalarAsync(ct) is not true)
            {
                throw new ControlException(ControlErrors.NeedsReconciliation, "旧运行与原增量请求的作业或水位区间不匹配");
            }
        }
        await tx.CommitAsync(ct);
        return changed;
    }

    public async Task<LegacyRollbackResult> PrepareRollbackAsync(
        CutoverFence fence, string sqlitePath, IReadOnlyCollection<Guid> retainedRequests, CancellationToken ct = default)
    {
        var output = Path.GetFullPath(sqlitePath);
        if (File.Exists(output) || Directory.Exists(output))
        {
            throw new ControlException(ControlErrors.Conflict, "回退 SQLite 输出已存在，请提供新的文件名");
        }

        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct);
        await VerifyFenceAsync(conn, tx, fence, ct);
        await VerifyRollbackAsync(conn, tx, retainedRequests, ct);
        var stage = Path.Combine(Path.GetDirectoryName(output)!, $".rollback-{Guid.NewGuid():N}.db");
        try
        {
            var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
            if (!OperatingSystem.IsWindows())
            {
                options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
            }
            using (new FileStream(stage, options)) { }

            var counts = await WriteSqliteAsync(conn, tx, stage, ct);
            await using var sync = new NpgsqlCommand("""
                INSERT INTO legacy_mirror.etl_sync_state (job_key,last_id,last_run_at,sync_mode)
                SELECT j.job_key,c.cursor_value,c.updated_at AT TIME ZONE 'Asia/Shanghai','incremental'
                FROM control.checkpoint c JOIN control.job j USING(job_id)
                JOIN control.job_revision r ON r.revision_id=j.active_revision_id
                WHERE c.source_epoch=1 AND r.source_epoch=1 AND c.projection='default' AND r.mode='incremental' AND
                     ((j.kind='mirror' AND j.job_key='mirror/' || r.source_table AND c.segment='default') OR
                      (j.kind='sensor-pipeline' AND j.job_key='$sensorReadings' AND c.segment='live'))
                ON CONFLICT(job_key) DO UPDATE
                    SET last_id=EXCLUDED.last_id,last_run_at=EXCLUDED.last_run_at,sync_mode=EXCLUDED.sync_mode
                """, conn, tx);
            var watermarks = await sync.ExecuteNonQueryAsync(ct);
            await tx.CommitAsync(ct);
            File.Move(stage, output);
            return new LegacyRollbackResult(counts.Jobs, counts.Users, counts.Audits, watermarks);
        }
        finally
        {
            File.Delete(stage);
        }
    }

    internal static async Task VerifyFenceAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, CutoverFence fence, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(fence.Database) || fence.LoginRoles.Count < 2 ||
            fence.LoginRoles.Any(string.IsNullOrWhiteSpace) ||
            fence.LoginRoles.Distinct(StringComparer.Ordinal).Count() != fence.LoginRoles.Count)
        {
            throw new ControlException(ControlErrors.Invalid, "请提供目标库名和至少两个不同的旧／新写入登录角色");
        }

        await using var cmd = new NpgsqlCommand("""
            SELECT current_database() = $1,
                   pg_try_advisory_xact_lock($3),
                   ARRAY(SELECT name FROM unnest($2::text[]) name
                         WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=name
                             AND NOT (rolcanlogin OR rolsuper OR rolreplication OR rolbypassrls OR rolcreaterole))),
                   ARRAY(SELECT usename || ':' || pid || ':' || COALESCE(state,'?') ||
                                CASE WHEN xact_start IS NULL THEN '' ELSE ':transaction' END
                         FROM pg_stat_activity WHERE usename=ANY($2) AND backend_type='client backend'),
                   ARRAY(SELECT owner || ':' || gid FROM pg_prepared_xacts WHERE database=current_database()),
                   ARRAY(SELECT login.rolname || '->' || frozen.rolname
                         FROM pg_roles login CROSS JOIN pg_roles frozen
                         WHERE login.rolcanlogin AND NOT login.rolsuper AND frozen.rolname=ANY($2)
                           AND pg_has_role(login.oid,frozen.oid,'MEMBER'))
            """, conn, tx);
        cmd.Parameters.AddWithValue(fence.Database);
        cmd.Parameters.AddWithValue(fence.LoginRoles.ToArray());
        cmd.Parameters.AddWithValue(SyncDaemonService.DaemonLockKey);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct) || !reader.GetBoolean(0))
        {
            throw new ControlException(ControlErrors.Invalid, "连接库名与 --database 不一致");
        }

        var issues = new List<string>();
        if (!reader.GetBoolean(1)) { issues.Add("原 ETL 全局锁仍被持有"); }
        issues.AddRange(reader.GetFieldValue<string[]>(2).Select(role => $"角色未冻结或不是专用登录身份 {role}"));
        issues.AddRange(reader.GetFieldValue<string[]>(3).Select(session => $"现存会话 {session}"));
        issues.AddRange(reader.GetFieldValue<string[]>(4).Select(xact => $"未决两阶段事务 {xact}"));
        issues.AddRange(reader.GetFieldValue<string[]>(5).Select(alias => $"仍可通过其他登录身份使用冻结角色 {alias}"));
        if (issues.Count > 0)
        {
            throw new ControlException(ControlErrors.Conflict, string.Join("；", issues));
        }
    }

    private static async Task VerifyRollbackAsync(NpgsqlConnection conn, NpgsqlTransaction tx,
        IReadOnlyCollection<Guid> retained, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT 'CDC ' || j.job_key FROM control.mirror_cdc_state s JOIN control.job j USING(job_id)
            UNION
            SELECT '已发布快照 ' || j.job_key FROM control.mirror_snapshot s JOIN control.job j USING(job_id)
                WHERE s.operation='snapshot'
            UNION
            SELECT '无法按旧作业配置表达 ' || j.job_key FROM control.job j
                JOIN control.job_revision r ON r.revision_id=j.active_revision_id WHERE j.selected AND NOT (
                    r.source_epoch=1 AND ((j.kind='mirror' AND j.job_key='mirror/' || r.source_table) IS TRUE
                    OR (j.kind='sensor-pipeline' AND j.job_key='$sensorReadings')))
            UNION
            SELECT '无法回写的检查点 ' || c.checkpoint_key FROM control.checkpoint c JOIN control.job j USING(job_id)
                JOIN control.job_revision r ON r.revision_id=j.active_revision_id WHERE NOT (
                    c.source_epoch=1 AND r.source_epoch=1 AND c.projection='default' AND r.mode='incremental' AND
                   ((j.kind='mirror' AND j.job_key='mirror/' || r.source_table AND c.segment='default') IS TRUE OR
                    (j.kind='sensor-pipeline' AND j.job_key='$sensorReadings' AND c.segment='live')))
            UNION
            SELECT '回退会降低旧水位 ' || c.checkpoint_key FROM control.checkpoint c JOIN control.job j USING(job_id)
                JOIN legacy_mirror.etl_sync_state s ON s.job_key=j.job_key WHERE s.last_id>c.cursor_value
            UNION
            SELECT '待核对旧运行 ' || legacy_run_id FROM control.legacy_run WHERE status='legacy-running'
            UNION
            SELECT '旧运行仍未终结 ' || id FROM legacy_mirror.etl_sync_runs WHERE status='running'
            UNION
            SELECT '旧 daemon 的作业清单为空，将触发默认配置播种' WHERE NOT EXISTS (SELECT FROM control.job WHERE selected)
            UNION
            SELECT '未交接请求 ' || request_id FROM control.request
                WHERE status IN ('queued','running','cancel-requested') AND NOT request_id=ANY($1)
            UNION
            SELECT '保留编号已变化 ' || id FROM unnest($1::uuid[]) id
                WHERE NOT EXISTS (SELECT FROM control.request WHERE request_id=id AND status IN ('queued','running','cancel-requested'))
            ORDER BY 1
            """, conn, tx);
        cmd.Parameters.AddWithValue(retained.ToArray());
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var blockers = new List<string>();
        while (await reader.ReadAsync(ct)) { blockers.Add(reader.GetString(0)); }
        if (blockers.Count > 0)
        {
            throw new ControlException(ControlErrors.NeedsReconciliation, string.Join("；", blockers));
        }
    }

    private static async Task<(int Jobs, int Users, int Audits)> WriteSqliteAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, string path, CancellationToken ct)
    {
        var sqlite = new SqliteConnectionStringBuilder { DataSource = path, Pooling = false, Mode = SqliteOpenMode.ReadWrite };
        var options = new DbContextOptionsBuilder<MigratorDbContext>().UseSqlite(sqlite.ConnectionString).Options;
        await using var target = new MigratorDbContext(options);
        await target.Database.EnsureCreatedAsync(ct);
        await using (var cmd = new NpgsqlCommand("""
            SELECT j.job_key,j.kind,r.source_table,r.enabled,r.interval_seconds,r.mode,j.note,
                   r.created_by,r.created_at AT TIME ZONE 'Asia/Shanghai'
            FROM control.job j JOIN control.job_revision r ON r.revision_id=j.active_revision_id
            WHERE j.selected ORDER BY j.job_key
            """, conn, tx))
        await using (var rows = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rows.ReadAsync(ct))
            {
                target.SyncJobs.Add(new SyncJobEntity
                {
                    Key = rows.GetString(0), Kind = rows.GetString(1), SourceTable = rows.IsDBNull(2) ? null : rows.GetString(2),
                    Enabled = rows.GetBoolean(3), IntervalSeconds = rows.GetInt32(4), Mode = rows.GetString(5),
                    Note = rows.IsDBNull(6) ? null : rows.GetString(6), UpdatedBy = rows.GetString(7), UpdatedAt = rows.GetDateTime(8),
                });
            }
        }

        await using (var cmd = new NpgsqlCommand("""
            SELECT user_id,username,display_name,password_hash,role,failed_login_count,
                   lockout_until AT TIME ZONE 'Asia/Shanghai',created_at AT TIME ZONE 'Asia/Shanghai'
            FROM control.app_user ORDER BY user_id
            """, conn, tx))
        await using (var rows = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rows.ReadAsync(ct))
            {
                target.Users.Add(new User
                {
                    Id = rows.GetGuid(0), Username = rows.GetString(1), DisplayName = rows.GetString(2),
                    PasswordHash = rows.GetString(3), Role = rows.GetString(4), FailedLoginCount = rows.GetInt32(5),
                    LockoutUntil = rows.IsDBNull(6) ? null : rows.GetDateTime(6), CreatedAt = rows.GetDateTime(7),
                });
            }
        }

        await using (var cmd = new NpgsqlCommand("""
            SELECT COALESCE(legacy_audit_id, md5(jsonb_build_array('xsbigdata-pg-audit', audit_id,
                       created_at AT TIME ZONE 'UTC', user_id, action, detail)::text)::uuid),user_id,action,detail,
                   created_at AT TIME ZONE 'Asia/Shanghai'
            FROM control.audit_log ORDER BY audit_id
            """, conn, tx))
        await using (var rows = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rows.ReadAsync(ct))
            {
                target.AuditLogs.Add(new AuditLog
                {
                    Id = rows.GetGuid(0), UserId = rows.IsDBNull(1) ? null : rows.GetGuid(1), Action = rows.GetString(2),
                    Detail = rows.IsDBNull(3) ? null : rows.GetString(3), CreatedAt = rows.GetDateTime(4),
                });
            }
        }

        var counts = (target.ChangeTracker.Entries<SyncJobEntity>().Count(),
            target.ChangeTracker.Entries<User>().Count(), target.ChangeTracker.Entries<AuditLog>().Count());
        await target.SaveChangesAsync(ct);
        return counts;
    }
}
