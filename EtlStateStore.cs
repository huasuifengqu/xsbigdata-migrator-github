using Npgsql;

namespace XsBigData.Migrator;

/// <summary>
/// ETL 运行状态存储(M-5:原 SyncState + SyncHealth 合并):水位/健康是同一领域对象
/// (一次作业的运行状态)的两种切片,共居 legacy_mirror.etl_sync_state 一张表——
/// 拆成两个模块曾迫使调用方"按顺序 Ensure 两次"(SyncHealth 第一行就是 SyncState.EnsureTableAsync)。
/// 现归为单类单 Ensure 入口(EnsureSchemaAsync 一次性建齐水位表全列 + etl_sync_runs),方法粒度不变。
/// </summary>
public static class EtlStateStore
{
    /// <summary>同步状态判定(TODO-2026-9-2 阶段 2.3 状态表)。</summary>
    public enum HealthState
    {
        /// <summary>源端 ID 持续增长,或最近成功同步在阈值内。</summary>
        Normal,

        /// <summary>源端 max ID 超过阈值未变化(采集链停滞)。</summary>
        SourceStagnation,

        /// <summary>同步失败(最近一轮执行出错)。</summary>
        SyncFailure,

        /// <summary>源端 max ID 大于 PG 水位且持续超过阈值(追不上)。</summary>
        SyncLag,

        /// <summary>数据时间超过 now + 1 day。</summary>
        ClockDrift,
    }

    // ---- 告警指纹与 alert_events 直写约定(M-1:单一真源 Contracts.AlertContract,与 API 侧编译同一份,
    //      取值对应 API 侧 AlertTargetType.Sync=5 / AlertNotifyState.Skipped=3;此处仅作符号转发) ----
    public const string FingerprintStagnation = Contracts.AlertContract.FingerprintStagnation;
    public const string FingerprintFailure = Contracts.AlertContract.FingerprintFailure;
    public const string FingerprintLag = Contracts.AlertContract.FingerprintLag;
    public const string FingerprintClockDrift = Contracts.AlertContract.FingerprintClockDrift;

    /// <summary>alert_events 直写约定:同步类告警 TargetType=5(Sync)、TargetId=0、AlertType=4(Fault)。</summary>
    public const int SyncTargetType = Contracts.AlertContract.SyncTargetType;
    public const int SyncTargetId = Contracts.AlertContract.SyncTargetId;
    public const int SyncAlertType = Contracts.AlertContract.SyncAlertType;

    /// <summary>alert_events.notify_state 直写约定(C-P2-3):同步管道写入的告警为 3(系统自动产生、无需人工通知)。</summary>
    public const int SyncNotifyState = Contracts.AlertContract.SyncNotifyState;

    // ---- schema 引导:一次性建齐(幂等;镜像与传感器管道共用这张表) ----

    /// <summary>
    /// 一次性建齐 etl_sync_state 全列(基础水位列 + 健康列)与 etl_sync_runs 运行明细表。
    /// CREATE 全列版面向新库;ADD COLUMN IF NOT EXISTS 兼容仅含基础列的旧库,全部幂等。
    /// </summary>
    public static async Task EnsureSchemaAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            CREATE SCHEMA IF NOT EXISTS legacy_mirror;

            CREATE TABLE IF NOT EXISTS legacy_mirror.etl_sync_state (
                job_key              text PRIMARY KEY,
                last_id              bigint NOT NULL DEFAULT 0,
                last_run_at          timestamp,
                last_duration        interval,
                total_rows           bigint NOT NULL DEFAULT 0,
                note                 text,
                last_success_at      timestamp,
                last_error           text,
                consecutive_failures integer NOT NULL DEFAULT 0,
                last_source_max_id   bigint NOT NULL DEFAULT 0,
                lag_since            timestamp,
                last_data_at         timestamp,
                sync_mode            text
            );
            -- 旧库已建基础列表时补齐健康列(幂等)
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS last_success_at timestamp;
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS last_error text;
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS consecutive_failures integer NOT NULL DEFAULT 0;
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS last_source_max_id bigint NOT NULL DEFAULT 0;
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS lag_since timestamp;
            -- 审查 2026-09-08 B-2:最后入库时间(仅真的有数据合并时刷新)——停滞判定基准
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS last_data_at timestamp;
            -- 技术债清单 3.2(B-10):auto 模式首次判定后固化的同步模式(full/incremental),
            -- 后续轮次不再按 InnoDB 采样行数重判(阈值附近表 full/incremental 反复抖动的根源)
            ALTER TABLE legacy_mirror.etl_sync_state ADD COLUMN IF NOT EXISTS sync_mode text;

            CREATE TABLE IF NOT EXISTS legacy_mirror.etl_sync_runs (
                id                    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                job_key               text NOT NULL,
                started_at            timestamp NOT NULL,
                finished_at           timestamp,
                status                text NOT NULL DEFAULT 'running',
                source_max_id_before  bigint,
                source_max_id_after   bigint,
                watermark_before      bigint,
                watermark_after       bigint,
                read_rows             bigint NOT NULL DEFAULT 0,
                inserted_rows         bigint NOT NULL DEFAULT 0,
                skipped_rows          bigint NOT NULL DEFAULT 0,
                quarantined_rows      bigint NOT NULL DEFAULT 0,
                error                 text
            );
            CREATE INDEX IF NOT EXISTS ix_etl_sync_runs_job_started
                ON legacy_mirror.etl_sync_runs (job_key, started_at DESC);
            -- 审查 MIG-14:TrimRunHistory 按纯 started_at 倒序保留,复合索引前导 job_key 用不上,
            -- 补一条纯 started_at DESC 索引让每轮裁剪走索引免全表排序
            CREATE INDEX IF NOT EXISTS ix_etl_sync_runs_started
                ON legacy_mirror.etl_sync_runs (started_at DESC);
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    // ---- 水位读取与落账 ----

    public static async Task<long> GetLastIdAsync(NpgsqlConnection pg, string jobKey, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "SELECT last_id FROM legacy_mirror.etl_sync_state WHERE job_key = $1";
        cmd.Parameters.AddWithValue(jobKey);
        return await cmd.ExecuteScalarAsync(ct) is long id ? id : 0;
    }

    /// <summary>最近一次运行时刻(daemon 到期判定依据);从未跑过返回 null。</summary>
    public static async Task<DateTime?> GetLastRunAtAsync(NpgsqlConnection pg, string jobKey, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "SELECT last_run_at FROM legacy_mirror.etl_sync_state WHERE job_key = $1";
        cmd.Parameters.AddWithValue(jobKey);
        return await cmd.ExecuteScalarAsync(ct) is DateTime t ? t : null;
    }

    /// <summary>读取固化的同步模式(技术债清单 3.2/B-10);null = 尚未判定。</summary>
    public static async Task<string?> GetSyncModeAsync(NpgsqlConnection pg, string jobKey, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "SELECT sync_mode FROM legacy_mirror.etl_sync_state WHERE job_key = $1";
        cmd.Parameters.AddWithValue(jobKey);
        return await cmd.ExecuteScalarAsync(ct) as string;
    }

    /// <summary>固化同步模式(首次 auto 判定后写入;幂等 upsert,状态行尚不存在时一并创建)。</summary>
    public static async Task SetSyncModeAsync(
        NpgsqlConnection pg, NpgsqlTransaction? tx, string jobKey, string mode, CancellationToken ct)
    {
        var cmd = tx is null ? new NpgsqlCommand(null, pg) : new NpgsqlCommand(null, pg, tx);
        await using (cmd)
        {
            cmd.CommandText = """
                INSERT INTO legacy_mirror.etl_sync_state (job_key, sync_mode)
                VALUES ($1, $2)
                ON CONFLICT (job_key) DO UPDATE SET sync_mode = EXCLUDED.sync_mode
                """;
            cmd.Parameters.AddWithValue(jobKey);
            cmd.Parameters.AddWithValue(mode);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>记一次运行(可选推进水位);accumulateRows=false 时 total_rows 替换而非累计(全量刷口径,审查 B-14)。tx 传入时并入调用方事务。</summary>
    public static async Task UpsertRunAsync(NpgsqlConnection pg, NpgsqlTransaction? tx, string jobKey, long? lastId, TimeSpan duration, long rows, CancellationToken ct, bool accumulateRows = true)
    {
        var cmd = tx is null ? new NpgsqlCommand(null, pg) : new NpgsqlCommand(null, pg, tx);
        await using (cmd)
        {
            cmd.CommandText = """
                INSERT INTO legacy_mirror.etl_sync_state (job_key, last_id, last_run_at, last_duration, total_rows)
                VALUES ($1, $2, now(), $3::interval, $4)
                ON CONFLICT (job_key) DO UPDATE SET
                    last_id = GREATEST(legacy_mirror.etl_sync_state.last_id, EXCLUDED.last_id),
                    last_run_at = EXCLUDED.last_run_at,
                    last_duration = EXCLUDED.last_duration,
                    total_rows = CASE WHEN $5 THEN legacy_mirror.etl_sync_state.total_rows + EXCLUDED.total_rows ELSE EXCLUDED.total_rows END
                """;
            cmd.Parameters.AddWithValue(jobKey);
            cmd.Parameters.AddWithValue(lastId ?? 0L);
            cmd.Parameters.AddWithValue($"{(long)duration.TotalMilliseconds} milliseconds");
            cmd.Parameters.AddWithValue(rows);
            cmd.Parameters.AddWithValue(accumulateRows);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    // ---- 失败/成功落账 SQL(抽为常量:纯 SQL 语义可脱离数据库做单元测试;内容与执行方法严格一致) ----

    /// <summary>失败 upsert:首跑失败(无状态行)也留痕(C-P1-11);last_id 不更新(失败不推进水位),错误截断 500 字符,连败 +1。</summary>
    internal const string MarkFailureSql = """
        INSERT INTO legacy_mirror.etl_sync_state (job_key, last_id, last_run_at, last_error, consecutive_failures)
        VALUES ($1, 0, now(), left($2, 500), 1)
        ON CONFLICT (job_key) DO UPDATE SET
            last_error = EXCLUDED.last_error,
            consecutive_failures = legacy_mirror.etl_sync_state.consecutive_failures + 1,
            last_run_at = EXCLUDED.last_run_at
        """;

    /// <summary>成功落账:清连败与错误、刷新 last_success_at;源端 max ID 观测值只增不减(GREATEST)。
    /// 审查 2026-09-08 B-2:last_data_at 仅在真的有数据入库(hasNewData)时刷新——
    /// last_success_at 每轮成功都刷新恒为"刚刚",以它做停滞判定则告警永不触发。</summary>
    internal const string MarkSuccessSql = """
        UPDATE legacy_mirror.etl_sync_state SET
            last_success_at = now(),
            last_data_at = CASE WHEN $3 THEN now() ELSE last_data_at END,
            last_error = NULL,
            consecutive_failures = 0,
            last_source_max_id = GREATEST(legacy_mirror.etl_sync_state.last_source_max_id, $2)
        WHERE job_key = $1
        """;

    /// <summary>记一次失败:错误摘要(截断脱敏)+ 连败计数。不推进水位。C-P1-11:改为 upsert,首跑失败(尚无状态行)也留痕。</summary>
    public static async Task MarkFailureAsync(NpgsqlConnection pg, string jobKey, string error, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = MarkFailureSql;
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(error);
        await cmd.ExecuteNonQueryAsync(ct);

        // 审查 N-28:连败数回写指标 gauge(失败低频,读回一次不构成开销;不改 MarkFailureSql 常量语义)
        await using var read = pg.CreateCommand();
        read.CommandText = "SELECT consecutive_failures FROM legacy_mirror.etl_sync_state WHERE job_key = $1";
        read.Parameters.AddWithValue(jobKey);
        var failures = Convert.ToInt32(await read.ExecuteScalarAsync(ct));
        Infrastructure.MigratorMetrics.SetConsecutiveFailures(jobKey, failures);
    }

    /// <summary>记一次成功:清连败与错误、刷新 last_success_at 与源端 max ID 观测值;hasNewData 刷新 last_data_at(B-2)。</summary>
    public static async Task MarkSuccessAsync(NpgsqlConnection pg, string jobKey, long sourceMaxId, CancellationToken ct, bool hasNewData = false)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = MarkSuccessSql;
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(sourceMaxId);
        cmd.Parameters.AddWithValue(hasNewData);
        await cmd.ExecuteNonQueryAsync(ct);
        // 审查 N-28:成功清零连败 gauge
        Infrastructure.MigratorMetrics.SetConsecutiveFailures(jobKey, 0);
    }

    /// <summary>记录"同步落后"首次观测时刻(用于持续超阈值判定);落后消除时清除。</summary>
    public static async Task SetLagSinceAsync(NpgsqlConnection pg, string jobKey, DateTime? since, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = "UPDATE legacy_mirror.etl_sync_state SET lag_since = $2 WHERE job_key = $1";
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(since ?? (object)DBNull.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>单作业键的运行健康快照(停滞/落后判定的输入)。LastDataAt = 最后有数据入库的时刻(B-2;旧测试/旧调用缺省 null)。</summary>
    public sealed record JobHealth(
        long LastSourceMaxId,
        long Watermark,
        DateTime? LastSuccessAt,
        DateTime? LastRunAt,
        int ConsecutiveFailures,
        string? LastError,
        DateTime? LagSince,
        DateTime? LastDataAt = null)
    {
        public static async Task<JobHealth?> LoadAsync(NpgsqlConnection pg, string jobKey, CancellationToken ct)
        {
            await using var cmd = pg.CreateCommand();
            cmd.CommandText = """
                SELECT last_source_max_id, last_id, last_success_at, last_run_at,
                       consecutive_failures, last_error, lag_since, last_data_at
                FROM legacy_mirror.etl_sync_state WHERE job_key = $1
                """;
            cmd.Parameters.AddWithValue(jobKey);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return null;
            }

            return new JobHealth(
                reader.GetInt64(0),
                reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                reader.GetInt32(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                reader.IsDBNull(7) ? null : reader.GetDateTime(7));
        }
    }

    /// <summary>审查 2026-09-08 B-1:运行明细保留条数(全局)——30s 级 daemon 每天落 ~2880 行,无清理会无限膨胀。</summary>
    public const int RunHistoryKeep = 500;

    /// <summary>运行明细保留清理:按 started_at 倒序保留最近 RunHistoryKeep 条,其余删除。</summary>
    public static async Task TrimRunHistoryAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            DELETE FROM legacy_mirror.etl_sync_runs
            WHERE id IN (
                SELECT id FROM legacy_mirror.etl_sync_runs
                ORDER BY started_at DESC
                OFFSET @keep
            )
            """;
        cmd.Parameters.AddWithValue("keep", RunHistoryKeep);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    // ---- etl_sync_runs 运行明细(TODO 2.1:每次运行的完整审计) ----

    /// <summary>开跑即落一行 status=running;崩溃残留的 running 行即"daemon 未正常结束"的审计证据。</summary>
    public static async Task<long> StartRunAsync(NpgsqlConnection pg, string jobKey, long? sourceMaxIdBefore, long watermarkBefore, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            INSERT INTO legacy_mirror.etl_sync_runs (job_key, started_at, source_max_id_before, watermark_before)
            VALUES ($1, now(), $2, $3) RETURNING id
            """;
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(sourceMaxIdBefore ?? (object)DBNull.Value);
        cmd.Parameters.AddWithValue(watermarkBefore);
        return (long)(await cmd.ExecuteScalarAsync(ct))!;
    }

    /// <summary>收尾一次运行:status ∈ {success, failed};行数与水位终值、脱敏错误摘要。</summary>
    public static async Task FinishRunAsync(
        NpgsqlConnection pg, long runId, bool success,
        long? sourceMaxIdAfter, long? watermarkAfter,
        long readRows, long insertedRows, long skippedRows, long quarantinedRows,
        string? error, CancellationToken ct)
    {
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            UPDATE legacy_mirror.etl_sync_runs SET
                finished_at = now(), status = $2, source_max_id_after = $3, watermark_after = $4,
                read_rows = $5, inserted_rows = $6, skipped_rows = $7, quarantined_rows = $8,
                error = left($9, 500)
            WHERE id = $1
            """;
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(success ? "success" : "failed");
        cmd.Parameters.AddWithValue(sourceMaxIdAfter ?? (object)DBNull.Value);
        cmd.Parameters.AddWithValue(watermarkAfter ?? (object)DBNull.Value);
        cmd.Parameters.AddWithValue(readRows);
        cmd.Parameters.AddWithValue(insertedRows);
        cmd.Parameters.AddWithValue(skippedRows);
        cmd.Parameters.AddWithValue(quarantinedRows);
        cmd.Parameters.AddWithValue(error ?? (object)DBNull.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    // ---- 告警写入(直写 alert_events;指纹前缀 + 静默窗口去重,恢复写恢复事件并关闭活动告警) ----

    /// <summary>
    /// 写一条同步告警:同一指纹在静默窗口内已有未恢复告警则跳过(去重),
    /// 内容含来源表、源端 max ID、PG 水位、最后成功时间、停滞时长与处理建议。
    /// </summary>
    public static async Task<bool> RaiseAsync(
        NpgsqlConnection pg, string fingerprint, string content,
        TimeSpan quietWindow, CancellationToken ct)
    {
        // 去重:同指纹 + 未恢复(resolved_at IS NULL) + 静默窗口内
        // (P-7:去重条件不再用 is_read——人工标读不应使去重失效,否则静默窗口内每 tick 插一条)
        // 技术债清单 3.5:occurred_at 为北京墙钟语义,静默窗口基准同步经 TimeProvider 换算
        var quietSince = Infrastructure.BeijingTimeProvider.BeijingNow(Infrastructure.BeijingTimeProvider.Instance) - quietWindow;
        await using (var dup = pg.CreateCommand())
        {
            dup.CommandText = """
                SELECT EXISTS (
                    SELECT 1 FROM alert_events
                    WHERE target_type = $1 AND target_id = $2
                      AND memo = $3
                      AND resolved_at IS NULL
                      AND occurred_at >= $4)
                """;
            dup.Parameters.AddWithValue(SyncTargetType);
            dup.Parameters.AddWithValue(SyncTargetId);
            dup.Parameters.AddWithValue(fingerprint);
            dup.Parameters.AddWithValue(quietSince);
            if ((bool)(await dup.ExecuteScalarAsync(ct))!)
            {
                return false;
            }
        }

        await using var cmd = pg.CreateCommand();
        cmd.CommandText = $"""
            INSERT INTO alert_events (occurred_at, target_type, target_id, target_name, alert_type,
                                      value, threshold, content, notify_state, memo)
            VALUES (now(), $1, $2, $3, $4, NULL, NULL, $5, {SyncNotifyState}, $6)
            """;
        cmd.Parameters.AddWithValue(SyncTargetType);
        cmd.Parameters.AddWithValue(SyncTargetId);
        cmd.Parameters.AddWithValue("同步管道");
        cmd.Parameters.AddWithValue(SyncAlertType);
        cmd.Parameters.AddWithValue(content);
        cmd.Parameters.AddWithValue(fingerprint);
        await cmd.ExecuteNonQueryAsync(ct);
        return true;
    }

    /// <summary>
    /// 恢复:同指纹未恢复告警写 resolved_at(问题结束),并追加一条【已恢复】事件供追溯。
    /// P-7:只表达"问题好了",不碰 is_read——人工已读语义不再与恢复混用。
    /// </summary>
    public static async Task ResolveAsync(NpgsqlConnection pg, string fingerprint, string recoveryNote, CancellationToken ct)
    {
        int closed;
        await using (var close = pg.CreateCommand())
        {
            close.CommandText = """
                UPDATE alert_events SET resolved_at = now()
                WHERE target_type = $1 AND target_id = $2 AND memo = $3 AND resolved_at IS NULL
                """;
            close.Parameters.AddWithValue(SyncTargetType);
            close.Parameters.AddWithValue(SyncTargetId);
            close.Parameters.AddWithValue(fingerprint);
            closed = await close.ExecuteNonQueryAsync(ct);
        }

        if (closed == 0)
        {
            return;
        }

        await using var insert = pg.CreateCommand();
        insert.CommandText = $"""
            INSERT INTO alert_events (occurred_at, target_type, target_id, target_name, alert_type,
                                      content, notify_state, memo)
            VALUES (now(), $1, $2, $3, $4, $5, {SyncNotifyState}, $6)
            """;
        insert.Parameters.AddWithValue(SyncTargetType);
        insert.Parameters.AddWithValue(SyncTargetId);
        insert.Parameters.AddWithValue("同步管道");
        insert.Parameters.AddWithValue(SyncAlertType);
        insert.Parameters.AddWithValue($"【已恢复】{recoveryNote}");
        insert.Parameters.AddWithValue(fingerprint);
        await insert.ExecuteNonQueryAsync(ct);
    }
}
