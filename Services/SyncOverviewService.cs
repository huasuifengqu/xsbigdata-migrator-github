using Npgsql;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Services;

/// <summary>作业总览/历史：只读 PostgreSQL 运行真相，不在网页复算阈值。</summary>
public sealed class SyncOverviewService(IConfiguration configuration)
{
    public sealed record StateRow(
        string JobKey,
        DateTime? LastSuccessAt,
        DateTime? LastRunAt,
        int ConsecutiveFailures,
        string? LastError);

    public sealed record RunRow(
        long Id,
        DateTime StartedAt,
        DateTime? FinishedAt,
        string Status,
        long? WatermarkBefore,
        long? WatermarkAfter,
        long ReadRows,
        long InsertedRows,
        long SkippedRows,
        long QuarantinedRows,
        string? Error);

    public async Task<Dictionary<string, StateRow>> LoadStatesAsync(CancellationToken ct = default)
    {
        var map = new Dictionary<string, StateRow>(StringComparer.OrdinalIgnoreCase);
        await using var pg = await Db.OpenPgAsync(configuration, ct);
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            SELECT job_key, last_success_at, last_run_at, consecutive_failures, last_error
            FROM legacy_mirror.etl_sync_state
            """;
        try
        {
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var key = reader.GetString(0);
                map[key] = new StateRow(
                    key,
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                    reader.GetInt32(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4));
            }
        }
        catch (PostgresException ex) when (ex.SqlState == "42P01")
        {
            // 技术债清单 3.4(B-15 剩余):仅"表不存在"(服务首启未引导)按"未配置"空表处理;
            // 连接失败/权限不足等异常原样上抛,总览页渲染错误横幅——不能再与"未跑过"同形,
            // 否则"同步真挂了"在页面上不可见
        }

        return map;
    }

    public static string StatusLabel(SyncJobEntity job, StateRow? state)
    {
        if (!job.Enabled)
        {
            return "停用";
        }

        if (state is null)
        {
            return "未跑过";
        }

        if (state.ConsecutiveFailures > 0)
        {
            return "失败";
        }

        if (!string.IsNullOrWhiteSpace(state.LastError))
        {
            return "失败";
        }

        return "正常";
    }

    public async Task<(IReadOnlyList<RunRow> Items, int Total)> LoadRunsAsync(
        string jobKey, int page, int pageSize, CancellationToken ct = default)
    {
        page = Math.Max(1, page);
        pageSize = Math.Clamp(pageSize, 10, 100);
        await using var pg = await Db.OpenPgAsync(configuration, ct);
        var total = 0;
        await using (var count = pg.CreateCommand())
        {
            count.CommandText = "SELECT COUNT(*) FROM legacy_mirror.etl_sync_runs WHERE job_key = $1";
            count.Parameters.AddWithValue(jobKey);
            try
            {
                total = Convert.ToInt32(await count.ExecuteScalarAsync(ct));
            }
            catch (PostgresException ex) when (ex.SqlState == "42P01")
            {
                // 同上:仅"运行明细表不存在"按空处理,其余异常上抛由页面错误横幅呈现
                return ([], 0);
            }
        }

        var items = new List<RunRow>();
        await using var cmd = pg.CreateCommand();
        cmd.CommandText = """
            SELECT id, started_at, finished_at, status, watermark_before, watermark_after,
                   read_rows, inserted_rows, skipped_rows, quarantined_rows, error
            FROM legacy_mirror.etl_sync_runs
            WHERE job_key = $1
            ORDER BY started_at DESC
            LIMIT $2 OFFSET $3
            """;
        cmd.Parameters.AddWithValue(jobKey);
        cmd.Parameters.AddWithValue(pageSize);
        cmd.Parameters.AddWithValue((page - 1) * pageSize);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new RunRow(
                reader.GetInt64(0),
                reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.GetInt64(6),
                reader.GetInt64(7),
                reader.GetInt64(8),
                reader.GetInt64(9),
                reader.IsDBNull(10) ? null : reader.GetString(10)));
        }

        return (items, total);
    }
}
