using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Npgsql;
using XsBigData.Migrator.Infrastructure;
using XsBigData.Migrator.Security;
using XsBigData.Migrator.Services;

namespace XsBigData.Migrator;

/// <summary>兼容旧宿主的匿名健康摘要。仅评估已启用作业，静态镜像可以正常空跑。</summary>
public sealed class SyncFreshnessHealthCheck(IConfiguration configuration, IOptions<MigratorOptions> options,
    JobStore jobs, TimeProvider clock) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var pg = await Db.OpenPgAsync(configuration, cancellationToken);
            var enabled = (await jobs.LoadDueJobsAsync(cancellationToken))
                .GroupBy(SyncDaemonService.StateKeyFor, StringComparer.Ordinal)
                .ToDictionary(group => group.Key, group => group.First(), StringComparer.Ordinal);
            await using var cmd = new NpgsqlCommand("""
                SELECT job_key, consecutive_failures, last_run_at, last_data_at
                FROM legacy_mirror.etl_sync_state WHERE job_key = ANY($1)
                """, pg);
            cmd.Parameters.AddWithValue(enabled.Keys.ToArray());
            var now = BeijingTimeProvider.BeijingNow(clock);
            var affected = new List<string>();
            var freshness = options.Value.HealthFreshnessMinutes;
            await using var row = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await row.ReadAsync(cancellationToken))
            {
                var key = row.GetString(0);
                var job = enabled[key];
                var overdue = !row.IsDBNull(2) && now - row.GetDateTime(2) > SyncJobConfig.ParseEvery(job.Every!) * 3;
                var stale = job.IsSpecial && freshness > 0 && !row.IsDBNull(3)
                    && now - row.GetDateTime(3) > TimeSpan.FromMinutes(freshness);
                if (row.GetInt32(1) > 0 || overdue || stale)
                {
                    affected.Add(key);
                }
            }

            return affected.Count == 0 ? HealthCheckResult.Healthy()
                : HealthCheckResult.Degraded($"需要检查的作业：{string.Join("、", affected)}");
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            return HealthCheckResult.Unhealthy("同步依赖未就绪：" + ExceptionRedactor.Redact(ex.Message));
        }
    }
}
