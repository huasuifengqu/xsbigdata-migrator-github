using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator;

/// <summary>
/// 同步新鲜度健康检查(审查 N-15:原 /health 端点对"同步真挂了"也回 HTTP 200,探针/LB 无法区分;
/// 改为标准健康检查语义——PG 不可达 = Unhealthy(503),连败&gt;0 或数据停滞超阈值 = Degraded,
/// 其余 Healthy。无同步状态行(从未配置作业/未首跑)视为 Healthy:没配过不等于挂了)。
/// </summary>
public sealed class SyncFreshnessHealthCheck(IConfiguration configuration, IOptions<MigratorOptions> options) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var pg = await Db.OpenPgAsync(configuration, cancellationToken);
            await using var cmd = pg.CreateCommand();
            // 安全审查 MP7(2026-09-12):last_data_at 直接读 timestamp——原 coalesce(max(...),'')
            // 把 timestamp 转字符串再由 C# DateTime.TryParse 回解,是脆弱的"DB→文本→C#"链路
            cmd.CommandText = """
                SELECT count(*),
                       coalesce(max(consecutive_failures), 0),
                       max(last_data_at)
                FROM legacy_mirror.etl_sync_state
                WHERE job_key LIKE 'mirror/%' OR job_key = '$sensorReadings'
                """;
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync() || reader.GetInt32(0) == 0)
            {
                return HealthCheckResult.Healthy("尚无同步状态行(作业未配置或未首跑)");
            }

            var jobs = reader.GetInt32(0);
            var maxFailures = reader.GetInt32(1);
            DateTime? lastDataAt = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
            var staleMinutes = lastDataAt.HasValue ? FreshnessMinutes(lastDataAt.Value) : (double?)null;
            var freshnessLimit = options.Value.HealthFreshnessMinutes;

            if (maxFailures > 0)
            {
                return new HealthCheckResult(
                    HealthStatus.Degraded,
                    $"存在连续失败作业(最大连败 {maxFailures}/{jobs} 个作业),请到总览页查看",
                    data: new Dictionary<string, object> { ["jobs"] = jobs, ["max_consecutive_failures"] = maxFailures });
            }

            if (freshnessLimit > 0 && staleMinutes is { } minutes && minutes > freshnessLimit)
            {
                return new HealthCheckResult(
                    HealthStatus.Degraded,
                    $"数据已 {minutes:0} 分钟未推进(阈值 {freshnessLimit} 分钟),请核对源端与水位",
                    data: new Dictionary<string, object> { ["jobs"] = jobs, ["stale_minutes"] = (int)minutes });
            }

            return HealthCheckResult.Healthy($"{jobs} 个作业正常");
        }
        catch (Exception ex)
        {
            // 异常文本统一脱敏(可能携带连接串片段,口径同 MIG-NET-11)
            return HealthCheckResult.Unhealthy(
                "PG 不可达:" + Security.ExceptionRedactor.Redact(ex.Message),
                ex);
        }
    }

    /// <summary>数据停滞分钟数(last_data_at 距现在);从未有数据入库时返回 null(不参与新鲜度判定)。</summary>
    private static double? FreshnessMinutes(DateTime lastDataAt)
    {
        var now = Infrastructure.BeijingTimeProvider.BeijingNow(TimeProvider.System);
        return (now - lastDataAt).TotalMinutes;
    }
}
