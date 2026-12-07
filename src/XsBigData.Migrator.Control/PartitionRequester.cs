using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.Logging;

namespace XsBigData.Migrator.Control;

/// <summary>
/// S1-08 迁移器侧分区请求适配器:缺分区时请求主系统幂等补建;未配置或请求失败返回 false,
/// 由执行器保留检查点并等待,绝不跨过未覆盖区间。
/// </summary>
public sealed class PartitionRequester(ControlOptions options, ILogger<PartitionRequester> logger)
{
    private static readonly HttpClient Client = new() { Timeout = TimeSpan.FromSeconds(10) };

    public bool IsConfigured => !string.IsNullOrWhiteSpace(options.PartitionApiBaseUrl);

    public async Task<bool> TryEnsureAsync(
        string table, DateTime fromMonth, DateTime toMonth, CancellationToken ct = default)
    {
        if (!IsConfigured)
        {
            return false;
        }

        try
        {
            using var request = new HttpRequestMessage(
                HttpMethod.Post,
                options.PartitionApiBaseUrl.TrimEnd('/') + "/api/internal/partitions/ensure");
            request.Headers.TryAddWithoutValidation("X-Partition-Key", options.PartitionApiKey);
            request.Content = JsonContent.Create(new
            {
                tables = new[] { table },
                fromMonth = fromMonth.ToString("yyyy-MM-dd"),
                toMonth = toMonth.ToString("yyyy-MM-dd"),
            });
            using var response = await Client.SendAsync(request, ct);
            if (response.IsSuccessStatusCode)
                return true;

            var status = (int)response.StatusCode;
            if (response.StatusCode == HttpStatusCode.Unauthorized)
                logger.LogWarning("分区请求 {Table} 返回 {Status}:请核对主系统与迁移器的分区密钥是否已配置且一致", table, status);
            else if (response.StatusCode == HttpStatusCode.TooManyRequests
                || (response.StatusCode == HttpStatusCode.ServiceUnavailable && response.Headers.RetryAfter is not null))
                logger.LogInformation("分区请求 {Table} 暂待处理，状态码 {Status}，Retry-After {RetryAfter}",
                    table, status, response.Headers.RetryAfter);
            else
                logger.LogWarning("分区请求 {Table} 失败，状态码 {Status}", table, status);
            return false;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            logger.LogWarning("分区请求 {Table} 未完成，错误类型 {ErrorType}", table, ex.GetType().Name);
            return false;
        }
    }
}
