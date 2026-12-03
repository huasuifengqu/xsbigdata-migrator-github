using System.Net.Http.Json;

namespace XsBigData.Migrator.Control;

/// <summary>
/// S1-08 迁移器侧分区请求适配器:缺分区时请求主系统幂等补建;未配置或请求失败返回 false,
/// 由执行器保留检查点并等待,绝不跨过未覆盖区间。
/// </summary>
public sealed class PartitionRequester(ControlOptions options)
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
            return response.IsSuccessStatusCode;
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }
}
