using System.Text.Json;
using System.Text.Json.Serialization;

namespace XsBigData.Migrator;

/// <summary>
/// 一条同步作业 = 一张待定期镜像的老表(或 "$" 前缀的内建特殊管道)。
/// 技术债清单 3.1(B-9):运行时真源已收敛到 SQLite 作业表(JobStore)——daemon 每 tick 重读,
/// 网页/CLI 改配置即时生效;本类仅承担两件事:作业表为空时的首次播种导入源(sync-jobs.json)
/// 与周期表达式解析(ParseEvery)。
/// </summary>
public sealed class SyncJob
{
    /// <summary>老库表名;内建特殊管道用 "$" 前缀(当前仅 $sensorReadings:活表增量→sensor_readings)。</summary>
    public string Table { get; set; } = "";

    /// <summary>同步周期("30s"/"15m"/"2h"/"1d" 或标准 TimeSpan 格式);null/留空 = 仅手动 run。</summary>
    public string? Every { get; set; }

    /// <summary>auto = 按行数与主键自动选择全量刷/增量;full = 强制全量;incremental = 强制增量。</summary>
    public string Mode { get; set; } = "auto";

    [JsonIgnore]
    public bool IsSpecial => Table.StartsWith('$');
}

public sealed class SyncJobFile
{
    public List<SyncJob> Jobs { get; set; } = [];
}

public static class SyncJobConfig
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static string DefaultPath => Path.Combine(AppContext.BaseDirectory, "sync-jobs.json");

    public static SyncJobFile Load(string path)
    {
        if (!File.Exists(path))
        {
            return new SyncJobFile();
        }

        var file = JsonSerializer.Deserialize<SyncJobFile>(File.ReadAllText(path), JsonOptions);
        return file is null
            ? throw new InvalidDataException($"sync-jobs.json 无法解析:{path}")
            : file;
    }

    public static void Save(string path, SyncJobFile file) =>
        File.WriteAllText(path, JsonSerializer.Serialize(file, JsonOptions));

    /// <summary>解析周期表达:"30s"/"15m"/"2h"/"1d" 单位式,或 "00:15:00" 标准 TimeSpan;零/负值拒绝。</summary>
    public static TimeSpan ParseEvery(string text)
    {
        text = text.Trim();
        if (TimeSpan.TryParse(text, out var plain))
        {
            return plain > TimeSpan.Zero ? plain : throw new ArgumentException($"周期必须为正:\"{text}\"");
        }

        if (text.Length >= 2
            && char.IsDigit(text[0])
            && text[^1] is 's' or 'm' or 'h' or 'd'
            && double.TryParse(text[..^1], out var amount)
            && amount > 0)
        {
            return text[^1] switch
            {
                's' => TimeSpan.FromSeconds(amount),
                'm' => TimeSpan.FromMinutes(amount),
                'h' => TimeSpan.FromHours(amount),
                _ => TimeSpan.FromDays(amount),
            };
        }

        throw new ArgumentException($"无法解析周期 \"{text}\"(支持 30s/15m/2h/1d 或 00:15:00 格式)");
    }
}
