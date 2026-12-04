using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Web.Components;

internal static class ConsoleText
{
    public static string Time(DateTimeOffset? value) => value?.ToOffset(TimeSpan.FromHours(8)).ToString("yyyy-MM-dd HH:mm:ss") ?? "—";

    public static string Status(string value) => value switch
    {
        "queued" => "排队",
        "running" => "运行中",
        "succeeded" or "success" => "成功",
        "failed" => "失败",
        "cancel-requested" => "等待取消",
        "canceled" => "已取消",
        "interrupted" => "已中断",
        "legacy-running" => "旧运行待确认",
        _ => value,
    };

    public static string Error(string? error, bool isOperator)
    {
        if (string.IsNullOrWhiteSpace(error))
        {
            return "—";
        }

        var safe = ExceptionRedactor.Redact(error);
        if (isOperator)
        {
            return safe;
        }

        var line = safe.Split('\n', 2)[0].TrimEnd();
        return line.Length > 120 ? line[..120] + "…" : line;
    }
}
