using MudBlazor;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Web.Components;

internal static class ConsoleText
{
    public static string Time(DateTimeOffset? value) => value?.ToOffset(TimeSpan.FromHours(8)).ToString("yyyy-MM-dd HH:mm:ss") ?? "—";

    public static string Number(long? value) => value?.ToString("N0") ?? "—";

    public static bool Contains(string? value, string query) => value?.Contains(query, StringComparison.OrdinalIgnoreCase) == true;

    public static string Mode(string value) => value switch
    {
        "auto" => "自动",
        "incremental" => "增量",
        "full" => "全量",
        _ => value,
    };

    public static string State(string value) => value switch
    {
        "queued" => "排队",
        "running" => "运行中",
        "succeeded" or "success" => "成功",
        "failed" => "失败",
        "cancel-requested" => "等待取消",
        "canceled" => "已取消",
        "interrupted" => "已中断",
        "legacy-running" => "旧运行待确认",
        "disabled" => "停用",
        "never-run" => "未首跑",
        "healthy" => "同步正常",
        "idle" => "空跑或无变化",
        "retrying" => "等待重试",
        "lagging" => "源数据积压",
        "overdue" => "同步超期",
        "source-stale" => "源数据停更",
        "paused" => "已暂停",
        "enabled" => "启用",
        "open" => "待处理",
        "resolved" => "已恢复",
        _ => value,
    };

    public static Color StateColor(string value) => value switch
    {
        "succeeded" or "success" or "healthy" or "enabled" or "resolved" => Color.Success,
        "failed" or "overdue" or "interrupted" => Color.Error,
        "cancel-requested" or "legacy-running" or "retrying" or "lagging" or "source-stale" or "open" => Color.Warning,
        "queued" or "running" or "never-run" => Color.Info,
        _ => Color.Default,
    };

    /// <summary>审计/导入明细:只脱敏不截断,viewer 也能看全上下文。</summary>
    public static string Detail(string? detail) =>
        string.IsNullOrWhiteSpace(detail) ? "—" : ExceptionRedactor.Redact(detail);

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
