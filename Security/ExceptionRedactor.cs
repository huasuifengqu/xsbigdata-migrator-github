using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;

namespace XsBigData.Migrator.Security;

/// <summary>
/// 异常文本凭据脱敏(审查 S-7):Npgsql/MySql 异常的消息与堆栈可能携带连接串片段
/// (含 Password/Username 等)。CLI 错误落盘的 logs 目录 ACL 未必收紧,落盘与控制台输出前
/// 先抹掉凭据值;主机/库名/端口保留,排障不受影响。只做"键=值 → 键=***"的保守替换。
/// </summary>
public static partial class ExceptionRedactor
{
    /// <summary>
    /// 连接串凭据字段(大小写不敏感,长键名优先避免被短键名截断匹配)。
    /// 审查 MIG-12:值部分不再以分号截断——"Password=ab;cd" 只抹 "ab" 会把半截真值留在日志里;
    /// 值一律吃到行尾/引号(分号随值抹除,属可接受的过度脱敏,后续键会继续独立匹配)。
    /// </summary>
    [GeneratedRegex(@"\b(password|passwd|pwd|user\s*id|username|uid|user)\s*=\s*[^""'\r\n]*",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex CredentialPattern();

    /// <summary>抹掉文本中"凭据键=值"的值部分,保留键名与分隔结构。</summary>
    public static string Redact(string text) =>
        CredentialPattern().Replace(text, static m => $"{m.Groups[1].Value}=***");

    /// <summary>
    /// 安全审查 M1(2026-09-12):服务模式 ILogger 的异常原文此前未脱敏,与写库/CLI 口径不一致——
    /// Npgsql/MySqlConnector 异常消息可能携带连接串片段(主机/用户)。约定:异常进任何输出
    /// (ILogger 含内)前必经本入口脱敏,服务侧不再直接 LogError(ex, ...)。
    /// </summary>
    public static void LogRedactedError(this ILogger logger, Exception exception, string message, params object?[] args)
    {
        var detail = args is { Length: > 0 }
            ? string.Format(CultureInfo.InvariantCulture, message, args)
            : message;
        // 脱敏后以纯文本落日志(附堆栈定位;堆栈本身不含凭据,消息才是连接串片段的携带者)
        logger.LogError("{Message}\n{StackTrace}", Redact($"{detail} ← {exception.Message}"), exception.StackTrace);
    }
}
