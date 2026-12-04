using System.Security.Cryptography;
using System.Text;
using XsBigData.Contracts.Control;

namespace XsBigData.Migrator.Control;

public static class CdcJob
{
    public const string Kind = "mirror-cdc";

    public static JobDefinition Define(IEnumerable<string> names, int? interval = null)
    {
        var tables = Tables(string.Join(",", names));
        var membership = string.Join(",", tables);
        var digest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(membership)));
        return new JobDefinition($"cdc/{digest}", Kind, interval.HasValue, interval ?? 60, "cdc", membership, null,
            NextDueAt: interval is { } seconds ? DateTimeOffset.UtcNow.AddSeconds(seconds) : null);
    }

    internal static string[] Tables(string? membership)
    {
        var tables = (membership ?? "").Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (tables.Length is < 1 or > 64 || tables.Distinct(StringComparer.OrdinalIgnoreCase).Count() != tables.Length)
        {
            throw new ControlException(ControlErrors.Invalid, "CDC 作业需要 1–64 张目标名不重复的表");
        }

        foreach (var table in tables)
        {
            JobConfigurationService.ValidateSource(table, "mirror");
        }

        return tables.Order(StringComparer.Ordinal).ToArray();
    }
}
