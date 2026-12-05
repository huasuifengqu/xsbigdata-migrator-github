namespace XsBigData.Migrator.Cli;

internal sealed record CliArguments(string Command, Dictionary<string, string> Flags, IReadOnlyList<string> Targets)
{
    private static readonly HashSet<string> Switches = ["--cli", "--help", "--no-wait", "--json", "--new-source-epoch"];
    private static readonly HashSet<string> Options =
        ["--actor", "--db", "--every", "--key", "--limit", "--mode", "--out", "--sqlite", "--tables", "--wait", "--from-id", "--to-id",
         "--database", "--roles", "--retain", "--owner", "--request", "--legacy-run"];

    public static CliArguments Parse(string[] args)
    {
        var flags = new Dictionary<string, string>(StringComparer.Ordinal);
        var targets = new List<string>();
        for (var i = 0; i < args.Length; i++)
        {
            var item = args[i];
            if (Switches.Contains(item))
            {
                flags[item] = "";
            }
            else if (Options.Contains(item))
            {
                if (i + 1 == args.Length || args[i + 1].StartsWith("--", StringComparison.Ordinal))
                {
                    throw new ArgumentException($"缺少 {item} 的值");
                }

                flags[item] = args[++i];
            }
            else if (item.StartsWith("--", StringComparison.Ordinal))
            {
                if (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
                {
                    i++;
                }
            }
            else
            {
                targets.Add(item);
            }
        }

        return flags.ContainsKey("--help") || targets.Count == 0
            ? new CliArguments("help", flags, [])
            : new CliArguments(targets[0], flags, targets.GetRange(1, targets.Count - 1));
    }
}
