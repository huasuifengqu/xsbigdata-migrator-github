namespace XsBigData.Migrator;

/// <summary>
/// CLI "表名/序号混合输入" 的纯解析逻辑(从 Program.cs 提取,便于脱离数据库做单元测试)。
/// 序号按 list 输出顺序 1 起算;$ 开头的内建特殊管道名直接放行,普通表名需在老库清单中存在。
/// </summary>
public static class CliNameResolver
{
    /// <summary>是否需要连老库取表清单:存在序号,或存在需校验的普通表名($ 开头直接放行)。</summary>
    public static bool NeedsCatalog(IEnumerable<string> items) =>
        items.Any(i => int.TryParse(i, out _)) || items.Any(i => !i.StartsWith('$'));

    /// <summary>逐项判断序号/表名(C-P2-12):序号按 1 起索引映射为表名,超界/未知表抛 InvalidOperationException。</summary>
    /// <param name="items">混合输入(可含逗号拆分前的单项)。</param>
    /// <param name="tables">老库表清单(按 list 输出顺序);null = 未连库,此时存在序号即抛错。</param>
    public static List<string> Resolve(IReadOnlyList<string> items, IReadOnlyList<LegacyTableInfo>? tables)
    {
        var names = new List<string>();
        foreach (var item in items)
        {
            if (int.TryParse(item, out var index))
            {
                if (tables is null || index < 1 || index > tables.Count)
                {
                    throw new InvalidOperationException($"无法解析:{item}(序号超界)");
                }

                names.Add(tables[index - 1].Name);
            }
            else if (!item.StartsWith('$') && tables!.All(t => !t.Name.Equals(item, StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException($"老库中不存在表:{item}");
            }
            else
            {
                names.Add(item);
            }
        }

        return names;
    }
}
