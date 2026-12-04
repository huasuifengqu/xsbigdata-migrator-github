namespace XsBigData.Migrator;

internal sealed record SqlPublicationStep(string Name, string Target, string Sql, string? Diagnostics = null);
