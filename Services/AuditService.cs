using Microsoft.EntityFrameworkCore;
using XsBigData.Migrator.Data;

namespace XsBigData.Migrator.Services;

/// <summary>改配置/触发任务均记审计（SQLite audit_log）。</summary>
public sealed class AuditService(IDbContextFactory<MigratorDbContext> dbFactory)
{
    public async Task WriteAsync(Guid? userId, string action, string? detail, CancellationToken ct = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        db.AuditLogs.Add(new AuditLog
        {
            UserId = userId,
            Action = action,
            Detail = detail,
            CreatedAt = Infrastructure.BeijingClock.Now,
        });
        await db.SaveChangesAsync(ct);
    }
}
