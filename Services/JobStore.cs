using Microsoft.EntityFrameworkCore;
using System.Security.Claims;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Services;

/// <summary>
/// SQLite 作业表：daemon 每 tick 重读，改配置即时生效。
/// 种子导入读取的 sync-jobs.json 路径由 Program.cs 从 Migrator:JobsPath 解析后传入
/// (P-8:原先写死 DefaultPath,Windows 服务模式下配置的绝对路径不生效)。
/// </summary>
public sealed class JobStore(IDbContextFactory<MigratorDbContext> dbFactory, string jobsPath)
{
    public async Task EnsureSeededAsync(CancellationToken ct = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        if (await db.SyncJobs.AnyAsync(ct))
        {
            return;
        }

        var imported = TryImportLegacyFile();
        if (imported.Count > 0)
        {
            db.SyncJobs.AddRange(imported);
        }
        else
        {
            db.SyncJobs.Add(SensorPipelineSeed());
        }

        await db.SaveChangesAsync(ct);
    }

    public async Task<List<SyncJobEntity>> ListAsync(CancellationToken ct = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        return await db.SyncJobs.AsNoTracking().OrderBy(j => j.Key).ToListAsync(ct);
    }

    public async Task<List<SyncJob>> LoadDueJobsAsync(CancellationToken ct = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        var rows = await db.SyncJobs.AsNoTracking().Where(j => j.Enabled).ToListAsync(ct);
        return [.. rows.Select(ToRuntimeJob)];
    }

    public async Task<SyncJobEntity?> FindAsync(string key, CancellationToken ct = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        return await db.SyncJobs.AsNoTracking().FirstOrDefaultAsync(j => j.Key == key, ct);
    }

    public async Task SaveAsync(SyncJobEntity job, string updatedBy, ClaimsPrincipal? user = null, CancellationToken ct = default)
    {
        // 服务层强制 operator 角色:Viewer 不得改作业配置(JobEdit 页已限 operator,此处兜底)
        // 本类为单例,不能依赖 IHttpContextAccessor(Blazor Server 电路中 HttpContext 为 null),改由调用方传入 ClaimsPrincipal(C-P0-3)
        if (user?.HasClaim(AppClaimTypes.Role, "operator") != true)
        {
            throw new UnauthorizedAccessException("仅 operator 角色可修改作业配置");
        }

        await using var db = await dbFactory.CreateDbContextAsync(ct);
        var existing = await db.SyncJobs.FirstOrDefaultAsync(j => j.Key == job.Key, ct);
        if (existing is null)
        {
            job.UpdatedBy = updatedBy;
            job.UpdatedAt = Infrastructure.BeijingClock.Now;
            db.SyncJobs.Add(job);
        }
        else
        {
            existing.SourceTable = job.SourceTable;
            existing.Kind = job.Kind;
            existing.Enabled = job.Enabled;
            existing.IntervalSeconds = job.IntervalSeconds;
            existing.Mode = job.Mode;
            existing.Note = job.Note;
            existing.UpdatedBy = updatedBy;
            existing.UpdatedAt = Infrastructure.BeijingClock.Now;
        }

        await db.SaveChangesAsync(ct);
    }

    /// <summary>按 Key 删除作业行(CLI select remove);返回 false = 作业不存在。授权口径同 SaveAsync。</summary>
    public async Task<bool> DeleteAsync(string key, string updatedBy, ClaimsPrincipal? user = null, CancellationToken ct = default)
    {
        if (user?.HasClaim(AppClaimTypes.Role, "operator") != true)
        {
            throw new UnauthorizedAccessException("仅 operator 角色可修改作业配置");
        }

        await using var db = await dbFactory.CreateDbContextAsync(ct);
        var existing = await db.SyncJobs.FirstOrDefaultAsync(j => j.Key == key, ct);
        if (existing is null)
        {
            return false;
        }

        db.SyncJobs.Remove(existing);
        await db.SaveChangesAsync(ct);
        return true;
    }

    public static SyncJob ToRuntimeJob(SyncJobEntity row)
    {
        var table = row.Kind == "sensor-pipeline" ? row.Key : row.SourceTable;
        return new SyncJob
        {
            // 消除 CS8601:镜像作业缺 SourceTable 时兜底空串(与原 nullable 漏洞下的行为一致,
            // 该行 daemon 调度时会被目标表名校验拦下,不会进 SQL)
            Table = table ?? string.Empty,
            Every = row.Enabled ? $"{row.IntervalSeconds}s" : null,
            // P-9:模式随作业行走(空值兜底 auto,兼容存量行)
            Mode = string.IsNullOrWhiteSpace(row.Mode) ? "auto" : row.Mode,
        };
    }

    private List<SyncJobEntity> TryImportLegacyFile()
    {
        var file = SyncJobConfig.Load(jobsPath);
        return [.. file.Jobs.Select(FromLegacy)];
    }

    private static SyncJobEntity FromLegacy(SyncJob job)
    {
        var interval = 60;
        if (!string.IsNullOrWhiteSpace(job.Every))
        {
            try
            {
                interval = (int)Math.Max(1, SyncJobConfig.ParseEvery(job.Every).TotalSeconds);
            }
            catch (ArgumentException)
            {
                interval = 60;
            }
        }

        if (job.IsSpecial)
        {
            return new SyncJobEntity
            {
                Key = job.Table,
                Kind = "sensor-pipeline",
                Enabled = !string.IsNullOrWhiteSpace(job.Every),
                IntervalSeconds = interval,
                Note = "由 sync-jobs.json 导入",
                UpdatedBy = "seed",
            };
        }

        return new SyncJobEntity
        {
            Key = MirrorSync.StateKey(job.Table),
            SourceTable = job.Table,
            Kind = "mirror",
            Enabled = !string.IsNullOrWhiteSpace(job.Every),
            IntervalSeconds = interval,
            Note = "由 sync-jobs.json 导入",
            UpdatedBy = "seed",
        };
    }

    private static SyncJobEntity SensorPipelineSeed() => new()
    {
        Key = "$sensorReadings",
        Kind = "sensor-pipeline",
        Enabled = true,
        IntervalSeconds = 60,
        Note = "传感器活表增量管道",
        UpdatedBy = "seed",
    };
}
