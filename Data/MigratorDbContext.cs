using Microsoft.EntityFrameworkCore;

namespace XsBigData.Migrator.Data;

/// <summary>网页配置用 SQLite 库（作业表 + 本地账号 + 审计），与 PostgreSQL 业务库无关。</summary>
public sealed class MigratorDbContext(DbContextOptions<MigratorDbContext> options) : DbContext(options)
{
    public DbSet<SyncJobEntity> SyncJobs => Set<SyncJobEntity>();
    public DbSet<User> Users => Set<User>();
    public DbSet<AuditLog> AuditLogs => Set<AuditLog>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<SyncJobEntity>(e =>
        {
            e.ToTable("sync_job");
            e.HasKey(x => x.Key);
            e.Property(x => x.Key).IsRequired();
            e.Property(x => x.Kind).IsRequired().HasMaxLength(32);
            e.Property(x => x.Mode).IsRequired().HasMaxLength(16);
            e.Property(x => x.UpdatedBy).HasMaxLength(64);
        });

        modelBuilder.Entity<User>(e =>
        {
            e.ToTable("user");
            e.HasKey(x => x.Id);
            e.Property(x => x.Username).IsRequired().HasMaxLength(64);
            e.HasIndex(x => x.Username).IsUnique();
            e.Property(x => x.DisplayName).HasMaxLength(64);
            e.Property(x => x.PasswordHash).IsRequired();
            e.Property(x => x.Role).IsRequired().HasMaxLength(32);
            // 审查 S-5:全库至多一个 operator 的最终防线——并发 POST /auth/setup 时
            // 第二个 INSERT 触发唯一索引冲突而失败(服务层事务+复查只收窄窗口,拦不死竞态)。
            // 注意 EnsureCreated 仅在建库时生成该索引,已有库由 Program.cs 启动段幂等补建同名索引
            e.HasIndex(x => x.Role).IsUnique().HasFilter("\"Role\" = 'operator'");
        });

        modelBuilder.Entity<AuditLog>(e =>
        {
            e.ToTable("audit_log");
            e.HasKey(x => x.Id);
            e.Property(x => x.Action).IsRequired().HasMaxLength(64);
            e.Property(x => x.Detail).HasMaxLength(1024);
            e.Property(x => x.CreatedAt).IsRequired();
        });
    }
}

/// <summary>同步作业配置行（daemon 每 tick 从 SQLite 重读）。</summary>
public class SyncJobEntity
{
    /// <summary>作业键：传感器管道为 $sensorReadings，镜像作业为 legacy_mirror 状态键。</summary>
    public string Key { get; set; } = string.Empty;

    /// <summary>sensor-pipeline = 传感器增量管道；mirror = 通用镜像。</summary>
    public string Kind { get; set; } = "mirror";

    public string? SourceTable { get; set; }

    public bool Enabled { get; set; } = true;

    /// <summary>调度间隔（秒）。</summary>
    public int IntervalSeconds { get; set; } = 60;

    /// <summary>
    /// 同步模式(审查 P-9;仅 mirror 作业有意义,传感器管道固定增量):
    /// auto = 按行数与主键自动选择全量刷/增量;full = 强制全量;incremental = 强制增量。
    /// 行数超全量刷阈值但缺自增列的表,管理员可在网页改为 full 消除退化警告。
    /// </summary>
    public string Mode { get; set; } = "auto";

    public string? Note { get; set; }

    public string? UpdatedBy { get; set; }

    public DateTime UpdatedAt { get; set; } = Infrastructure.BeijingClock.Now;
}

/// <summary>网页登录账号（仅 Migrator 管理页，与业务系统账号无关）。</summary>
public class User
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string Username { get; set; } = string.Empty;

    public string DisplayName { get; set; } = string.Empty;

    public string PasswordHash { get; set; } = string.Empty;

    /// <summary>目前仅 operator 一档。</summary>
    public string Role { get; set; } = "operator";

    public DateTime CreatedAt { get; set; } = Infrastructure.BeijingClock.Now;

    /// <summary>连续登录失败次数（登录限速）。</summary>
    public int FailedLoginCount { get; set; }

    /// <summary>锁定截止时间，null = 未锁定。</summary>
    public DateTime? LockoutUntil { get; set; }
}

/// <summary>配置修改与手动触发的审计记录。</summary>
public class AuditLog
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public Guid? UserId { get; set; }

    public string Action { get; set; } = string.Empty;

    public string? Detail { get; set; }

    public DateTime CreatedAt { get; set; }
}
