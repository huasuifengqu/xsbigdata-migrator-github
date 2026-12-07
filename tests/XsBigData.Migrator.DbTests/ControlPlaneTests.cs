using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S1-03/S1-05/S1-06/S1-07 控制面契约:迁移可重复;重复请求/逻辑批次/operator 被数据库拒绝;
/// 定时合并、领取冲突、租约接管、批次幂等与旧代次拒绝;运行角色不能直改检查点。
/// </summary>
public sealed class ControlPlaneTests
{
    private static ControlOptions Options(string connectionString) => new()
    {
        ConnectionString = connectionString,
        WorkerInstanceId = "worker-a",
        LeaseDuration = TimeSpan.FromSeconds(30),
    };

    private static async Task<(PgTestDatabase Pg, ControlDatabase Db)> MigratedAsync()
    {
        var pg = await PgTestDatabase.CreateAsync();
        var db = new ControlDatabase(pg.ConnectionString);
        await db.MigrateAsync();
        // 再跑一次:校验和一致、无重复应用
        await db.MigrateAsync();
        return (pg, db);
    }

    private static async Task SeedJobAsync(ControlDatabase db, string jobKey, string sourceTable = "t")
    {
        var store = new ControlStore(db);
        await store.EnsureJobAsync(new JobDefinition(jobKey, "mirror", true, 60, "incremental", sourceTable, null), "test");
    }

    [Fact]
    public async Task Migration_IsRepeatable_AndSchemaVersionRecorded()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await using var conn = await pg.OpenAsync();
            await using var cmd = new NpgsqlCommand("SELECT count(*), max(version) FROM control.schema_migration", conn);
            await using var reader = await cmd.ExecuteReaderAsync();
            await reader.ReadAsync();
            Assert.Equal(JobHealthService.RequiredSchemaVersion, reader.GetInt32(0));
            Assert.Equal(JobHealthService.RequiredSchemaVersion, reader.GetInt32(1));
        }
    }

    [Fact]
    public async Task Migration_AcceptsLegacyCrlfChecksum_AndRejectsChangedContent()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            var assembly = typeof(ControlDatabase).Assembly;
            var resource = assembly.GetManifestResourceNames().Single(n => n.EndsWith(".001_control_schema.sql", StringComparison.Ordinal));
            using var script = new StreamReader(assembly.GetManifestResourceStream(resource)!);
            var crlf = (await script.ReadToEndAsync()).Replace("\r\n", "\n").Replace("\n", "\r\n");
            var oldChecksum = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(crlf)));

            await using var conn = await pg.OpenAsync();
            await using var update = new NpgsqlCommand("UPDATE control.schema_migration SET checksum = $1 WHERE version = 1", conn);
            update.Parameters.AddWithValue(oldChecksum);
            await update.ExecuteNonQueryAsync();
            Assert.Equal(JobHealthService.RequiredSchemaVersion, await db.MigrateAsync());

            update.Parameters[0].Value = new string('0', oldChecksum.Length);
            await update.ExecuteNonQueryAsync();
            await Assert.ThrowsAsync<InvalidOperationException>(() => db.MigrateAsync());
        }
    }

    [Fact]
    public async Task Submit_IsIdempotent_AndRejectsConflictingParameters_AndViewers()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await SeedJobAsync(db, "mirror/t");
            var service = new RequestService(db, new ControlStore(db));
            var operatorActor = new ActorContext("tester", ActorRole.Operator);

            var first = await service.SubmitAsync(operatorActor, new SubmitRequest("mirror/t", "key-1"), TriggerSource.Cli);
            var replay = await service.SubmitAsync(operatorActor, new SubmitRequest("mirror/t", "key-1"), TriggerSource.Cli);
            Assert.Equal(first.RequestId, replay.RequestId);
            Assert.True(replay.Replayed);

            var conflict = await Assert.ThrowsAsync<ControlException>(() =>
                service.SubmitAsync(operatorActor, new SubmitRequest("mirror/t", "key-1", Mode: "full"), TriggerSource.Cli));
            Assert.Equal(ControlErrors.Conflict, conflict.Code);

            var viewer = await Assert.ThrowsAsync<ControlException>(() =>
                service.SubmitAsync(new ActorContext("viewer", ActorRole.Viewer),
                    new SubmitRequest("mirror/t", "key-2"), TriggerSource.Web));
            Assert.Equal(ControlErrors.Forbidden, viewer.Code);

            var view = await service.GetAsync(first.RequestId);
            Assert.NotNull(view);
            Assert.Equal("queued", view!.Status);
            Assert.Empty(view.Attempts);
            var cancelled = await service.CancelAsync(operatorActor, first.RequestId);
            Assert.Equal("canceled", cancelled.Status);
        }
    }

    [Fact]
    public async Task Scheduler_ConcurrentScan_CoversWindowOnce()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await SeedJobAsync(db, "mirror/t");
            var a = new SchedulerService(db);
            var b = new SchedulerService(db);
            var now = DateTimeOffset.UtcNow;
            var results = await Task.WhenAll(a.ScanDueAsync(now), b.ScanDueAsync(now));
            Assert.Equal(1, results.Sum());

            await using var conn = await pg.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT count(*) FROM control.request WHERE trigger_source = 'schedule' AND status = 'queued'", conn);
            Assert.Equal(1L, (long)(await cmd.ExecuteScalarAsync())!);

            // 下一次扫描窗口继续合并到同一条待执行请求
            await Task.Delay(20);
            await a.ScanDueAsync(now.AddSeconds(61));
            await using var count = new NpgsqlCommand(
                "SELECT count(*) FROM control.request WHERE trigger_source = 'schedule' AND status = 'queued'", conn);
            Assert.Equal(1L, (long)(await count.ExecuteScalarAsync())!);
        }
    }

    [Fact]
    public async Task Claim_ResourceConflict_KeepsQueued_AndTakeoverUsesNewGeneration()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await SeedJobAsync(db, "mirror/t", "t");
            await SeedJobAsync(db, "mirror/t2", "t");
            var requests = new RequestService(db, new ControlStore(db));
            var actor = new ActorContext("tester", ActorRole.Operator);
            var r1 = await requests.SubmitAsync(actor, new SubmitRequest("mirror/t", "k1"), TriggerSource.Cli);
            var r2 = await requests.SubmitAsync(actor, new SubmitRequest("mirror/t2", "k2"), TriggerSource.Cli);

            var workerA = new WorkerLease(db, new ControlStore(db), Options(pg.ConnectionString) with { WorkerInstanceId = "worker-a" });
            var workerB = new WorkerLease(db, new ControlStore(db), Options(pg.ConnectionString) with { WorkerInstanceId = "worker-b" });

            var claimA = await workerA.ClaimAsync();
            Assert.NotNull(claimA);
            Assert.Equal(r1.RequestId, claimA!.RequestId);
            Assert.Equal(1, claimA.ResourceGenerations["mirror:t"]);

            // B 抢同一资源:请求保持排队,不创建尝试
            var claimB = await workerB.ClaimAsync();
            Assert.Null(claimB);
            var stillQueued = await requests.GetAsync(r2.RequestId);
            Assert.Equal("queued", stillQueued!.Status);
            Assert.Empty(stillQueued.Attempts);

            // A 租约过期后由恢复器结束旧尝试,新尝试拿到更大代次
            await using (var conn = await pg.OpenAsync())
            {
                await using var expire = new NpgsqlCommand(
                    "UPDATE control.attempt SET lease_until = now() - interval '1 second' WHERE attempt_id = $1", conn);
                expire.Parameters.AddWithValue(claimA.AttemptId);
                await expire.ExecuteNonQueryAsync();
            }

            Assert.Equal(1, await workerA.RecoverExpiredAsync());
            var claimB2 = await workerB.ClaimAsync();
            Assert.NotNull(claimB2);
            // 接管的是被中断的那条请求(先于 r2 创建),而不是被推迟的 r2
            Assert.Equal(r1.RequestId, claimB2!.RequestId);
            Assert.Equal(2, claimB2.ResourceGenerations["mirror:t"]);
            Assert.Equal(2, claimB2.AttemptNo);

            // 旧尝试不能再写终态
            Assert.False(await workerA.FinishAsync(claimA, AttemptStatus.Succeeded, null));
        }
    }

    [Fact]
    public async Task Batch_CommitIsIdempotent_AndLostResponseRecoversBySameBatchId()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await SeedJobAsync(db, "mirror/t");
            var store = new ControlStore(db);
            var requests = new RequestService(db, store);
            var actor = new ActorContext("tester", ActorRole.Operator);
            var accepted = await requests.SubmitAsync(actor, new SubmitRequest("mirror/t", "batch-key"), TriggerSource.Cli);

            var worker = new WorkerLease(db, store, Options(pg.ConnectionString));
            var claimed = await worker.ClaimAsync();
            Assert.NotNull(claimed);

            await using (var conn = await pg.OpenAsync())
            {
                await using var create = new NpgsqlCommand(
                    "CREATE TABLE IF NOT EXISTS legacy_mirror.target (id bigint PRIMARY KEY, name text)", conn);
                await create.ExecuteNonQueryAsync();
            }

            var coordinator = new BatchCoordinator(db);
            var batchId = await coordinator.EnsurePlanAsync(claimed!, 1, 1, claimed!.Checkpoint, 100, "v1");
            var writes = 0;
            var result = await coordinator.ExecuteAsync(batchId, claimed, 100, 100, "digest",
                async (conn, tx, ct) =>
                {
                    writes++;
                    await using var insert = new NpgsqlCommand(
                        "INSERT INTO legacy_mirror.target (id, name) VALUES (100, 'x') ON CONFLICT DO NOTHING", conn, tx);
                    await insert.ExecuteNonQueryAsync(ct);
                    return new BatchCounts(3, 1, 0, 2, 0);
                });

            Assert.Equal(1, writes);
            Assert.Equal(new BatchCounts(3, 1, 0, 2, 0), result.Counts);

            // 数据库已提交但客户端丢响应:同 batch_id 重试直接读结果,不再执行业务写
            var retry = await coordinator.ExecuteAsync(batchId, claimed, 100, 100, "digest",
                (_, _, _) =>
                {
                    writes++;
                    return Task.FromResult(BatchCounts.Empty);
                });
            Assert.True(retry.AlreadyCommitted);
            Assert.Equal(1, writes);

            var view = await requests.GetAsync(accepted.RequestId);
            Assert.Single(view!.Batches);
            Assert.Equal(100, view.Batches[0].CheckpointAfter);

            Assert.True(await worker.FinishAsync(claimed, AttemptStatus.Succeeded, null));
            var finished = await requests.GetAsync(accepted.RequestId);
            Assert.Equal("succeeded", finished!.Status);
        }
    }

    [Fact]
    public async Task WebInitialization_IsConcurrent_AndRoleRestorationDoesNotRestoreAnOldSession()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            var accounts = new ControlAccounts(db);
            Assert.True(await accounts.NeedsSetupAsync(default));
            const string password = "Fixture-Login-2026!A";
            async Task<bool> InitializeAsync(string name)
            {
                try
                {
                    await accounts.InitializeAsync(name, name, password, default);
                    return true;
                }
                catch (ControlException ex) when (ex.Code == ControlErrors.Conflict)
                {
                    return false;
                }
            }

            var initialized = await Task.WhenAll(InitializeAsync("operator-a"), InitializeAsync("operator-b"));
            Assert.Single(initialized, static success => success);
            var name = initialized[0] ? "operator-a" : "operator-b";
            var user = Assert.IsType<ControlAccount>(await accounts.SignInAsync(name, password, default));
            Assert.True(await accounts.IsCurrentAsync(user.Id, user.Role, user.SessionVersion, default));

            await using var conn = await pg.OpenAsync();
            await using var revoke = new NpgsqlCommand("UPDATE control.app_user SET role = 'viewer'", conn);
            await revoke.ExecuteNonQueryAsync();
            Assert.False(await accounts.NeedsSetupAsync(default));
            Assert.False(await accounts.IsCurrentAsync(user.Id, user.Role, user.SessionVersion, default));
            revoke.CommandText = "UPDATE control.app_user SET role = 'operator'";
            await revoke.ExecuteNonQueryAsync();
            Assert.False(await accounts.IsCurrentAsync(user.Id, user.Role, user.SessionVersion, default));
        }
    }

    [Fact]
    public async Task PasswordChange_RequiresCurrentPassword_RotatesSessionAndRejectsWeakOrReused()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            var accounts = new ControlAccounts(db);
            const string initial = "Fixture-Initial-2026!A";
            const string changed = "Fixture-Changed-2026!B";
            await accounts.InitializeAsync("password-op", "Password Operator", initial, default);
            var user = Assert.IsType<ControlAccount>(await accounts.SignInAsync("password-op", initial, default));
            var actor = new ActorContext($"web:{user.Id:D}", ActorRole.Operator)
            {
                UserId = user.Id,
                SessionVersion = user.SessionVersion,
            };

            var wrongCurrent = await Assert.ThrowsAsync<ControlException>(
                () => accounts.ChangePasswordAsync(actor, "Wrong-Current-2026!X", changed, default));
            Assert.Equal(ControlErrors.Invalid, wrongCurrent.Code);
            var weak = await Assert.ThrowsAsync<ControlException>(
                () => accounts.ChangePasswordAsync(actor, initial, "short-pass1!", default));
            Assert.Equal(ControlErrors.Invalid, weak.Code);
            var reused = await Assert.ThrowsAsync<ControlException>(
                () => accounts.ChangePasswordAsync(actor, initial, initial, default));
            Assert.Equal(ControlErrors.Invalid, reused.Code);

            await accounts.ChangePasswordAsync(actor, initial, changed, default);
            Assert.False(await accounts.IsCurrentAsync(user.Id, user.Role, user.SessionVersion, default));
            Assert.Null(await accounts.SignInAsync("password-op", initial, default));
            var renewed = Assert.IsType<ControlAccount>(await accounts.SignInAsync("password-op", changed, default));
            Assert.True(await accounts.IsCurrentAsync(renewed.Id, renewed.Role, renewed.SessionVersion, default));
        }
    }

    [Fact]
    public async Task WebEdit_FreezesAcceptedRevision_AndUsesFreshCheckpointAfterSourceChange()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await SeedJobAsync(db, "mirror/t");
            await SeedJobAsync(db, "mirror/other", "other");
            var store = new ControlStore(db);
            var requests = new RequestService(db, store);
            var jobs = new JobConfigurationService(db, store);
            var actor = new ActorContext("web-test", ActorRole.Operator);
            var input = new SubmitRequest("mirror/t", "original");
            var original = await requests.SubmitAsync(actor, input, TriggerSource.Web);
            var job = (await jobs.ListAsync()).Single(j => j.JobKey == "mirror/t");
            var edit = new JobSettings(job.Revision, false, 30, "incremental", "replacement", null);
            await jobs.SaveAsync(actor, job.JobId, edit);

            var retry = await requests.SubmitAsync(actor, input, TriggerSource.Web);
            Assert.Equal(original.RequestId, retry.RequestId);
            var conflict = await Assert.ThrowsAsync<ControlException>(
                () => requests.SubmitAsync(actor, input with { JobKey = "mirror/other" }, TriggerSource.Web));
            Assert.Equal(ControlErrors.Conflict, conflict.Code);
            var stale = await Assert.ThrowsAsync<ControlException>(() => jobs.SaveAsync(actor, job.JobId, edit));
            Assert.Equal(ControlErrors.Conflict, stale.Code);
            Assert.Equal(new RequestRevision(1, 1, "incremental", "t"),
                await jobs.GetRequestRevisionAsync(original.RequestId));

            var worker = new WorkerLease(db, store, Options(pg.ConnectionString));
            var claim = Assert.IsType<ClaimedRequest>(await worker.ClaimAsync());
            Assert.Equal("t", claim.SourceTable);
            Assert.Equal(1, claim.SourceEpoch);
            Assert.True(await worker.FinishAsync(claim, AttemptStatus.Succeeded, null));

            await jobs.SaveAsync(actor, job.JobId, edit with { Revision = job.Revision + 1, Enabled = true });
            await requests.SubmitAsync(actor, input with { IdempotencyKey = "replacement" }, TriggerSource.Web);
            var changed = Assert.IsType<ClaimedRequest>(await worker.ClaimAsync());
            Assert.Equal("replacement", changed.SourceTable);
            Assert.Equal(2, changed.SourceEpoch);
            Assert.NotEqual(claim.CheckpointKey, changed.CheckpointKey);
            Assert.Equal(0, changed.Checkpoint);
        }
    }

    [Fact]
    public async Task WorkerRole_CannotWriteCheckpointDirectly()
    {
        var (pg, db) = await MigratedAsync();
        await using (pg)
        {
            await using (var conn = await pg.OpenAsync())
            {
                var roles = await File.ReadAllTextAsync(FindRepoFile("scripts/control/roles.sql"));
                await using var apply = new NpgsqlCommand(roles, conn);
                await apply.ExecuteNonQueryAsync();
            }

            await using var check = await pg.OpenAsync();
            await using var tx = await check.BeginTransactionAsync();
            await using (var setRole = new NpgsqlCommand("SET LOCAL ROLE migrator_worker", check, tx))
            {
                await setRole.ExecuteNonQueryAsync();
            }

            var denied = await Assert.ThrowsAsync<PostgresException>(async () =>
            {
                await using var cmd = new NpgsqlCommand(
                    "UPDATE control.checkpoint SET cursor_value = 1", check, tx);
                await cmd.ExecuteNonQueryAsync();
            });
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, denied.SqlState);
            await tx.RollbackAsync();
        }
    }

    private static string FindRepoFile(string relative)
    {
        var repo = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", ".."));
        var path = Path.Combine(repo, relative.Replace('/', Path.DirectorySeparatorChar));
        if (!File.Exists(path))
        {
            throw new FileNotFoundException($"未找到仓库文件:{path}");
        }

        return path;
    }
}
