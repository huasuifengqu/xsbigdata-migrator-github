using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using MySqlConnector;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Data;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class EtlCutoverRehearsalTests
{
    [Fact(SkipUnless = nameof(IsConfigured), Skip = "Run scripts/test-db/s3-01.ps1")]
    public async Task IndependentEtlCutover_RollsBackToLegacyFromCommittedWatermark_WithTransitionRelay()
    {
        const string table = "s301_append";
        var root = Directory.CreateTempSubdirectory("xsb-s301-rollback-");
        try
        {
            await using var pg = await PgTestDatabase.CreateAsync();
            await using var mysql = await MySqlTestDatabase.CreateAsync();
            await mysql.CreateLegacyControlTablesAsync();
            var password = Guid.NewGuid().ToString("N");
            await using var target = await pg.OpenAsync();
            await CreateRolesAsync(target, password);
            await ExecuteAsync(target, $"""
                GRANT SELECT, UPDATE ON public.control_logs,public.control_devices TO {Old};
                INSERT INTO control_devices (id,legacy_id,name,on_off) VALUES (1,8811,'valve-1',false);
                """);
            await using var source = await mysql.OpenAsync();
            await ExecuteAsync(source, $"""
                CREATE TABLE {table} (ID bigint NOT NULL AUTO_INCREMENT PRIMARY KEY, Name varchar(40)) ENGINE=InnoDB;
                INSERT INTO {table} VALUES (1,'one'),(2,'two');
                CREATE USER 's301_relay'@'%' IDENTIFIED BY '{password}';
                GRANT SELECT, INSERT, UPDATE ON {mysql.DatabaseName}.yw_c_control_log_tbl TO 's301_relay'@'%';
                GRANT SELECT ON {mysql.DatabaseName}.yw_d_controller_tbl TO 's301_relay'@'%';
                """);
            var readOnlySource = new MySqlConnectionStringBuilder(mysql.ConnectionString);
            await ExecuteAsync(source, $"""
                CREATE USER 's301_read'@'%' IDENTIFIED BY '{password}';
                GRANT SELECT ON {mysql.DatabaseName}.* TO 's301_read'@'%';
                """);
            readOnlySource.UserID = "s301_read";
            readOnlySource.Password = password;
            var relaySource = new MySqlConnectionStringBuilder(mysql.ConnectionString) { UserID = "s301_relay", Password = password };
            var old = Login(pg.ConnectionString, Old, password);
            var newWorker = Login(pg.ConnectionString, Worker, password);
            var newCli = Login(pg.ConnectionString, Cli, password);
            var host = CopyLegacyHost(Path.Combine(root.FullName, "old"), rollback: true);
            var rollbackHost = CopyLegacyHost(Path.Combine(root.FullName, "rollback"), rollback: true);
            var sqlite = Path.Combine(Path.GetDirectoryName(host)!, "migrator.db");
            await LegacyAsync(host, old, readOnlySource.ConnectionString, "select", "add", table, "--mode", "incremental", "--every", "1d");
            await LegacyAsync(host, old, readOnlySource.ConnectionString, "run", table);
            Assert.Equal(2L, await WatermarkAsync(target, "legacy"));

            // A later committed source row and config edit are visible in the final frozen import.
            await ExecuteAsync(source, $"INSERT INTO {table} VALUES (3,'three')");
            await LegacyAsync(host, old, readOnlySource.ConnectionString, "run", table);
            Assert.Equal(3L, await WatermarkAsync(target, "legacy"));
            var operatorId = Guid.NewGuid();
            await using (var frozen = Sqlite(sqlite))
            {
                var job = await frozen.SyncJobs.SingleAsync(row => row.Key == "mirror/" + table);
                job.Note = "旧停机窗口最后一次编辑";
                frozen.Users.Add(new User { Id = operatorId, Username = "s301-operator", DisplayName = "旧操作员",
                    PasswordHash = BCrypt.Net.BCrypt.HashPassword(OldPassword, workFactor: 4), Role = "operator" });
                frozen.AuditLogs.Add(new AuditLog { UserId = operatorId, Action = "冻结前修改" });
                await frozen.SaveChangesAsync();
            }
            await ExecuteAsync(target, """
                INSERT INTO legacy_mirror.etl_sync_runs(job_key,started_at,status)
                VALUES ('mirror/s301_append',now(),'running');
                """);
            var db = await CliCommandTests.PrepareAsync(pg);
            await GrantNewRolesAsync(target);
            await ExecuteAsync(target, "GRANT USAGE ON SCHEMA legacy_mirror TO s301_legacy_etl");

            var relayHost = CopyLegacyHost(Path.Combine(root.FullName, "transition"));
            var originalReceiver = CopyLegacyHost(Path.Combine(root.FullName, "original-receiver"));
            await using var oldRelay = WorkerProcessHarness.Start(originalReceiver, "s301-old-receipts",
                LegacyEnvironment(originalReceiver, old, relaySource.ConnectionString), "--relay-only");
            await WaitAsync(() => HoldsRelayLockAsync(target, Old), oldRelay.ReadLog());
            await using var transition = WorkerProcessHarness.Start(relayHost, "s301-transition",
                LegacyEnvironment(relayHost, Login(pg.ConnectionString, Relay, password), relaySource.ConnectionString), "--relay-only");

            await using (var oldSession = new NpgsqlConnection(old))
            {
                await oldSession.OpenAsync();
                await using var active = await oldSession.BeginTransactionAsync();
                await ExecuteAsync(oldSession, $"SELECT pg_advisory_xact_lock({SyncDaemonService.DaemonLockKey})");
                await WriteAccessAsync(pg.DatabaseName, "freeze");
                await RejectLoginAsync(old);
                var blocked = await CliAsync(pg.ConnectionString, mysql.ConnectionString, ["cutover-check", .. Fence(pg.DatabaseName)]);
                Assert.Equal(2, blocked.Exit);
                Assert.Contains("transaction", blocked.Error);
                await WriteAccessAsync(pg.DatabaseName, "open-new", expectedSuccess: false);
                await active.RollbackAsync();
            }
            oldRelay.Kill();
            var transferTimer = Stopwatch.StartNew();
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString, ["cutover-check", .. Fence(pg.DatabaseName)])).RequireSuccess();
            var frozenCopy = Path.Combine(root.FullName, "legacy-frozen.db");
            File.Copy(sqlite, frozenCopy);
            var frozenDump = await BackupAsync(pg.DatabaseName, root.FullName, "legacy-frozen");
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["import-legacy", "--sqlite", frozenCopy, .. Fence(pg.DatabaseName)])).RequireSuccess();
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString, ["confirm-legacy-stop", .. Fence(pg.DatabaseName)])).RequireSuccess();
            Assert.Equal(3L, await WatermarkAsync(target, "control"));
            Assert.Equal("旧停机窗口最后一次编辑", await ScalarAsync<string>(target,
                "SELECT note FROM control.job WHERE job_key='mirror/s301_append'"));
            Assert.Equal(1L, await ScalarAsync<long>(target,
                "SELECT count(*) FROM control.legacy_run WHERE status='interrupted'"));
            Assert.Equal(0L, await ScalarAsync<long>(target, "SELECT count(*) FROM legacy_mirror.etl_sync_runs WHERE status='running'"));
            await ExecuteAsync(target, "UPDATE control.schedule_pointer SET next_due_at=now()+interval '1 day'");

            await mysql.CreateSensorTableAsync();
            await SampleData.InsertSensorRowsAsync(source, "yw_c_sensordata_tbl",
                [(1, 9001, "S-9001", new DateTime(2026, 12, 1, 8, 0, 0), "7.5")]);
            await SampleData.SeedSensorAsync(target);
            await SampleData.SeedDeviceMapAsync(target);
            await ExecuteAsync(source, $"INSERT INTO {table} VALUES (4,'four')");
            var ownership = await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["transfer-mirror-owners", .. Fence(pg.DatabaseName), "--owner", Worker, "--tables", table]);
            ownership.RequireSuccess();
            Assert.Contains("stg_" + table, ownership.Output);
            await WriteAccessAsync(pg.DatabaseName, "open-new");
            await RejectLoginAsync(old);
            var cutoverElapsed = transferTimer.Elapsed.TotalMilliseconds;
            var service = new RequestService(db, new ControlStore(db));
            var first = await QueueAsync(newCli, mysql.ConnectionString, "run", table, "--key", "s301-first");
            var live = await QueueAsync(newCli, mysql.ConnectionString, "run", "$sensorReadings", "--key", "s301-sensor");
            await using (var worker = StartWorker(newWorker, mysql, "s301-live", sourceConnection: readOnlySource.ConnectionString))
            {
                await SuccessAsync(service, first);
                await SuccessAsync(service, live);
            }
            Assert.Equal(4L, await WatermarkAsync(target, "control"));
            Assert.Equal(1L, await ScalarAsync<long>(target, "SELECT count(*) FROM sensor_readings WHERE value=7.5"));

            // Only the S2-08 transition Relay keeps receiver write access across this ETL-only window.
            await WaitAsync(() => HoldsRelayLockAsync(target, Relay), transition.ReadLog());
            var command = await ScalarAsync<long>(target, """
                INSERT INTO control_logs(device_id,act_order,act_type,create_time)
                VALUES (1,'AC-OPEN','1',now()) RETURNING id
                """);
            var memo = $"XS-{command}";
            await WaitAsync(async () => await ScalarAsync<long>(target,
                $"SELECT count(*) FROM public.control_logs WHERE id={command} AND legacy_log_id IS NOT NULL") == 1,
                "transition Relay did not dispatch");
            Assert.Equal(1L, Convert.ToInt64(await ScalarAsync<object>(source,
                $"SELECT count(*) FROM yw_c_control_log_tbl WHERE Memo='{memo}'")));
            await ExecuteAsync(source,
                $"UPDATE yw_c_control_log_tbl SET ExecuteResult='1',ExecuteTime=NOW() WHERE Memo='{memo}'");
            await WaitAsync(async () => await ScalarAsync<long>(target,
                $"SELECT count(*) FROM control_logs WHERE id={command} AND execute_result='1' AND executed_at IS NOT NULL") == 1,
                "transition Relay did not collect receipt");

            var jobId = await ScalarAsync<Guid>(target, "SELECT job_id FROM control.job WHERE job_key='mirror/s301_append'");
            var jobs = new JobConfigurationService(db, new ControlStore(db));
            var jobBefore = (await jobs.GetAsync(jobId))!;
            await jobs.SaveAsync(new ActorContext("s301-operator", ActorRole.Operator) { UserId = operatorId, SessionVersion = 1 }, jobId,
                new JobSettings(jobBefore.Revision, true, 7200, "incremental", table, "接管后新配置"));
            var viewerId = Guid.NewGuid();
            await AddViewerAsync(target, viewerId);
            await ExecuteAsync(source, $"INSERT INTO {table} VALUES (5,'five'),(6,'six'),(7,'seven')");
            var partialId = await QueueAsync(newCli, mysql.ConnectionString, "run", table, "--key", "s301-partial");
            var fault = Path.Combine(root.FullName, "fault");
            await using (var worker = StartWorker(newWorker, mysql, "s301-partial", fault, sourceConnection: readOnlySource.ConnectionString))
            {
                await WaitAsync(() => Task.FromResult(File.Exists(Path.Combine(fault, "after-commit.ready"))),
                    "Worker did not commit its first partial batch");
                Assert.Single((await service.GetAsync(partialId))!.Batches);
                worker.Kill();
            }
            var beforeReturn = await WatermarkAsync(target, "control");
            Assert.Equal(6L, beforeReturn);
            var rollbackTimer = Stopwatch.StartNew();
            await WriteAccessAsync(pg.DatabaseName, "freeze");
            await RejectLoginAsync(newWorker);
            var fallbackDump = await BackupAsync(pg.DatabaseName, root.FullName, "new-frozen");
            var manifest = Path.Combine(Environment.GetEnvironmentVariable("XSBIGDATA_S301_EVIDENCE")!, "rollback-manifest.json");
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString, ["export-cutover", .. Fence(pg.DatabaseName), "--out", manifest]))
                .RequireSuccess();
            using (var exported = JsonDocument.Parse(await File.ReadAllTextAsync(manifest)))
            {
                var pending = Assert.Single(exported.RootElement.GetProperty("unfinishedRequests").EnumerateArray());
                Assert.Equal(partialId, pending.GetProperty("requestId").GetGuid());
                Assert.Single(pending.GetProperty("committedBatches").EnumerateArray());
                Assert.DoesNotContain("password", exported.RootElement.GetRawText(), StringComparison.OrdinalIgnoreCase);
            }
            var rollbackSqlite = Path.Combine(Path.GetDirectoryName(rollbackHost)!, "migrator.db");
            var refused = await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["prepare-legacy-rollback", .. Fence(pg.DatabaseName), "--out", rollbackSqlite]);
            Assert.Equal(1, refused.Exit);
            Assert.False(File.Exists(rollbackSqlite));
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["transfer-mirror-owners", .. Fence(pg.DatabaseName), "--owner", Old, "--tables", table])).RequireSuccess();
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["prepare-legacy-rollback", .. Fence(pg.DatabaseName), "--out", rollbackSqlite, "--retain", partialId.ToString("D")]))
                .RequireSuccess();
            Assert.Equal(beforeReturn, await WatermarkAsync(target, "legacy"));
            await using (var rolled = Sqlite(rollbackSqlite))
            {
                var saved = await rolled.SyncJobs.SingleAsync(row => row.Key == "mirror/" + table);
                Assert.Equal(7200, saved.IntervalSeconds);
                Assert.Equal("接管后新配置", saved.Note);
                var who = await rolled.Users.SingleAsync(user => user.Id == viewerId);
                Assert.True(BCrypt.Net.BCrypt.Verify("Sandbox-viewer-S3!01", who.PasswordHash));
                Assert.True(await rolled.AuditLogs.AnyAsync(audit => audit.UserId == viewerId && audit.Action == "S3-01 新增账号"));
            }
            await WriteAccessAsync(pg.DatabaseName, "open-legacy");
            await RejectLoginAsync(newWorker);
            await LegacyAsync(rollbackHost, old, readOnlySource.ConnectionString, "run", table);
            var oldRunId = await ScalarAsync<long>(target, """
                SELECT max(id) FROM legacy_mirror.etl_sync_runs WHERE job_key='mirror/s301_append' AND status='success'
                """);
            Assert.Equal(beforeReturn, await ScalarAsync<long>(target,
                $"SELECT watermark_before FROM legacy_mirror.etl_sync_runs WHERE id={oldRunId}"));
            Assert.Equal(7L, await WatermarkAsync(target, "legacy"));
            Assert.Equal("1:one,2:two,3:three,4:four,5:five,6:six,7:seven",
                await ScalarAsync<string>(target, $"SELECT string_agg(id||':'||name, ',' ORDER BY id) FROM legacy_mirror.{table}"));
            Assert.Equal("running", (await service.GetAsync(partialId))!.Status);
            await WriteAccessAsync(pg.DatabaseName, "freeze");
            var invalidContinuation = await CliAsync(pg.ConnectionString, mysql.ConnectionString,
                ["record-legacy-continuation", .. Fence(pg.DatabaseName), "--request", partialId.ToString("D"),
                    "--legacy-run", (oldRunId - 1).ToString(System.Globalization.CultureInfo.InvariantCulture)]);
            Assert.NotEqual(0, invalidContinuation.Exit);
            string[] continuation = ["record-legacy-continuation", .. Fence(pg.DatabaseName), "--request", partialId.ToString("D"),
                "--legacy-run", oldRunId.ToString(System.Globalization.CultureInfo.InvariantCulture)];
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString, continuation)).RequireSuccess();
            (await CliAsync(pg.ConnectionString, mysql.ConnectionString, continuation)).RequireSuccess();
            Assert.Equal(1L, await ScalarAsync<long>(target, "SELECT count(*) FROM control.audit_log WHERE action='兼容旧版续接'"));
            Assert.Equal("canceled", (await service.GetAsync(partialId))!.Status);
            Assert.Single((await service.GetAsync(partialId))!.Batches);
            await WriteAccessAsync(pg.DatabaseName, "open-legacy");
            Assert.True(await HoldsRelayLockAsync(target, Relay));
            var comparison = await PsqlAsync(pg.DatabaseName, "etl-cutover-reconcile.sql", "job_key=mirror/" + table);
            comparison.RequireSuccess();
            Assert.Contains(partialId.ToString("D"), comparison.Output);
            await File.WriteAllTextAsync(Path.Combine(Environment.GetEnvironmentVariable("XSBIGDATA_S301_EVIDENCE")!,
                "rollback-reconcile.txt"), comparison.Output);
            Evidence("legacy-rollback", new
            {
                frozenOldWatermark = 3, firstRequestId = first, firstSensorRequestId = live,
                interruptedRequestId = partialId, legacyContinuationRunId = oldRunId,
                originalRequestStatus = "canceled-after-legacy-continuation",
                returnedWatermark = beforeReturn, checkedFinalWatermark = 7, command, exactlyOneReceipt = true,
                cutoverElapsedMs = cutoverElapsed, rollbackElapsedMs = rollbackTimer.Elapsed.TotalMilliseconds,
                pgFrozenSha256 = Fingerprint(frozenDump), pgBeforeReturnSha256 = Fingerprint(fallbackDump),
                sqliteFrozenSha256 = Fingerprint(frozenCopy),
            });
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private static async Task<bool> HoldsRelayLockAsync(NpgsqlConnection pg, string role)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT count(*)=1 FROM pg_locks l JOIN pg_stat_activity a USING(pid)
            WHERE l.locktype='advisory' AND l.granted AND l.objsubid=1 AND a.usename=$1
              AND (l.classid::bigint << 32 | l.objid::bigint)=7813441093
            """, pg);
        cmd.Parameters.AddWithValue(role);
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    private static Task<long> WatermarkAsync(NpgsqlConnection pg, string side) => ScalarAsync<long>(pg,
        side == "legacy" ? "SELECT last_id FROM legacy_mirror.etl_sync_state WHERE job_key='mirror/s301_append'" :
            "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key='mirror/s301_append/default'");
}
