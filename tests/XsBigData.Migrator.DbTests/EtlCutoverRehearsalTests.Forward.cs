using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

public sealed partial class EtlCutoverRehearsalTests
{
    [Fact(SkipUnless = nameof(IsConfigured), Skip = "Run scripts/test-db/s3-01.ps1")]
    public async Task Forward_RestoresControlTargetAndWebKeys_ResumesOriginalRequestWithCdcAndSnapshot()
    {
        var root = Directory.CreateTempSubdirectory("xsb-s301-forward-");
        var recoveryName = TestEnvironment.NewDatabaseName("s301_recovered");
        await using var admin = new NpgsqlConnection(TestEnvironment.PgAdmin);
        await admin.OpenAsync();
        var createdRecoveryDb = false;
        try
        {
            await using var pg = await PgTestDatabase.CreateAsync();
            await using var mysql = await MySqlTestDatabase.CreateAsync();
            await mysql.CreateLegacyControlTablesAsync();
            var password = Guid.NewGuid().ToString("N");
            var oldUserId = Guid.NewGuid();
            var viewerId = Guid.NewGuid();
            var sourceAdmin = pg.ConnectionString;
            await using var source = await mysql.OpenAsync();
            await ExecuteAsync(source, """
                CREATE TABLE s301_forward (id bigint AUTO_INCREMENT PRIMARY KEY, name varchar(50)) ENGINE=InnoDB;
                INSERT INTO s301_forward VALUES (1,'one'),(2,'two');
                CREATE TABLE s301_snapshot (id int PRIMARY KEY, name varchar(50)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                INSERT INTO s301_snapshot VALUES (1,'snapshot');
                CREATE TABLE s301_cdc LIKE s301_snapshot;
                INSERT INTO s301_cdc VALUES (1,'baseline');
                """);
            await using var targets = await pg.OpenAsync();
            await CreateRolesAsync(targets, password);
            await EtlStateStore.EnsureSchemaAsync(targets, default);
            var db = await CliCommandTests.PrepareAsync(pg);
            await GrantNewRolesAsync(targets);
            await ExecuteAsync(targets, $"""
                CREATE ROLE s301_new_relay NOLOGIN PASSWORD '{password}';
                GRANT migrator_relay TO s301_new_relay;
                """);
            await using (var cmd = new NpgsqlCommand("""
                INSERT INTO control.app_user (user_id,username,display_name,role,password_hash)
                VALUES ($1,'s301-operator','S301 Operator','operator',$2)
                """, targets))
            {
                cmd.Parameters.AddWithValue(oldUserId);
                cmd.Parameters.AddWithValue(BCrypt.Net.BCrypt.HashPassword(OldPassword, workFactor: 4));
                await cmd.ExecuteNonQueryAsync();
            }
            var oldHost = CopyLegacyHost(Path.Combine(root.FullName, "joint-legacy"));
            await using (var previousRelay = WorkerProcessHarness.Start(oldHost, "s301-joint-legacy",
                LegacyEnvironment(oldHost, Login(sourceAdmin, Relay, password), mysql.ConnectionString), "--relay-only"))
            {
                await WaitAsync(() => HoldsRelayLockAsync(targets, Relay), "legacy receiver did not get its lock");
                await WriteAccessAsync(pg.DatabaseName, "freeze");
                await ExecuteAsync(targets, $"ALTER ROLE {Relay} NOLOGIN");
                previousRelay.Kill();
            }
            await WaitAsync(async () => !await HoldsRelayLockAsync(targets, Relay), "legacy receiver lock was not released");
            await RejectLoginAsync(Login(sourceAdmin, Relay, password));
            (await CliAsync(sourceAdmin, mysql.ConnectionString, ["cutover-check", .. Fence(pg.DatabaseName)])).RequireSuccess();
            await WriteAccessAsync(pg.DatabaseName, "open-new");
            await ExecuteAsync(targets, "ALTER ROLE s301_new_relay LOGIN");
            await using (var nextRelay = WorkerProcessHarness.Start(HostDll("Relay"), "s301-joint-new-heartbeat",
                new Dictionary<string, string>
                {
                    ["ConnectionStrings__Default"] = Login(sourceAdmin, "s301_new_relay", password),
                    ["Control__MigrateOnStart"] = "false",
                    ["Control__Relay__InstanceId"] = "s301-preview",
                }))
            {
                await WaitAsync(async () => await ScalarAsync<long>(targets,
                    "SELECT count(*) FROM control.worker_instance WHERE kind='relay'") == 1, "new heartbeat did not arrive");
                Assert.Equal(0L, await ScalarAsync<long>(targets, "SELECT count(*) FROM public.control_logs"));
            }
            await ExecuteAsync(targets, "DROP OWNED BY s301_new_relay; DROP ROLE s301_new_relay");

            string CutoverCli(string conn) => Login(conn, Cli, password);
            string WorkerLogin(string conn) => Login(conn, Worker, password);
            var cli = CutoverCli(sourceAdmin);
            var service = new RequestService(db, new ControlStore(db));
            var initial = await QueueAsync(cli, mysql.ConnectionString, "run", "s301_forward", "--mode", "incremental", "--key", "s301-fwd-start");
            var snapshot = await QueueAsync(cli, mysql.ConnectionString, "run", "s301_snapshot", "--mode", "full", "--key", "s301-fwd-snapshot");
            var cdc = await QueueAsync(cli, mysql.ConnectionString, "cdc", "s301_cdc", "--key", "s301-fwd-cdc");
            await using (var worker = StartWorker(WorkerLogin(sourceAdmin), mysql, "s301-fwd-initial", cdc: true))
            {
                await SuccessAsync(service, initial);
                await SuccessAsync(service, snapshot);
                await SuccessAsync(service, cdc);
            }
            var cdcPosition = await ScalarAsync<string>(targets,
                "SELECT log_file || ':' || log_position FROM control.mirror_cdc_state WHERE policy='cdc'");
            Assert.NotEmpty(cdcPosition);
            var snapshotBatch = await ScalarAsync<Guid>(targets, "SELECT batch_id FROM control.mirror_snapshot");
            await AddViewerAsync(targets, viewerId);

            var webPort = FreePort();
            using var http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false })
            {
                BaseAddress = new Uri($"http://127.0.0.1:{webPort}"), Timeout = TimeSpan.FromSeconds(10),
            };
            var keys = Directory.CreateDirectory(Path.Combine(root.FullName, "web-keys"));
            var archivedKeys = Directory.CreateDirectory(Path.Combine(root.FullName, "web-keys-backup"));
            var restoredKeys = Directory.CreateDirectory(Path.Combine(root.FullName, "web-keys-restored"));
            await using (var web = StartWeb(sourceAdmin, password, webPort, keys.FullName))
            {
                await WaitForWebAsync(http, web);
                var login = await http.GetStringAsync("/login");
                var token = Regex.Match(login, "name=\"__RequestVerificationToken\"[^>]*value=\"([^\"]+)\"");
                Assert.True(token.Success);
                using var signed = await http.PostAsync("/auth/login", new FormUrlEncodedContent(new Dictionary<string, string>
                {
                    ["username"] = "s301-operator", ["password"] = OldPassword,
                    ["__RequestVerificationToken"] = WebUtility.HtmlDecode(token.Groups[1].Value),
                }));
                Assert.Equal(HttpStatusCode.Redirect, signed.StatusCode);
                Assert.Contains("S301 Operator", await http.GetStringAsync("/"));
                web.Kill();
            }
            foreach (var key in keys.EnumerateFiles("*.xml")) { key.CopyTo(Path.Combine(archivedKeys.FullName, key.Name)); }
            Assert.NotEmpty(archivedKeys.EnumerateFiles("*.xml"));

            await ExecuteAsync(source, "INSERT INTO s301_forward VALUES (3,'three'),(4,'four'),(5,'five')");
            var partial = await QueueAsync(cli, mysql.ConnectionString,
                "run", "s301_forward", "--mode", "incremental", "--key", "s301-fwd-partial");
            var fault = Path.Combine(root.FullName, "fault");
            await using (var worker = StartWorker(WorkerLogin(sourceAdmin), mysql, "s301-fwd-partial", fault))
            {
                await WaitAsync(() => Task.FromResult(File.Exists(Path.Combine(fault, "after-commit.ready"))), "first batch did not commit");
                worker.Kill();
            }
            var partialBeforeBackup = (await service.GetAsync(partial))!;
            var originalBatch = Assert.Single(partialBeforeBackup.Batches).BatchId;
            Assert.Equal(4L, partialBeforeBackup.Batches[0].CheckpointAfter);
            var recoveryTimer = Stopwatch.StartNew();
            await WriteAccessAsync(pg.DatabaseName, "freeze");
            var report = Path.Combine(Environment.GetEnvironmentVariable("XSBIGDATA_S301_EVIDENCE")!, "forward-manifest.json");
            (await CliAsync(sourceAdmin, mysql.ConnectionString,
                ["export-cutover", .. Fence(pg.DatabaseName), "--out", report])).RequireSuccess();
            var incompatible = Path.Combine(root.FullName, "must-not-exist.db");
            var blocked = await CliAsync(sourceAdmin, mysql.ConnectionString,
                ["prepare-legacy-rollback", .. Fence(pg.DatabaseName), "--out", incompatible, "--retain", partial.ToString("D")]);
            Assert.NotEqual(0, blocked.Exit);
            Assert.Contains("CDC ", blocked.Error);
            Assert.False(File.Exists(incompatible));
            using (var exported = JsonDocument.Parse(await File.ReadAllTextAsync(report)))
            {
                Assert.Equal(snapshotBatch, Assert.Single(exported.RootElement.GetProperty("snapshots").EnumerateArray())
                    .GetProperty("batchId").GetGuid());
                Assert.Equal(partial, Assert.Single(exported.RootElement.GetProperty("unfinishedRequests").EnumerateArray())
                    .GetProperty("requestId").GetGuid());
            }

            var backup = await BackupAsync(pg.DatabaseName, root.FullName, "forward");
            var archivedKeyCount = archivedKeys.EnumerateFiles("*.xml").Count();
            foreach (var key in archivedKeys.EnumerateFiles("*.xml")) { key.CopyTo(Path.Combine(restoredKeys.FullName, key.Name)); }
            await ExecuteAsync(admin, $"ALTER DATABASE \"{pg.DatabaseName}\" ALLOW_CONNECTIONS false");
            await targets.CloseAsync();
            await ExecuteAsync(admin, $"CREATE DATABASE \"{recoveryName}\" TEMPLATE template0");
            createdRecoveryDb = true;
            await RestoreAsync(recoveryName, backup);
            var restored = new NpgsqlConnectionStringBuilder(sourceAdmin) { Database = recoveryName }.ConnectionString;
            await using var restoredAdmin = new NpgsqlConnection(restored);
            await restoredAdmin.OpenAsync();
            await WriteAccessAsync(recoveryName, "open-new");
            await using (var stale = new NpgsqlConnection(WorkerLogin(sourceAdmin)))
            {
                var fenced = await Assert.ThrowsAsync<PostgresException>(async () => await stale.OpenAsync());
                Assert.Equal("55000", fenced.SqlState);
            }
            await RejectLoginAsync(Login(restored, Old, password));
            var restoredDb = new ControlDatabase(restored);
            var restoredService = new RequestService(restoredDb, new ControlStore(restoredDb));
            var resumedWorker = WorkerLogin(restored);
            await using var recovered = StartWorker(resumedWorker, mysql, "s301-fwd-recovered", cdc: true);
            var resumed = await SuccessAsync(restoredService, partial);
            Assert.Equal(new[] { "interrupted", "succeeded" }, resumed.Attempts.Select(row => row.Status));
            Assert.Equal(originalBatch, resumed.Batches[0].BatchId);
            Assert.Equal(5L, resumed.Batches.Max(row => row.CheckpointAfter));
            Assert.Equal(5L, await ScalarAsync<long>(restoredAdmin, "SELECT count(*) FROM legacy_mirror.s301_forward"));
            Assert.Equal(cdcPosition, await ScalarAsync<string>(restoredAdmin, "SELECT log_file || ':' || log_position FROM control.mirror_cdc_state"));
            Assert.Equal(snapshotBatch, await ScalarAsync<Guid>(restoredAdmin, "SELECT batch_id FROM control.mirror_snapshot"));
            Assert.Equal("baseline", await ScalarAsync<string>(restoredAdmin, "SELECT name FROM legacy_mirror.s301_cdc WHERE id=1"));
            Assert.Equal("snapshot", await ScalarAsync<string>(restoredAdmin, "SELECT name FROM legacy_mirror.s301_snapshot WHERE id=1"));
            Assert.Equal(1L, await ScalarAsync<long>(restoredAdmin, $"SELECT count(*) FROM control.audit_log WHERE user_id='{viewerId}'"));

            await using var webAfter = StartWeb(restored, password, webPort, restoredKeys.FullName);
            await WaitForWebAsync(http, webAfter);
            Assert.Contains(partial.ToString("D"), await http.GetStringAsync($"/requests/{partial:D}"));
            var recoveredMs = recoveryTimer.Elapsed.TotalMilliseconds;
            await ExecuteAsync(source, "INSERT INTO s301_forward VALUES (6,'six')");
            var firstAfter = await QueueAsync(CutoverCli(restored), mysql.ConnectionString,
                "run", "s301_forward", "--mode", "incremental", "--key", "s301-fwd-first-after");
            var after = await SuccessAsync(restoredService, firstAfter);
            Assert.Equal(6L, after.Batches.Max(row => row.CheckpointAfter));
            Assert.Equal("1:one,2:two,3:three,4:four,5:five,6:six", await ScalarAsync<string>(restoredAdmin,
                "SELECT string_agg(id||':'||name, ',' ORDER BY id) FROM legacy_mirror.s301_forward"));

            // The unchanged MySQL source can continue from its saved CDC coordinate.
            await ExecuteAsync(source, "UPDATE s301_cdc SET name='continued' WHERE id=1");
            var continuedCdc = await QueueAsync(CutoverCli(restored), mysql.ConnectionString,
                "cdc", "s301_cdc", "--key", "s301-fwd-cdc-continued");
            await SuccessAsync(restoredService, continuedCdc);
            var advancedCdcPosition = await ScalarAsync<string>(restoredAdmin,
                "SELECT log_file || ':' || log_position FROM control.mirror_cdc_state");
            Assert.NotEqual(cdcPosition, advancedCdcPosition);
            Assert.Equal("continued", await ScalarAsync<string>(restoredAdmin, "SELECT name FROM legacy_mirror.s301_cdc WHERE id=1"));

            // pg_restore allocates a new target OID. Preserve the historical publication and explicitly establish a new baseline.
            Assert.True(await ScalarAsync<bool>(restoredAdmin, """
                SELECT target_oid <> 'legacy_mirror.s301_snapshot'::regclass::oid FROM control.mirror_snapshot
                """));
            await ExecuteAsync(source, "UPDATE s301_snapshot SET name='rebuilt' WHERE id=1");
            var staleLineage = await QueueAsync(CutoverCli(restored), mysql.ConnectionString,
                "run", "s301_snapshot", "--mode", "full", "--key", "s301-fwd-snapshot-stale");
            var staleSnapshot = await WorkerEndToEndTests.WaitTerminalAsync(restoredService, staleLineage, Deadline);
            Assert.Equal("failed", staleSnapshot.Status);
            Assert.Contains("目标对象", staleSnapshot.LastError);
            Assert.Equal("snapshot", await ScalarAsync<string>(restoredAdmin, "SELECT name FROM legacy_mirror.s301_snapshot WHERE id=1"));
            (await CliAsync(CutoverCli(restored), mysql.ConnectionString,
                "select", "add", "s301_snapshot", "--mode", "full", "--new-source-epoch")).RequireSuccess();
            var rebuilt = await QueueAsync(CutoverCli(restored), mysql.ConnectionString,
                "run", "s301_snapshot", "--mode", "full", "--key", "s301-fwd-snapshot-rebuild");
            await SuccessAsync(restoredService, rebuilt);
            Assert.Equal("rebuilt", await ScalarAsync<string>(restoredAdmin, "SELECT name FROM legacy_mirror.s301_snapshot WHERE id=1"));
            Assert.Equal(1L, await ScalarAsync<long>(restoredAdmin, "SELECT count(*) FROM control.mirror_snapshot WHERE source_epoch=2"));
            Evidence("compatible-forward", new
            {
                restoredRequestId = partial, preservedBatchId = originalBatch, firstRequestIdAfterRecovery = firstAfter,
                snapshotBatch, cdcPosition, initialRows = 2, rowsAfterResumed = 5, firstCheckpointAfterRecovery = 6,
                continuedCdc, advancedCdcPosition, staleLineageRejected = true, rebuiltSnapshotRequestId = rebuilt,
                rebuiltSnapshotEpoch = 2,
                archivedKeyCount, oldWebCookieAccepted = true, recoveryElapsedMs = recoveredMs,
                pgBackupSha256 = Fingerprint(backup), staleDatabaseFenced = true, jointWindowReceiver = "heartbeat-only",
            });
        }
        finally
        {
            if (createdRecoveryDb) { await ExecuteAsync(admin, $"DROP DATABASE \"{recoveryName}\" WITH (FORCE)"); }
            root.Delete(recursive: true);
        }
    }

    private static WorkerProcessHarness StartWeb(string pg, string password, int port, string keys) =>
        WorkerProcessHarness.Start(HostDll("Web"), $"s301-web-{port}", new Dictionary<string, string>
        {
            ["ConnectionStrings__Default"] = Login(pg, Web, password), ["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}",
            ["Control__MigrateOnStart"] = "false", ["Control__Web__KeyPath"] = keys, ["Migrator__CookieSecure"] = "none",
        });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static Task WaitForWebAsync(HttpClient http, WorkerProcessHarness web) => WaitAsync(async () =>
    {
        try
        {
            using var response = await http.GetAsync("/health/ready");
            return response.IsSuccessStatusCode;
        }
        catch (HttpRequestException) when (!web.HasExited) { return false; }
    }, "Web did not become ready");
}
