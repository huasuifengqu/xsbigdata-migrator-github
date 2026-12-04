using Npgsql;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.DbTests.Infrastructure;

namespace XsBigData.Migrator.DbTests;

/// <summary>
/// S1-04:同一快照导入两次无额外行;账号/角色/审计/水位/时间按字段核对;
/// 旧 running 先登记 legacy-running,确认后才标 interrupted;导出不含凭据内容。
/// </summary>
public sealed class LegacyImportTests
{
    [Fact]
    public async Task Import_IsIdempotent_PreservesIdentityAndWatermarks_AndConfirmsLegacyStops()
    {
        await using var pg = await PgTestDatabase.CreateAsync();
        var db = new ControlDatabase(pg.ConnectionString);
        await db.MigrateAsync();
        const string fixturePassword = "fixture-legacy-operator-123";
        var fixtureHash = BCrypt.Net.BCrypt.HashPassword(fixturePassword, workFactor: 4);
        await using var sqlite = await SqliteTestDatabase.CreateAsync(passwordHash: fixtureHash);

        await using (var conn = await pg.OpenAsync())
        {
            await EtlStateStore.EnsureSchemaAsync(conn, default);
            await using var seed = new NpgsqlCommand("""
                INSERT INTO legacy_mirror.etl_sync_state (job_key, last_id, last_run_at)
                VALUES ('mirror/yw_test_table', 42, '2026-12-01 09:00:00');
                INSERT INTO legacy_mirror.etl_sync_runs (job_key, started_at, status)
                VALUES ('mirror/yw_test_table', '2026-12-01 09:00:00', 'running');
                """, conn);
            await seed.ExecuteNonQueryAsync();
        }

        var service = new LegacyImportService(db, new ControlStore(db));
        var first = await service.ImportAsync(sqlite.Path);
        var second = await service.ImportAsync(sqlite.Path);

        Assert.Equal(1, first.UsersInserted);
        Assert.Equal(1, first.AuditsInserted);
        Assert.True(first.JobsCreated >= 2);
        Assert.Equal(1, first.CheckpointsUpserted);
        Assert.Equal(1, first.LegacyRunsImported);
        Assert.Equal(0, second.UsersInserted);
        Assert.Equal(0, second.AuditsInserted);
        Assert.Equal(0, second.JobsCreated);
        Assert.Equal(0, second.LegacyRunsImported);

        await using var check = await pg.OpenAsync();
        await using (var user = new NpgsqlCommand(
                         "SELECT username, display_name, role, password_hash, created_at FROM control.app_user", check))
        await using (var reader = await user.ExecuteReaderAsync())
        {
            await reader.ReadAsync();
            Assert.Equal("operator1", reader.GetString(0));
            Assert.Equal("测试操作员", reader.GetString(1));
            Assert.Equal("operator", reader.GetString(2));
            Assert.Equal(fixtureHash, reader.GetString(3));
            Assert.Equal(new DateTimeOffset(2026, 12, 1, 1, 0, 0, TimeSpan.Zero),
                reader.GetFieldValue<DateTimeOffset>(4));
        }

        Assert.Equal(1L, await ScalarAsync(check,
            "SELECT count(*) FROM control.audit_log WHERE legacy_audit_id IS NOT NULL"));
        Assert.Equal(42L, await ScalarAsync(check,
            "SELECT cursor_value FROM control.checkpoint WHERE checkpoint_key = 'mirror/yw_test_table/default'"));
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 1, 0, 0, TimeSpan.Zero),
            await DateAsync(check, "SELECT source_updated_at FROM control.checkpoint WHERE checkpoint_key = 'mirror/yw_test_table/default'"));
        Assert.Equal("legacy-running", await TextAsync(check,
            "SELECT status FROM control.legacy_run WHERE legacy_run_id = (SELECT min(legacy_run_id) FROM control.legacy_run)"));

        Assert.Equal(1, await service.ConfirmLegacyStoppedAsync());
        Assert.Equal(0, await service.ConfirmLegacyStoppedAsync());
        Assert.Equal("interrupted", await TextAsync(check,
            "SELECT status FROM control.legacy_run WHERE legacy_run_id = (SELECT min(legacy_run_id) FROM control.legacy_run)"));

        var export = await service.ExportAsync();
        Assert.Equal(1, export.Users);
        Assert.Equal(1, export.Checkpoints);
        Assert.DoesNotContain("$2a$", export.Json);
        Assert.DoesNotContain("PasswordHash", export.Json);

        var accounts = new ControlAccounts(db);
        Assert.False(await accounts.NeedsSetupAsync(default));
        var signedIn = await accounts.SignInAsync("operator1", fixturePassword, default);
        Assert.NotNull(signedIn);
        Assert.Equal("operator", signedIn.Role);
        await using var lockUser = new NpgsqlCommand("UPDATE control.app_user SET lockout_until = now() + interval '1 minute'", check);
        await lockUser.ExecuteNonQueryAsync();
        Assert.False(await accounts.IsCurrentAsync(signedIn.Id, signedIn.Role, signedIn.SessionVersion, default));
        Assert.Null(await accounts.SignInAsync("operator1", fixturePassword, default));
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    private static async Task<DateTimeOffset> DateAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return await cmd.ExecuteScalarAsync() switch
        {
            DateTimeOffset offset => offset,
            DateTime utc => new DateTimeOffset(utc.ToUniversalTime()),
            var other => throw new InvalidOperationException($"意外的时间值:{other}"),
        };
    }

    private static async Task<string> TextAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (string)(await cmd.ExecuteScalarAsync())!;
    }
}
