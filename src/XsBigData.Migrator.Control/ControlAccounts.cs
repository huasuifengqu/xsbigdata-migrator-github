using Npgsql;
using NpgsqlTypes;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Control;

public sealed record ControlAccount(Guid Id, string Username, string DisplayName, string Role, long SessionVersion);

public sealed record AuditEntry(long Id, DateTimeOffset CreatedAt, string Action, string? Detail, string? UserDisplayName);

public sealed class ControlAccounts(ControlDatabase database)
{
    public async Task<IReadOnlyList<AuditEntry>> ListAuditAsync(long? beforeId, int limit, CancellationToken ct = default)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT a.audit_id, a.created_at, a.action, a.detail, u.display_name
            FROM control.audit_log a LEFT JOIN control.app_user u ON u.user_id = a.user_id
            WHERE $1 IS NULL OR a.audit_id < $1 ORDER BY a.audit_id DESC LIMIT $2
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)beforeId ?? DBNull.Value });
        cmd.Parameters.AddWithValue(Math.Clamp(limit, 1, 100));
        var entries = new List<AuditEntry>();
        await using var row = await cmd.ExecuteReaderAsync(ct);
        while (await row.ReadAsync(ct))
        {
            entries.Add(new AuditEntry(row.GetInt64(0), row.GetFieldValue<DateTimeOffset>(1),
                row.GetString(2), row.IsDBNull(3) ? null : row.GetString(3), row.IsDBNull(4) ? null : row.GetString(4)));
        }

        return entries;
    }

    public async Task<bool> NeedsSetupAsync(CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT NOT EXISTS (SELECT 1 FROM control.web_initialization)", conn);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    public async Task InitializeAsync(string username, string displayName, string password, CancellationToken ct)
    {
        username = username.Trim();
        displayName = displayName.Trim();
        if (username.Length is < 3 or > 100 || displayName.Length is < 1 or > 100)
        {
            throw new ControlException(ControlErrors.Invalid, "账号需为 3–100 个字符，显示名需为 1–100 个字符");
        }

        if (PasswordPolicy.Validate(password, username, displayName) is { } problem)
        {
            throw new ControlException(ControlErrors.Invalid, problem);
        }

        if (!await NeedsSetupAsync(ct))
        {
            throw new ControlException(ControlErrors.Conflict, "系统已初始化，请直接登录");
        }

        var hash = PasswordHasher.Hash(password);
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var id = RequestId.New();
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO control.app_user (user_id, username, display_name, password_hash, role)
            SELECT $1, $2, $3, $4, 'operator'
            WHERE NOT EXISTS (SELECT 1 FROM control.web_initialization)
            ON CONFLICT DO NOTHING
            """, conn, tx);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(username);
        cmd.Parameters.AddWithValue(displayName);
        cmd.Parameters.AddWithValue(hash);
        if (await cmd.ExecuteNonQueryAsync(ct) == 0)
        {
            throw new ControlException(ControlErrors.Conflict, "系统已初始化或账号已存在");
        }

        await WriteAuditAsync(conn, tx, id, "初始化管理员", username, ct);
        await tx.CommitAsync(ct);
    }

    public async Task<ControlAccount?> SignInAsync(string username, string password, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        ControlAccount? user = null;
        var hash = PasswordHasher.DummyHash;
        var locked = false;
        await using (var query = new NpgsqlCommand("""
            SELECT user_id, username, display_name, role, session_version, password_hash,
                   COALESCE(lockout_until > clock_timestamp(), false)
            FROM control.app_user WHERE username = $1 FOR UPDATE
            """, conn, tx))
        {
            query.Parameters.AddWithValue(username.Trim());
            await using var row = await query.ExecuteReaderAsync(ct);
            if (await row.ReadAsync(ct))
            {
                user = Read(row);
                hash = row.GetString(5);
                locked = row.GetBoolean(6);
            }
        }

        var validPassword = VerifyPassword(password, locked ? PasswordHasher.DummyHash : hash);
        if (user is null || locked)
        {
            return null;
        }

        await using var update = new NpgsqlCommand("""
            UPDATE control.app_user
            SET failed_login_count = CASE WHEN $2 THEN 0
                    WHEN lockout_until IS NOT NULL THEN 1 ELSE failed_login_count + 1 END,
                lockout_until = CASE WHEN NOT $2 AND lockout_until IS NULL AND failed_login_count >= 4
                    THEN clock_timestamp() + interval '15 minutes' ELSE NULL END
            WHERE user_id = $1
            RETURNING session_version
            """, conn, tx);
        update.Parameters.AddWithValue(user.Id);
        update.Parameters.AddWithValue(validPassword);
        var version = (long)(await update.ExecuteScalarAsync(ct))!;
        await WriteAuditAsync(conn, tx, user.Id, validPassword ? "登录成功" : "登录失败", null, ct);
        await tx.CommitAsync(ct);
        return validPassword ? user with { SessionVersion = version } : null;
    }

    /// <summary>登录用户修改自己的口令:校验当前口令、轮换会话版本使其余会话失效、写审计。</summary>
    public async Task ChangePasswordAsync(ActorContext actor, string currentPassword, string newPassword, CancellationToken ct)
    {
        if (actor.UserId is not Guid userId)
        {
            throw new ControlException(ControlErrors.Forbidden, "当前身份不支持修改密码");
        }

        await using var conn = await database.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        string username;
        string displayName;
        string hash;
        long sessionVersion;
        bool locked;
        await using (var query = new NpgsqlCommand("""
            SELECT username, display_name, password_hash, session_version,
                   COALESCE(lockout_until > clock_timestamp(), false)
            FROM control.app_user WHERE user_id = $1 FOR UPDATE
            """, conn, tx))
        {
            query.Parameters.AddWithValue(userId);
            await using var row = await query.ExecuteReaderAsync(ct);
            if (!await row.ReadAsync(ct))
            {
                throw new ControlException(ControlErrors.NotFound, "账号不存在");
            }

            username = row.GetString(0);
            displayName = row.GetString(1);
            hash = row.GetString(2);
            sessionVersion = row.GetInt64(3);
            locked = row.GetBoolean(4);
        }

        if (locked || (actor.SessionVersion is long expected && expected != sessionVersion))
        {
            throw new ControlException(ControlErrors.Forbidden, "会话已失效，请重新登录");
        }

        if (!VerifyPassword(currentPassword, hash))
        {
            throw new ControlException(ControlErrors.Invalid, "当前密码不正确");
        }

        if (string.Equals(currentPassword, newPassword, StringComparison.Ordinal))
        {
            throw new ControlException(ControlErrors.Invalid, "新密码不能与当前密码相同");
        }

        if (PasswordPolicy.Validate(newPassword, username, displayName) is { } problem)
        {
            throw new ControlException(ControlErrors.Invalid, problem);
        }

        await using (var update = new NpgsqlCommand("""
            UPDATE control.app_user
            SET password_hash = $2, session_version = session_version + 1,
                failed_login_count = 0, lockout_until = NULL
            WHERE user_id = $1
            """, conn, tx))
        {
            update.Parameters.AddWithValue(userId);
            update.Parameters.AddWithValue(PasswordHasher.Hash(newPassword));
            await update.ExecuteNonQueryAsync(ct);
        }

        await WriteAuditAsync(conn, tx, userId, "修改密码", username, ct);
        await tx.CommitAsync(ct);
    }

    public async Task<bool> IsCurrentAsync(Guid id, string role, long version, CancellationToken ct)
    {
        await using var conn = await database.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT 1 FROM control.app_user
                WHERE user_id = $1 AND role = $2 AND session_version = $3
                  AND (lockout_until IS NULL OR lockout_until <= clock_timestamp())
            )
            """, conn);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(role);
        cmd.Parameters.AddWithValue(version);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    internal static async Task RequireOperatorAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, ActorContext actor, CancellationToken ct)
    {
        if (!actor.IsOperator)
        {
            throw new ControlException(ControlErrors.Forbidden, "仅 operator 角色可执行此操作");
        }

        if (actor.UserId is not Guid userId)
        {
            return;
        }

        await using var cmd = new NpgsqlCommand("""
            SELECT 1 FROM control.app_user
            WHERE user_id = $1 AND role = 'operator' AND session_version = $2
                AND (lockout_until IS NULL OR lockout_until <= clock_timestamp())
            FOR SHARE
            """, conn, tx);
        cmd.Parameters.AddWithValue(userId);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)actor.SessionVersion ?? DBNull.Value });
        if (await cmd.ExecuteScalarAsync(ct) is null)
        {
            throw new ControlException(ControlErrors.Forbidden, "会话已失效，请重新登录");
        }
    }

    internal static async Task WriteAuditAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Guid? userId, string action, string? detail, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO control.audit_log (user_id, action, detail) VALUES ($1, $2, $3)", conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)userId ?? DBNull.Value });
        cmd.Parameters.AddWithValue(action);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)detail ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static bool VerifyPassword(string password, string hash)
    {
        try
        {
            return PasswordHasher.Verify(password, hash);
        }
        catch (BCrypt.Net.SaltParseException)
        {
            // 遗留库可能包含无法使用的哈希。按无效凭据处理并保留失败计数。
            PasswordHasher.Verify(password, PasswordHasher.DummyHash);
            return false;
        }
    }

    private static ControlAccount Read(NpgsqlDataReader row) =>
        new(row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetString(3), row.GetInt64(4));
}
