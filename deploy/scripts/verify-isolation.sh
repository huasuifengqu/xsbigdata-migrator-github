#!/usr/bin/env bash
# S2-08 权限隔离自检:确认 Web/Worker/Relay 各自身份只能做本角色的写入。
# 需要 root 或能读取 /etc/xsbigdata-migrator/*.env 的运维账号;依赖 psql 与 mysql 客户端。
set -uo pipefail

env_dir="${XSBIGDATA_ENV_DIR:-/etc/xsbigdata-migrator}"
failures=0
ok() { printf '  [通过] %s\n' "$*"; }
bad() { printf '  [失败] %s\n' "$*"; failures=$((failures + 1)); }

[[ -d "$env_dir" ]] || { echo "缺少环境目录:$env_dir" >&2; exit 1; }
command -v psql >/dev/null || { echo "缺少 psql 客户端" >&2; exit 1; }
command -v mysql >/dev/null || bad "缺少 mysql 客户端,跳过 MySQL 检查"

load_env() {
    local file="$1"
    [[ -r "$file" ]] || return 1
    set -a
    # shellcheck disable=SC1090
    source "$file"
    set +a
}

CONN_HOST=; CONN_PORT=; CONN_USER=; CONN_PASSWORD=; CONN_DATABASE=
parse_conn() {
    local raw="$1" part key value key_lc
    CONN_HOST=; CONN_PORT=; CONN_USER=; CONN_PASSWORD=; CONN_DATABASE=
    local IFS=';'
    for part in $raw; do
        part="${part%\"}"; part="${part#\"}"
        [[ "$part" == *=* ]] || continue
        key="${part%%=*}"
        value="${part#*=}"
        key="$(printf '%s' "$key" | sed 's/^ *//; s/ *$//')"
        key_lc="$(printf '%s' "$key" | tr '[:upper:]' '[:lower:]')"
        case "$key_lc" in
            host|server) CONN_HOST="$value" ;;
            port) CONN_PORT="$value" ;;
            username|"user id"|user) CONN_USER="$value" ;;
            password) CONN_PASSWORD="$value" ;;
            database|"initial catalog") CONN_DATABASE="$value" ;;
        esac
    done
}

pg_scalar() {
    local conn="$1" sql="$2"
    parse_conn "$conn"
    PGPASSWORD="$CONN_PASSWORD" psql -X -q -h "$CONN_HOST" -p "${CONN_PORT:-5432}" \
        -U "$CONN_USER" -d "$CONN_DATABASE" -Atc "$sql" 2>/dev/null
}

mysql_scalar() {
    local conn="$1" sql="$2"
    parse_conn "$conn"
    MYSQL_PWD="$CONN_PASSWORD" mysql --protocol=TCP -h "$CONN_HOST" -P "${CONN_PORT:-3306}" \
        -u "$CONN_USER" -D "$CONN_DATABASE" --batch --skip-column-names -e "$sql" 2>/dev/null
}

expect_false() {
    local label="$1" value="$2"
    case "${value,,}" in
        f|false) ok "$label" ;;
        *) bad "$label(实际:$value)" ;;
    esac
}

expect_true() {
    local label="$1" value="$2"
    case "${value,,}" in
        t|true) ok "$label" ;;
        *) bad "$label(实际:$value)" ;;
    esac
}

web_pg=""; worker_pg=""; worker_mysql=""; relay_pg=""; legacy_mysql=""
load_env "$env_dir/web.env" && web_pg="${ConnectionStrings__Default:-}"
load_env "$env_dir/worker.env" && worker_pg="${ConnectionStrings__Default:-}" && worker_mysql="${Control__LegacyMySqlConnectionString:-}"
load_env "$env_dir/relay.env" && relay_pg="${ConnectionStrings__Default:-}"
load_env "$env_dir/legacy-relay.env" && legacy_mysql="${ConnectionStrings__LegacyMySql:-}"

echo "== PostgreSQL 角色边界 =="
for pair in "web:$web_pg" "worker:$worker_pg" "relay:$relay_pg"; do
    name="${pair%%:*}"; conn="${pair#*:}"
    if [[ -z "$conn" ]]; then
        bad "$name.env 缺少 ConnectionStrings__Default"
        continue
    fi
    version="$(pg_scalar "$conn" "SELECT max(version) FROM control.schema_migration")"
    if [[ -n "$version" ]]; then
        ok "$name 身份可读控制库版本($version)"
    else
        bad "$name 身份无法读取 control.schema_migration"
    fi
done

if [[ -n "$worker_pg" ]]; then
    expect_false "Worker 不能直接写 control.checkpoint" \
        "$(pg_scalar "$worker_pg" "SELECT has_table_privilege(current_user,'control.checkpoint','INSERT')")"
    expect_false "Worker 不能直接写 control.batch_commit" \
        "$(pg_scalar "$worker_pg" "SELECT has_table_privilege(current_user,'control.batch_commit','UPDATE')")"
    expect_false "Worker 不能读取 control.app_user" \
        "$(pg_scalar "$worker_pg" "SELECT has_table_privilege(current_user,'control.app_user','SELECT')")"
    expect_false "Worker 不能写旧控制日志 public.control_logs" \
        "$(pg_scalar "$worker_pg" "SELECT CASE WHEN to_regclass('public.control_logs') IS NULL THEN 'f' ELSE has_table_privilege(current_user,'public.control_logs','INSERT')::text END")"
fi

if [[ -n "$web_pg" ]]; then
    expect_false "Web 不能直接写 control.checkpoint" \
        "$(pg_scalar "$web_pg" "SELECT has_table_privilege(current_user,'control.checkpoint','INSERT')")"
    expect_true "Web 可以维护 control.app_user" \
        "$(pg_scalar "$web_pg" "SELECT has_table_privilege(current_user,'control.app_user','UPDATE')")"
fi

if [[ -n "$relay_pg" ]]; then
    expect_false "Relay 不能提交作业请求" \
        "$(pg_scalar "$relay_pg" "SELECT has_table_privilege(current_user,'control.request','INSERT')")"
    expect_true "Relay 可以更新心跳" \
        "$(pg_scalar "$relay_pg" "SELECT has_table_privilege(current_user,'control.worker_instance','INSERT')")"
fi

if command -v mysql >/dev/null; then
    echo "== MySQL 角色边界 =="
    if [[ -n "$worker_mysql" ]]; then
        write_privs="$(mysql_scalar "$worker_mysql" "
            SELECT
              (SELECT COUNT(*) FROM information_schema.TABLE_PRIVILEGES
               WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='yw_c_control_log_tbl'
                 AND GRANTEE=CONCAT('''', REPLACE(CURRENT_USER(),'@','''@'''), '''')
                 AND PRIVILEGE_TYPE IN ('INSERT','UPDATE','DELETE'))
            + (SELECT COUNT(*) FROM information_schema.SCHEMA_PRIVILEGES
               WHERE TABLE_SCHEMA=DATABASE()
                 AND GRANTEE=CONCAT('''', REPLACE(CURRENT_USER(),'@','''@'''), '''')
                 AND PRIVILEGE_TYPE IN ('INSERT','UPDATE','DELETE'))
            + (SELECT COUNT(*) FROM information_schema.USER_PRIVILEGES
               WHERE GRANTEE=CONCAT('''', REPLACE(CURRENT_USER(),'@','''@'''), '''')
                 AND PRIVILEGE_TYPE IN ('INSERT','UPDATE','DELETE'))")"
        if [[ "$write_privs" == "0" ]]; then
            ok "Worker 的 MySQL 身份对 yw_c_control_log_tbl 没有写权限"
        else
            bad "Worker 的 MySQL 身份仍有控制日志写权限(计数:$write_privs)"
        fi
    fi

    if [[ -n "$legacy_mysql" ]]; then
        write_privs="$(mysql_scalar "$legacy_mysql" "
            SELECT COUNT(*) FROM information_schema.TABLE_PRIVILEGES
            WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='yw_c_control_log_tbl'
              AND GRANTEE=CONCAT('''', REPLACE(CURRENT_USER(),'@','''@'''), '''')
              AND PRIVILEGE_TYPE IN ('INSERT','UPDATE')")"
        if [[ -n "$write_privs" && "$write_privs" != "0" ]]; then
            ok "过渡 Relay 的 MySQL 身份可写控制日志"
        else
            bad "过渡 Relay 的 MySQL 身份缺少控制日志写权限"
        fi
    fi
fi

echo "== systemd 单元身份 =="
if compgen -G "/etc/systemd/system/xsbigdata-migrator-*.service" >/dev/null; then
    for unit in web worker relay legacy-relay; do
        file="/etc/systemd/system/xsbigdata-migrator-$unit.service"
        if [[ -r "$file" ]]; then
            user="$(sed -n 's/^User=//p' "$file" | head -1)"
            [[ -n "$user" ]] && ok "$unit 单元使用独立用户 $user" || bad "$unit 单元未声明 User="
        else
            bad "缺少单元 $file"
        fi
    done
else
    echo "  [跳过] 未安装 systemd 单元(在目标机安装后复检)"
fi

if (( failures > 0 )); then
    echo "结果:$failures 项失败" >&2
    exit 1
fi

echo "结果:全部通过"
