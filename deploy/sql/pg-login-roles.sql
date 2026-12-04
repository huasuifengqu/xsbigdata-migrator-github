-- S2-08 PostgreSQL 登录身份与授权模板(以 DBA 身份执行,不含明文口令)。
-- 先执行控制库迁移与 scripts/control/roles.sql,再执行本文件:
--   psql -v web_password='...' -v etl_password='...' -v relay_password='...' \
--        -v cli_password='...' -v cli_ro_password='...' -v migrate_password='...' \
--        -v legacy_relay_password='...' -f pg-login-roles.sql
-- 口令通过 psql 变量传入,不写入任何文件。

\set ON_ERROR_STOP on

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'migrator_legacy_relay') THEN
        CREATE ROLE migrator_legacy_relay NOLOGIN;
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO migrator_legacy_relay;
DO $$
BEGIN
    IF to_regclass('public.control_logs') IS NOT NULL THEN
        EXECUTE 'GRANT SELECT, UPDATE ON public.control_logs TO migrator_legacy_relay';
    END IF;
    IF to_regclass('public.control_devices') IS NOT NULL THEN
        EXECUTE 'GRANT SELECT, UPDATE ON public.control_devices TO migrator_legacy_relay';
    END IF;
END $$;

-- 每个宿主一个登录身份;口令每次执行时按传入值轮换。
SELECT format('CREATE ROLE %I LOGIN', 'xsb_web') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_web') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_web', :'web_password') \gexec
GRANT migrator_web TO xsb_web;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_etl') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_etl') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_etl', :'etl_password') \gexec
GRANT migrator_worker TO xsb_etl;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_relay') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_relay') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_relay', :'relay_password') \gexec
GRANT migrator_relay TO xsb_relay;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_cli') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_cli') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_cli', :'cli_password') \gexec
GRANT migrator_cli TO xsb_cli;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_cli_ro') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_cli_ro') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_cli_ro', :'cli_ro_password') \gexec
GRANT migrator_query TO xsb_cli_ro;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_migrate') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_migrate') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_migrate', :'migrate_password') \gexec
GRANT migrator_migrate TO xsb_migrate;

SELECT format('CREATE ROLE %I LOGIN', 'xsb_legacy_relay') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'xsb_legacy_relay') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', 'xsb_legacy_relay', :'legacy_relay_password') \gexec
GRANT migrator_legacy_relay TO xsb_legacy_relay;

\echo 'PG 登录身份已就绪:xsb_web / xsb_etl / xsb_relay / xsb_cli / xsb_cli_ro / xsb_migrate / xsb_legacy_relay'
