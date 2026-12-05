-- Dedicated ETL login identities only. Invoke with psql -v for db, old_roles, new_roles and phase.
\set ON_ERROR_STOP on
BEGIN;
SELECT set_config('xsb.cutover.database', :'db', true),
       set_config('xsb.cutover.old_roles', :'old_roles', true),
       set_config('xsb.cutover.new_roles', :'new_roles', true),
       set_config('xsb.cutover.phase', :'phase', true);

DO $cutover$
DECLARE
    old_roles text[] := regexp_split_to_array(current_setting('xsb.cutover.old_roles'), '\s*,\s*');
    new_roles text[] := regexp_split_to_array(current_setting('xsb.cutover.new_roles'), '\s*,\s*');
    roles text[] := old_roles || new_roles;
    phase text := current_setting('xsb.cutover.phase');
    role_name text;
BEGIN
    IF current_database() <> current_setting('xsb.cutover.database') OR
       phase NOT IN ('freeze', 'open-new', 'open-legacy') THEN
        RAISE EXCEPTION 'unexpected database or cutover phase';
    END IF;
    IF '' = ANY(roles) OR cardinality(roles) <> (SELECT count(DISTINCT x) FROM unnest(roles) x) OR
       cardinality(roles) <> (SELECT count(*) FROM pg_roles
           WHERE rolname=ANY(roles) AND NOT (rolsuper OR rolbypassrls OR rolreplication OR rolcreaterole)) THEN
        RAISE EXCEPTION 'old and new roles must be distinct and use dedicated non-privileged identities';
    END IF;
    IF EXISTS (SELECT FROM pg_roles login CROSS JOIN pg_roles fenced
        WHERE login.rolcanlogin AND NOT login.rolsuper AND fenced.rolname=ANY(roles)
          AND login.rolname<>fenced.rolname AND pg_has_role(login.oid,fenced.oid,'MEMBER')) THEN
        RAISE EXCEPTION 'another login can assume a fenced role';
    END IF;

    IF phase = 'freeze' THEN
        FOREACH role_name IN ARRAY roles LOOP
            EXECUTE format('ALTER ROLE %I NOLOGIN', role_name);
        END LOOP;
        RETURN;
    END IF;

    -- Same key as SyncDaemonService.DaemonLockKey, used by the original daemon and write CLI.
    IF NOT pg_try_advisory_xact_lock(x'5853424947444154'::bit(64)::bigint) OR
       EXISTS (SELECT FROM pg_roles WHERE rolname=ANY(roles) AND rolcanlogin) OR
       EXISTS (SELECT FROM pg_stat_activity WHERE usename=ANY(roles) AND backend_type='client backend') OR
       EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database()) THEN
        RAISE EXCEPTION 'opening write access requires the old lock, all roles frozen and no sessions or prepared transactions';
    END IF;
    FOREACH role_name IN ARRAY CASE WHEN phase='open-new' THEN new_roles ELSE old_roles END LOOP
        EXECUTE format('ALTER ROLE %I LOGIN', role_name);
    END LOOP;
END
$cutover$;
COMMIT;
