ALTER TABLE control.app_user ADD COLUMN session_version bigint NOT NULL DEFAULT 1;

CREATE FUNCTION control.revoke_app_user_sessions() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.username, NEW.role, NEW.password_hash, NEW.lockout_until)
        IS DISTINCT FROM ROW(OLD.username, OLD.role, OLD.password_hash, OLD.lockout_until) THEN
        NEW.session_version := OLD.session_version + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_app_user_revoke_sessions
    BEFORE UPDATE OF username, role, password_hash, lockout_until ON control.app_user
    FOR EACH ROW EXECUTE FUNCTION control.revoke_app_user_sessions();

CREATE TABLE control.web_initialization (initialized boolean PRIMARY KEY CHECK (initialized));

INSERT INTO control.web_initialization
SELECT true WHERE EXISTS (SELECT 1 FROM control.app_user WHERE role = 'operator');

CREATE FUNCTION control.mark_web_initialized() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO control.web_initialization VALUES (true) ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_app_user_initialized
    AFTER INSERT OR UPDATE OF role ON control.app_user
    FOR EACH ROW WHEN (NEW.role = 'operator') EXECUTE FUNCTION control.mark_web_initialized();
