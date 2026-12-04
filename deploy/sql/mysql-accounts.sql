-- S2-08 MySQL 账号模板(以老库 DBA 身份执行;口令占位符由维护方替换,不入库)。
-- 目标:Worker/CLI 只有源表 SELECT;只有过渡 Relay 能写控制日志。

-- 1) 源库只读账号:Worker 镜像/传感器/历史/普查与 CLI 表目录共用。
CREATE USER IF NOT EXISTS 'xsb_etl_ro'@'%' IDENTIFIED BY '<worker-readonly-password>';
GRANT SELECT ON kyzhty.* TO 'xsb_etl_ro'@'%';
GRANT SELECT ON kyzhty_new.* TO 'xsb_etl_ro'@'%';
GRANT SELECT ON kyzhty_xs.* TO 'xsb_etl_ro'@'%';
-- 明确不授予:yw_c_control_log_tbl 的 INSERT/UPDATE/DELETE。

-- 2) 过渡 Relay 写账号:只写老库控制日志,供旧采集机消费。
CREATE USER IF NOT EXISTS 'xsb_legacy_relay'@'%' IDENTIFIED BY '<legacy-relay-password>';
GRANT SELECT, INSERT, UPDATE ON kyzhty_new.yw_c_control_log_tbl TO 'xsb_legacy_relay'@'%';
GRANT SELECT ON kyzhty_new.yw_d_controller_tbl TO 'xsb_legacy_relay'@'%';
-- S4-02 幂等收件表:先按 deploy/sql/valve-legacy-receipt.sql 建表再由维护方授权。
GRANT SELECT, INSERT, UPDATE ON kyzhty_new.xs_valve_receipt TO 'xsb_legacy_relay'@'%';

-- 3) 复核(应为 0 行写权限):
-- SELECT TABLE_SCHEMA, TABLE_NAME, PRIVILEGE_TYPE
-- FROM information_schema.TABLE_PRIVILEGES
-- WHERE GRANTEE = "'xsb_etl_ro'@'%'"
--   AND TABLE_NAME = 'yw_c_control_log_tbl';
FLUSH PRIVILEGES;
