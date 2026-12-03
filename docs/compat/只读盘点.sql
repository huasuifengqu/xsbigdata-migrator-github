-- S0-03 老库只读盘点脚本（仅 SELECT / SHOW，可在获准环境直接执行）
-- 用法: mysql -u <只读账号> -p -h <host> -P <port> -N -B < 只读盘点.sql
-- 输出用于填写《S0-03 兼容行为与现场能力》第 2.4 节“现场待查项”。

-- 1. 库/引擎/表规模
SELECT 'SIZE', TABLE_SCHEMA, ENGINE, TABLE_TYPE, COUNT(*) AS tables_cnt
FROM information_schema.TABLES
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs')
GROUP BY TABLE_SCHEMA, ENGINE, TABLE_TYPE;

-- 2. 大表清单（按行数降序）
SELECT 'TOP', TABLE_SCHEMA, TABLE_NAME, TABLE_ROWS, ROUND((IFNULL(DATA_LENGTH,0)+IFNULL(INDEX_LENGTH,0))/1024/1024, 2) AS mb, ENGINE
FROM information_schema.TABLES
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs') AND TABLE_TYPE = 'BASE TABLE'
ORDER BY TABLE_ROWS DESC
LIMIT 100;

-- 3. 视图与外键
SELECT 'VIEW', TABLE_SCHEMA, TABLE_NAME FROM information_schema.VIEWS
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs');

SELECT 'FK', TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, REFERENCED_TABLE_SCHEMA, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
FROM information_schema.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs') AND REFERENCED_TABLE_NAME IS NOT NULL
ORDER BY TABLE_SCHEMA, TABLE_NAME;

-- 4. 主键/自增列（逐表确认增量能力）
SELECT 'PK', TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_KEY, EXTRA
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs')
  AND (COLUMN_KEY = 'PRI' OR EXTRA LIKE '%auto_increment%')
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION;

-- 5. 阀门控制日志：重复与在途（已知 249 组重复 / 128 条在途，现场复核）
SELECT 'CTRL_DUP', Device_ID, ActOrder, COUNT(*) AS c
FROM kyzhty_new.yw_c_control_log_tbl
GROUP BY Device_ID, ActOrder
HAVING c > 1
ORDER BY c DESC
LIMIT 50;

SELECT 'CTRL_INFLIGHT', ID, Device_ID, ActOrder, Memo, CreateTime, ScheduledTime
FROM kyzhty_new.yw_c_control_log_tbl
WHERE ExecuteTime IS NULL
ORDER BY ID
LIMIT 200;

SELECT 'CTRL_INDEX', INDEX_NAME, COLUMN_NAME, NON_UNIQUE
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = 'kyzhty_new' AND TABLE_NAME = 'yw_c_control_log_tbl';

-- 6. 读数重复检查（大表请在低峰执行或改为采样）
SELECT 'SENSOR_DUP', Device_ID, ReportTime, COUNT(*) AS c
FROM kyzhty_new.yw_c_sensordata_tbl
GROUP BY Device_ID, ReportTime
HAVING c > 1
LIMIT 50;

-- 7. 关键表结构（列级类型/可空/默认值）
SELECT 'COL', TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, COLUMN_KEY, EXTRA
FROM information_schema.COLUMNS
WHERE (TABLE_SCHEMA = 'kyzhty_new' AND TABLE_NAME IN (
        'yw_c_sensordata_tbl', 'yw_c_sensordata_tbl_copy2', 'yw_c_control_log_tbl',
        'yw_d_sensor_tbl', 'yw_a_autocontrol_log_tbl'))
   OR (TABLE_SCHEMA = 'kyzhty' AND TABLE_NAME = 'yw_c_sensordata_tbl')
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION;

-- 8. 复制与 binlog 能力（当前账号无 REPLICATION 权限时后者会报错，属预期）
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';
SHOW VARIABLES LIKE 'binlog_expire_logs_seconds';
SHOW MASTER STATUS;
SHOW GRANTS FOR CURRENT_USER();

-- 9. 月表归档清单（独立月表，不是分区）
SELECT 'ARCHIVE', TABLE_SCHEMA, TABLE_NAME, TABLE_ROWS, CREATE_TIME
FROM information_schema.TABLES
WHERE TABLE_SCHEMA IN ('kyzhty', 'kyzhty_new', 'kyzhty_xs')
  AND (TABLE_NAME REGEXP '_[0-9]{6}(_copy[0-9]+)?$')
ORDER BY TABLE_SCHEMA, TABLE_NAME;
