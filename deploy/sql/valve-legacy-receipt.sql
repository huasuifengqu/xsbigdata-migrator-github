-- S4-02 老库幂等收件表(交旧库维护方审阅后执行;由 DBA 在 kyzhty_new 创建)
-- 作用:让“记录发送事实 + 插入旧控制日志 + 关联日志 ID”落在同一 MySQL 事务,
--       使 Relay 在断连/重试/双实例竞争下至多产生一条 yw_c_control_log_tbl 记录。
-- 说明:
--   * memo 与 Relay 冻结的意图一一对应,形如 XS-<control_logs.id>;
--   * legacy_log_id 唯一,保证一条旧日志只对应一个意图;
--   * 表只增不改业务语义,清理策略由旧库维护方按审计要求决定(建议保留 >= 回执窗口)。
CREATE TABLE IF NOT EXISTS `xs_valve_receipt` (
    `memo`           varchar(64)  NOT NULL,
    `control_log_id` bigint       NOT NULL,
    `legacy_log_id`  bigint unsigned NULL,
    `device_id`      bigint unsigned NULL,
    `payload_hash`   varchar(64)  NOT NULL,
    `created_at`     datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`memo`),
    UNIQUE KEY `ux_valve_receipt_legacy_log` (`legacy_log_id`),
    KEY `ix_valve_receipt_control_log` (`control_log_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Relay 账号需要的最小权限(替换 <legacy-relay> 为实际账号):
-- GRANT SELECT, INSERT, UPDATE ON kyzhty_new.xs_valve_receipt TO '<legacy-relay>'@'%';

-- 上线前核对(应为 0 行重复 memo / 0 行重复 legacy_log_id):
-- SELECT memo, COUNT(*) FROM xs_valve_receipt GROUP BY memo HAVING COUNT(*) > 1;
-- SELECT legacy_log_id, COUNT(*) FROM xs_valve_receipt
--   WHERE legacy_log_id IS NOT NULL GROUP BY legacy_log_id HAVING COUNT(*) > 1;
