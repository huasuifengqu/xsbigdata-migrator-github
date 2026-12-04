# S4-02 Relay 派发意图、旧库幂等与回执恢复

日期 2026-12-04。仓库 M（`xsbigdata-migrator-github`），基线 `ac36a0e`，交付提交 `f898a19`。控制库迁移升至 **13**（`013_valve_relay.sql`），共享契约不变（1.1.0）。

## 意图与发送资格

新表 `control.valve_dispatch_intent` 在写老库之前持久化，冻结：`control_log_id`、`device_id`、`legacy_device_id`、`device_name`、`command_seq`、`act_order/act_param/act_type`、`payload_hash`、`memo`、`mode`。冻结字段由触发器 `trg_valve_intent_freeze` 拒绝变更；`command_seq` 取 `control_logs.id`（全局单调，按设备亦单调），避免并发取号竞争。

状态：`intent → sending → sent → confirmed`，异常分支 `unverified`（待核对）与 `failed`。`memo = 'XS-{control_logs.id}'`，与旧 Relay 的 Memo 规则一致，存量日志可继续被识别。

发送资格一次性：`control.claim_valve_send(intent_id)` 用单条 `UPDATE ... WHERE token_consumed_at IS NULL AND state='intent' RETURNING token` 发放 `send_token`；`ux_valve_intent_token` 唯一索引兜底。一旦消费，任何实例（包括暂停后恢复的原实例）都拿不到第二次资格。

## 两条运行路径

| 路径 | 触发 | 老库事务 | 失败语义 |
| --- | --- | --- | --- |
| 幂等 `idempotent` | 老库存在 `xs_valve_receipt`（`Mode=auto` 自动判定） | 唯一收件记录 + `yw_c_control_log_tbl` 插入 + 回填 `legacy_log_id` 同一 MySQL 事务 | 断连/重试按同一 memo 复用同一收件记录与日志，至多一条；PG 回写丢失时下一轮补记 |
| 保守 `conservative` | 无收件表或显式指定 | 先消费发送资格，再按 `(Device_ID, Memo)` 查证据，无证据才插入一条 | 任何结果不明只转待核对，绝不重发；恢复只做只读证据核对 |

幂等路径的收件表 DDL 交旧库维护方审阅后执行：`deploy/sql/valve-legacy-receipt.sql`；授权模板见 `deploy/sql/mysql-accounts.sql`。

回执落账 `control.complete_valve_receipt`：执行结果、`executed_at`（按北京墙钟写入 `timestamp`）与设备 `on_off` 同一事务条件更新；只有该设备**最新一条已确认命令**能改设备开关态，因此旧回执不会回滚较新设备状态。设备开关只在 `result='1'` 时变化。

超时收敛 `control.sweep_valve_timeouts`：`sending`（保守）与 `sent` 超窗转 `unverified` 并写设备挂起原因；幂等路径的 `sending` 留给重试，重试耗尽（`attempts >= ValveMaxAttempts`）才转待核对。

## 证据判定（只读，不猜）

`CollectReceiptsAsync` 对每条命令读取老库日志：

- 按 `legacy_log_id` 查，要求 `Device_ID`、`Memo`、`ActOrder` 与意图一致；
- `Memo` 同设备出现多条 → 挂起（重复日志）；
- 已派发但查无日志 → 挂起（可能被清理）；
- `ExecuteResult` 为空或 `'0'` → 继续等待；
- 唯一且匹配 → 落账；`ExecuteTime` 为空时用当前时间并保留原值。

## 配置与开关

`Control:Valve:Enabled` **默认 false**：未完成 S4-03 演练与 S4-04 授权前，新版 Relay 只上报心跳，避免与旧 ETL 双派发。演练/切换时显式开启。其余：`Mode=auto|idempotent|conservative`、`PollSeconds=5`、`ReceiptTimeoutSeconds=120`、`BatchSize=20`、`MaxAttempts=5`，样例见 `deploy/env/relay.env.example`。

指标（`MigratorMetrics`）：`xsbigdata.migrator.valve.intents`（按状态）、`valve.oldest.age`、`valve.dispatch`（mode/result）、`valve.receipt.latency`。`control.valve_relay_stats()` 提供待处理/待核对/已确认/失败数、最老命令与平均回执延迟。

## 验证

```powershell
dotnet build XsBigData.Migrator.slnx -c Release
dotnet test tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj -c Release --filter "FullyQualifiedName~ValveRelayTests"
```

`ValveRelayTests` 8 项全通过：

| 用例 | 断言 |
| --- | --- |
| 幂等派发重复运行 | 旧库日志 1 条、收件记录 1 条、`legacy_log_id` 一致 |
| 回执落账 | `execute_result='1'`、`executed_at` 非空、设备 `on_off=true`、意图 `confirmed` |
| 双 Relay 竞争 | 同一命令两实例并发只落 1 条日志、1 条意图 |
| 旧库已提交但 PG 回写丢失 | 恢复补记原 `legacy_log_id`，不新增日志，随后可正常确认 |
| 查无日志 / 载荷不符 | 意图 `unverified`，意图与 `control_logs.dispatch_hold_reason` 均留原因 |
| 保守路径资格一次性 | 第二次领取返回 NULL、不补写老库、超窗后 `unverified` |
| 映射变更 / 迟到回执 | 映射变更直接挂起；新命令确认后旧回执不改设备状态 |
| N−1 主系统 | 删除派发状态列后仍可派发并回写兼容列 |

## 交接与未验证项

- 现场旧库是否有权建收件表、能否授予 `SELECT/INSERT/UPDATE` 决定走幂等还是保守；现场未确认前按保守路径演练。
- 老采集机消费延迟、`Company_ID` 取值与 `ActEntity` 口径沿用旧 Relay，未在真实库验证。
- 生产切换动作、逐设备模式选择与观察窗见 [S4-04](./S4-04-现场切换Relay待执行记录.md)。
