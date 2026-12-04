# S4-03 影子核对、单 Relay 接管与灾备演练

2026-12-04，北京时间。Windows 11 上使用本机 PostgreSQL 18.6 与 MySQL 9.7 夹具（3307）的一次性库，两个真实 `XsBigData.Migrator.Relay` 进程、一个模拟回执端 `XsBigData.Migrator.ValveSim`（扮演老采集机，只读写 `yw_c_control_log_tbl`）。控制库版本 13；迁移器交付提交 `f898a19`，主系统交付提交 `8de1ca3`。

```powershell
pwsh -NoProfile -File ./scripts/test-db/s4-03.ps1
```

脚本完成：建库 → 建主系统 `control_logs/control_devices` 与老库 `yw_c_control_log_tbl/yw_d_controller_tbl/xs_valve_receipt` → 启动两个 Relay（`Control__Valve__Enabled=true`，轮询 1s，回执窗口 20s）→ 逐场景注入命令 → 模拟回执 → 断言 → 导出证据 → 删库。证据目录 `artifacts/s4-03-20261204-130819-13416`，含 `summary.json`、`evidence.txt`、各 Relay 日志；库在结束时删除，结论以证据文件为准。

## 场景与实测

| 场景 | 操作 | 实测结果 |
| --- | --- | --- |
| A 双 Relay 幂等 | 两实例同时运行，插入 `AC-OPEN`（命令 1） | 旧库仅 1 条 `XS-1`，收件表 1 条；`control_logs` 回写 `legacy_log_id` 与 `dispatched_at`；模拟回执后 `execute_result='1'`、`executed_at` 非空、设备 `on_off=true` |
| B 单 Relay 接管 | 插入 `AC-CLOSE`（命令 2），1s 后强杀 A，B 继续 | B 完成派发；强杀后仍只有 1 条 `XS-2`；回执落账后设备 `on_off=false`；心跳表中 A 停、B 在 |
| C 保守模式 | 删除收件表，重启两个 Relay 为 `conservative`，插入命令 3 | 两实例竞争下旧库仍只有 1 条 `XS-3`；无第二次发送；模拟回执后确认 |
| D 备份恢复 | `pg_dump --inserts` 备份控制库，恢复到新库，启动 Relay E，插入新命令 4 | 新命令号 4 > 旧最大 3（identity 序列随备份恢复，不复用已写老库身份）；`XS-4` 恰好 1 条，`dispatched_at` 已回写 |

关键证据（`evidence.txt` 摘录）：

```text
1|AC-OPEN|1|2026-12-04 21:08:24.316412|2026-12-04 21:08:24|
2|AC-CLOSE|1|2026-12-04 21:08:25.699086|2026-12-04 21:08:29|
3|AC-OPEN|1|2026-12-04 21:08:33.009538|2026-12-04 21:08:36|
1|idempotent|confirmed|1|1
2|idempotent|confirmed|2|1
3|conservative|confirmed|3|1
1|500001|XS-1|1|2026-12-04 21:08:24
2|500001|XS-2|1|2026-12-04 21:08:29
3|500002|XS-3|1|2026-12-04 21:08:36
4|500001|XS-4|0|
```

`XS-4` 的 `ExecuteResult='0'` 是场景 D 未运行模拟回执端的预期状态，用于证明“恢复后新增派发”链路可达；不影响命令身份断言。

## 与旧 ETL 同进程分离

本地演练用 S2-08 过渡 Relay（只运行旧转发逻辑）与新版 Relay 分别进程运行。ETL 单独先切时：

1. 启动独立过渡 Relay（S2-08 产物），确认它先占住旧转发通道（旧实现用会话级 advisory lock `7_813_441_093` 保证单一转发；过渡实例持锁期间旧 ETL 的转发任务空转）。
2. 停旧 ETL 的转发部分，保留过渡 Relay；监管 `yw_c_control_log_tbl` 只由过渡实例写入。
3. 完成 ETL 写权切换后，按 [S4-04](./S4-04-现场切换Relay待执行记录.md) 逐设备切换到新版 Relay；过渡 Relay 在确认新版回执可落账后停用。

## 未在本地覆盖、须现场复测

- 目标 Linux 上的 systemd 单元、真实账号与网络分区；本地用 `dotnet <dll>` 直接启动。
- 物理 PITR（本机仅做逻辑 `pg_dump` 恢复）；恢复点目标与备份保留按现场策略执行。
- 与旧 ETL **共窗**切换的双库证据：本次只验证新版/过渡实例，未同时运行旧 ETL 做真实双写窗口；共窗前必须按 [S4-04](./S4-04-现场切换Relay待执行记录.md) 再演练一次。
- 真实采集机消费延迟、`Company_ID` 与 `ActEntity` 口径；模拟端只覆盖“有回执/无回执/迟到”。

## 判据

- 每条命令在意图表、`control_logs`、老库日志、收件表之间一一对应；任何不确定状态都必须是 `unverified` 且带原因，而不是重复发送。
- 强杀任一实例后，另一实例在下一轮继续，且不会产生第二条老库日志。
- 备份恢复后新命令身份不与已写旧库的 memo 冲突；恢复前的在途命令仍按原日志 ID 落账。
