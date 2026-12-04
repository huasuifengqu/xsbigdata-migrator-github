# S2-08 交付 Linux 部署包和权限配置

- 任务：分别发布 Web/Worker/Relay/CLI，交付 systemd 单元、环境样例、授权脚本、过渡 Relay 与运维说明
- 基线：迁移器 `23b1a02`（阶段 2 提交）＋本次工作树改动
- 契约：`XsBigData.Contracts` 1.1.0；控制库迁移 **012_runtime_schemas.sql**（schema 版本 12）
- 时间：2026-12-04
- 验证环境：Linux、.NET SDK 10.0.115、PostgreSQL 18.7（`127.0.0.1:5432`）、MySQL 5.7.44 夹具（`127.0.0.1:33323`，ROW/FULL）

## 1. 实现落点

| 关注点 | 落点 | 说明 |
| --- | --- | --- |
| 过渡 Relay | `Program.cs` | 新增 `--relay-only`：只装配 `ValveCommandRelayService`，不启动 Web/ETL/手动队列 |
| 版本校验 | `src/XsBigData.Migrator.Web/Program.cs` | `Control__MigrateOnStart=false` 时校验 schema 版本；启动瞬间 PG 不可达只告警，由 `/health/ready` 报 503 |
| 固定 schema | `Migrations/012_runtime_schemas.sql` | 发布迁移创建 `staging`、`legacy_mirror`，Worker 不再申请数据库级 CREATE SCHEMA |
| Worker 权限边界 | `scripts/control/roles.sql` | 新增 `migrator_relay`（仅心跳+版本）；Worker 仅可在 `legacy_mirror/staging` 内建表，检查点/批次/账号仍不可直写 |
| 发布包 | `deploy/publish.sh` | 分别发布 `web/worker/relay/cli/legacy-relay`，附 `VERSION`、README 与部署目录，打包 tar.gz |
| 安装与切换 | `deploy/install.sh` | 创建四个 nologin 用户、版本目录与 `current` 符号链接、单元、环境样例（不覆盖）、CLI 包装器 |
| systemd 单元 | `deploy/systemd/*.service` | Web/Worker/Relay/过渡 Relay 独立用户；`ProtectSystem=strict`、`PrivateTmp`、`NoNewPrivileges`、`UMask=0077`；Web 密钥目录 0700 |
| 环境样例 | `deploy/env/*.env.example` | 每宿主独立连接身份、连接池、Worker 读取槽/批大小、Relay 实例号、CLI 读写分离、迁移身份 |
| 数据库授权 | `deploy/sql/pg-login-roles.sql`、`deploy/sql/mysql-accounts.sql` | PG 登录身份经 psql 变量传口令；MySQL 只读源账号与过渡 Relay 写账号分开 |
| 权限自检 | `deploy/scripts/verify-isolation.sh` | PG/MySQL 权限与单元用户检查；未安装单元时跳过 |
| 运维说明 | `deploy/README.md` | 安装、迁移、影子运行键位对照、旧组件停用清单、过渡 Relay、升级/回退、已知边界 |

## 2. 验收复跑

```bash
# 构建与全量测试
dotnet build XsBigData.Migrator.slnx -c Release
dotnet test --project XsBigData.Migrator.Tests/XsBigData.Migrator.Tests.csproj -c Release
export XSBIGDATA_TEST_MYSQL="Server=127.0.0.1;Port=33323;User ID=root;Password=<夹具口令>;SslMode=None;Connection Timeout=15;Pooling=false"
export XSBIGDATA_TEST_WORKER_DLL="$PWD/tests/XsBigData.Migrator.TestWorker/bin/Release/net10.0/XsBigData.Migrator.TestWorker.dll"
dotnet test --project tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj -c Release

# 发布与迁移
./deploy/publish.sh /tmp/xsb-deploy-bundle
dotnet /tmp/xsb-deploy-bundle/cli/XsBigData.Migrator.Cli.dll migrate   # {"migrated":true,"version":12}
```

| 用例 | 断言 | 结果 |
| --- | --- | --- |
| `LegacyRelayOnly_IsTheOnlyConsumer_AndCollectsSimulatedReceipt` | 两个 `--relay-only` 进程只有一个领取设备日志；老库 `Memo=XS-<id>` 恰好一行；模拟回执 `ExecuteResult=1` 后 PG 回写结果与设备状态 | 通过 |
| `RelayUnit_StartsOnEmptyQueue_WithDedicatedRole` | 新版 Relay 以 `migrator_relay` 启动，空队列下只写 `worker_instance` 心跳，不产生请求/尝试 | 通过 |
| `WebRestartDuringRunningJob_KeepsCheckpointAndRequestQueryable` | Worker 暂停在 `before-finalize` 时重启 Web；按原请求号仍可查询，检查点 3 连续，放行后请求 `succeeded` | 通过 |

汇总：单元测试 **139/139**；数据库测试 **59/59**（新增部署验收 3 项）；构建 0 警告 0 错误。

## 3. 实机/进程级验证记录

- **发布包**：`publish.sh` 产出五个子目录与 tar.gz；发布版 CLI `migrate` 输出 `{"migrated":true,"version":12}`，新建库存在 `legacy_mirror`、`staging`。
- **真实作业**：发布版 Worker 领取发布版 CLI 提交的 `run yw_smoke --mode incremental`，目标表 3 行、检查点 3、请求 `succeeded`；日志含请求号、尝试号、批次号。
- **空队列 Relay**：发布版 Relay 以 `migrator_relay` 启动，`worker_instance` 出现 `relay:smoke-relay`。
- **健康与 Web 重启**：发布版 Web `/health/live` 200；匿名 `/health` 保持摘要；认证后明细显示 ETL/Relay 心跳与作业状态；重启 Web 后按原请求号仍返回 `succeeded`，检查点仍为 3。
- **单独重启各宿主**：Web 重启后按原请求号继续查询；Worker 由既有接管用例覆盖（强杀 A、B 接管并完成）；Relay 以同一实例号重启后心跳刷新，空队列不产生请求/尝试。
- **systemd 单元**：用 fake root 执行 `systemd-analyze verify`，四个单元仅因伪造的 `postgresql.service` 桩缺少 `ExecStart` 报警，单元自身无语法错误。
- **权限隔离**：用真实登录角色执行 `verify-isolation.sh`，PG 各项全部通过；宿主机无 `mysql` 客户端，脚本跳过 MySQL 段，改用容器内同一 SQL 复核：Worker 账号对 `yw_c_control_log_tbl` 写权限计数 0，过渡 Relay 账号 INSERT/UPDATE 计数 2。

## 4. 偏差与未验证项

| 项 | 说明 | 后续 |
| --- | --- | --- |
| systemd 实际安装 | 构建机无 root、未安装单元；已完成单元校验与发布产物进程级启动 | 目标 Linux 机按 `deploy/README.md` 第 4、7 节执行，留存 `systemctl status` 与 `verify-isolation` 输出 |
| MySQL 客户端 | 本机无 `mysql`，自检脚本 MySQL 段未在宿主机执行；同 SQL 已在容器内逐账号复核 | 目标机按前置条件安装客户端后复跑 |
| Worker DDL 范围 | 目标表、尝试私有表仍按需在 `legacy_mirror/staging` 内创建；schema 本身已由 012 固定 | 若现场要求完全无 DDL，后续把目标表预建收敛到发布步骤并收回 schema CREATE |
| 过渡 Relay 切换 | 已验证双实例唯一领取与模拟回执；未在真实旧 daemon 停止窗口中演练接管时序 | 现场切换前按 `deploy/README.md` 第 9 节先启过渡单元、再停旧 daemon，30 秒内核对日志 |
| 新版 Relay 设备协议 | 仅心跳，不派发命令 | S4-02/S4-03 |
| 旧库时区/零值日期 | 过渡 Relay 沿用旧应用 `AllowZeroDateTime/utf8mb4` 口径 | 切换前按 S0-03 清单复核 |

## 5. 交接

- 下一张卡 S2-09 在同一源快照/CDC 位点比较旧输出与新影子目标时，可直接使用 `deploy/README.md` 的影子运行键位对照与 `verify-isolation` 结果作为环境基线。
- 若 S2-09 需要新增对照作业，先用 `xsb-migrator select add` 建立作业，再用 `run ... --key <对照键>` 提交；不要把定时打开，避免与旧 daemon 抢写。
- 生产切换（S3）沿用本卡的 `current` 版本切换、`migrate` 发布步骤与 `legacy-relay` 过渡单元；设备命令相关演练归 S4-03。
