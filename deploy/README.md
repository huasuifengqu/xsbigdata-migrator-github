# XsBigData Migrator Linux 部署与切换说明（S2-08）

本目录提供 Web、Worker、Relay、CLI 的发布、安装、授权与回退材料，以及“先切 ETL、暂留旧 Relay”的过渡版本说明。所有连接串与口令只出现在环境文件占位符中，本清单不含密钥。

## 1. 交付物

| 路径 | 用途 |
| --- | --- |
| `publish.sh` | 分别发布 `web / worker / relay / cli / legacy-relay` 并打包 |
| `install.sh` | 创建服务用户、目录、systemd 单元、环境文件与 CLI 包装器 |
| `systemd/xsbigdata-migrator-web.service` | Web 控制台单元（用户 `xsb-web`） |
| `systemd/xsbigdata-migrator-worker.service` | ETL Worker 单元（用户 `xsb-etl`） |
| `systemd/xsbigdata-migrator-relay.service` | 新版 Relay 单元（用户 `xsb-relay`，空队列心跳） |
| `systemd/xsbigdata-migrator-legacy-relay.service` | 过渡版旧 Relay 单元（用户 `xsb-legacy-relay`，`--relay-only`） |
| `env/*.env.example` | 各宿主独立身份、连接池与配额样例 |
| `sql/pg-login-roles.sql` | PostgreSQL 登录身份模板（口令经 psql 变量传入） |
| `sql/mysql-accounts.sql` | 老库只读账号与过渡 Relay 写账号模板 |
| `scripts/verify-isolation.sh` | 权限隔离自检（PG/MySQL + 单元用户） |
| `scripts/xsb-migrator` | 运维 CLI 包装器（读写身份分离） |
| `scripts/xsb-migrator-migrate` | 结构迁移入口（发布步骤） |

目标机目录：

```text
/opt/xsbigdata-migrator/
  releases/<版本>/{web,worker,relay,cli,legacy-relay,deploy}
  current -> releases/<版本>
  README.md
/etc/xsbigdata-migrator/{web,worker,relay,legacy-relay,cli,migrate}.env
/var/lib/xsbigdata-migrator/web/keys          # Web Data Protection 密钥（0700）
```

## 2. 前置条件

- Linux + systemd；`/usr/bin/dotnet` 可用（ASP.NET Core Runtime 10 供 Web，.NET Runtime 10 供其余宿主）。
- PostgreSQL 18 已建目标库，主系统结构已就绪（`alert_events`、`control_logs`、`control_devices` 等）。
- 老库 MySQL 5.7 可达；只读/写账号按第 5 节创建。
- 安装机有 `psql`、`mysql` 客户端用于自检。

## 3. 构建与发布

在仓库根执行（工作树必须干净，发布包对应一个可复现的提交）：

```bash
./deploy/publish.sh                              # 五个宿主 + 判据 + 归档
./deploy/publish.sh --runtime linux-x64          # 指定 RID（框架依赖发布）
./deploy/publish.sh --out /tmp/xsbigdata-migrator-20261204
```

可选参数：`--skip-publish`（复用已暂存的五个宿主，只重跑判据/清单/归档）、`--no-archive`（只产出暂存树）、
`--allow-dirty`（放宽“工作树必须干净”）、`--keep-stage`（判据失败时保留暂存树供排查）。`--help` 速查。

产物包含五个子目录、`deploy/`、`VERSION`、`README.md` 与 `RELEASE-MANIFEST.json`
（逐文件 sha256 + 提交号 + 运行时），并生成同名 `.tar.gz` 与 `.sha256`。

### 3.1 三条判据（任一红即不出包）

| 判据 | 拦什么 |
| --- | --- |
| 白名单来源 | 只收 `dotnet publish` 输出、`deploy/`、`VERSION` 与 README，不从工作区拷散件 |
| 路径黑名单 | 隐藏文件/目录、`appsettings.Production.json`、`dbsecret.bin`、`*.pem/.pfx/.key`、`*.pdb`、`*.cs`、`migrator.db`、`bin/`（`deploy/bin/` 除外，那是运维包装器） |
| 内容扫描 | 本机凭据真值比对（取 `appsettings.Production.json` 与 `*.local.json` 里的口令当 needle）、连接串口令段/配置键字面量/私钥块/Bearer、DataProtection 密文头 |

`dotnet publish` 默认会把 `appsettings.Production.json` 拷进发布面，脚本会**剔除**它并记入日志
（不报红）：生产配置按第 6 节在目标机 `/etc/xsbigdata-migrator/*.env` 准备。归档前权限统一归一
（目录 755、文件 644、`*.sh` 与 `deploy/{bin,scripts}/*` 755，属主 0/0），`tar -tzf` 的条目清单与
权限位再复核一遍。发布包只含二进制与配置样例，不含任何口令。

### 3.2 两条构建约束（实测踩过）

- **输出目录不能落进内容收集面**。根工程 `XsBigData.Migrator.csproj` 就是 `legacy-relay` 宿主，
  `dotnet publish` 会把非 `bin/obj` 的 json 当 `Content` 递归带走。脚本默认输出到 `artifacts/`，
  所以根工程显式 `Remove` 了 `artifacts\**`；路径黑名单也把 `artifacts`、`release` 列为拒绝段——
  产物里一旦再出现这两个段，就是「后发布的宿主把先发布的宿主又套了一层」的自我嵌套
  （曾出现 212/420 条目全是嵌套、最深 15 层）。
- **`NETSDK1152` 不是脏包**。五个宿主都经 `Control` 间接引用根工程，RID 化构建会同时产出
  `bin/<cfg>/<tfm>/` 与 `bin/<cfg>/<tfm>/<rid>/` 两份 `runtimeconfig.json`，内容逐字节相同（本仓已核对
  540 字节 `diff` 为空），SDK 只是保守判冲突。脚本传 `-p:ErrorOnDuplicatePublishOutputFiles=false`；
  真正的重复路径仍由第 ⑤ 步的归档条目复核兜底，不是关掉检查了事。

## 4. 安装与版本切换

```bash
# 在目标机解包后执行（需 root）
sudo /path/to/bundle/deploy/install.sh /path/to/bundle 20261204
```

脚本行为：

1. 创建 `xsb-web / xsb-etl / xsb-relay / xsb-legacy-relay` 四个 nologin 服务用户；
2. 把发布包复制到 `/opt/xsbigdata-migrator/releases/<版本>`，原子切换 `current` 符号链接；
3. 安装四个 systemd 单元与两个 CLI 包装器、隔离自检脚本；
4. 环境文件不存在时从样例复制为 `0600 root`，**不覆盖**已有文件；
5. 创建 `/var/lib/xsbigdata-migrator/web/keys`（`xsb-web:xsb-web 0700`）。

安装后编辑 `/etc/xsbigdata-migrator/*.env`，填入实际身份与口令，再执行第 5、7 节。环境文件由 systemd 以 root 读取，服务账户无需读权限；CLI 包装器需要 root 或受控运维账号执行。

## 5. 数据库授权与迁移（发布步骤）

1. 以迁移身份执行控制库迁移与组角色：

```bash
sudo xsb-migrator-migrate migrate          # 输出 {"migrated":true,"version":...}
psql ... -f scripts/control/roles.sql      # 创建/刷新 NOLOGIN 组角色与对象权限
```

`012_runtime_schemas.sql` 固定创建 `staging`、`legacy_mirror` schema；`roles.sql` 幂等复核 schema 并授予 Worker 仅在这两个 schema 内建表的能力；检查点、批次账本、`app_user` 仍不可直写。

2. 创建 PG 登录身份（口令经 psql 变量传入，不落盘）：

```bash
psql -v web_password='...' -v etl_password='...' -v relay_password='...' \
     -v cli_password='...' -v cli_ro_password='...' -v migrate_password='...' \
     -v legacy_relay_password='...' -f deploy/sql/pg-login-roles.sql
```

3. 创建老库 MySQL 账号（DBA 执行，替换占位符）：

```bash
mysql -uroot -p < deploy/sql/mysql-accounts.sql
```

- `xsb_etl_ro`：所有源库只读，**不得**授予 `yw_c_control_log_tbl` 写权限；
- `xsb_legacy_relay`：仅 `yw_c_control_log_tbl` 的 SELECT/INSERT/UPDATE 与 `yw_d_controller_tbl` 的 SELECT。

4. 常规启动只校验版本：`Control__MigrateOnStart=false`。Web/Worker 要求控制库版本不低于 12，Relay 要求不低于 3；低于要求直接拒绝启动。

## 6. 宿主配置

| 宿主 | 环境文件 | PostgreSQL 身份 | 老库身份 | 关键配置 |
| --- | --- | --- | --- | --- |
| Web | `web.env` | `xsb_web`（`migrator_web`） | 无 | `Control__Web__KeyPath`、`Control__ApiKeys__*`、`Migrator__CookieSecure` |
| Worker | `worker.env` | `xsb_etl`（`migrator_worker`） | `xsb_etl_ro`（只读） | `Control__LegacyReadSlots`、`Control__BatchSize`、`Control__Cdc__ConnectionString` |
| Relay | `relay.env` | `xsb_relay`（`migrator_relay`） | 无 | `Control__WorkerInstanceId` |
| 过渡 Relay | `legacy-relay.env` | `xsb_legacy_relay` | `xsb_legacy_relay`（写控制日志） | 旧键 `ConnectionStrings__Default/LegacyMySql` |
| CLI | `cli.env` | `xsb_cli_ro`（查询）/`xsb_cli`（提交） | `xsb_etl_ro` | `Control__Cli__Actor` |
| 迁移 | `migrate.env` | `xsb_migrate`（`migrator_migrate`） | 无 | 仅发布步骤使用 |

连接池按宿主分设（Web 20、Worker 10、Relay 5、CLI 5），样例已写入连接串的 `Maximum Pool Size`。Worker 资源配额通过 systemd drop-in 覆盖，例如：

```bash
sudo systemctl edit xsbigdata-migrator-worker
# [Service]
# CPUQuota=200%
# MemoryMax=2G
# TasksMax=512
```

反向代理需将控制台所有路径转发到 Web 宿主，允许 `/_blazor` 的 WebSocket Upgrade，并传递 `X-Forwarded-For` 和 `X-Forwarded-Proto`。代理在本机回环地址时使用默认信任范围。代理位于其他主机时，在 `web.env` 中配置 `Forwarded__KnownProxies__0` 或 `Forwarded__KnownNetworks__0`。由代理终止 TLS 时保留 `Migrator__CookieSecure=always`。

升级已有部署时，重新应用 `scripts/control/roles.sql` 中的角色授权，使 `migrator_web` 可以更新作业的 `selected` 列。可在角色核对时用 `has_column_privilege('migrator_web', 'control.job', 'selected', 'UPDATE')` 验证授权。

本次阀控升级先应用控制库迁移 `014_preserve_valve_adjudication`，再启动新版本 Relay。它保留已裁定的命令结论和设备开关态，同时登记迟到回执。

Web 的 Data Protection 密钥目录固定为 `/var/lib/xsbigdata-migrator/web/keys`，权限过宽时 Web 会拒绝启动；迁移或重装不得删除该目录。指标默认零网络行为，配置 `Control__OtlpEndpoint` 后经 OTLP 外发。

## 7. 启动与验收

### 7.1 启动顺序

```bash
sudo systemctl enable --now xsbigdata-migrator-web
sudo systemctl enable --now xsbigdata-migrator-worker
sudo systemctl enable --now xsbigdata-migrator-relay     # 空队列也可独立启动
```

三个单元可分别重启、停止，互不依赖：停 Web 时 Worker 继续执行；启动 Web 不产生 ETL/Relay 消费者；Worker 不读取 Web 密钥。

### 7.2 已有 ETL 验证真实作业

```bash
sudo xsb-migrator run <源表名> --mode incremental --key deploy-smoke --json
sudo xsb-migrator result <请求号>
```

预期：请求 `succeeded`，`control.checkpoint` 前进，目标表行数与源端一致；`journalctl -u xsbigdata-migrator-worker` 可按请求号/批次号关联日志。

### 7.3 空队列验证 Relay 独立启动

```bash
psql ... -c "SELECT instance_id, kind, heartbeat_at FROM control.worker_instance WHERE kind='relay'"
```

预期：出现 `relay:xsb-relay-01` 且心跳持续刷新；`control.request` 与 `control.attempt` 不因启动 Relay 增加。

### 7.4 权限隔离与“Worker 无权写旧控制日志”

```bash
sudo xsb-migrator-verify-isolation
```

检查项：Worker 不能写 `control.checkpoint`/`control.batch_commit`、不能读 `control.app_user`、不能写 `public.control_logs`；Web 不能写检查点；Relay 不能提交请求；Worker 的 MySQL 身份对 `yw_c_control_log_tbl` 没有 INSERT/UPDATE/DELETE。

### 7.5 作业运行期间重启 Web

提交一个较长作业后：

```bash
sudo systemctl restart xsbigdata-migrator-web
sudo xsb-migrator result <请求号>
```

预期：Worker 不受影响，请求按原编号可查；`control.checkpoint` 连续前进，Web 重启前后的检查点可直接对比。

## 8. 影子运行：旧进程与新宿主环境对照

| 用途 | 旧进程（根应用） | 新宿主 |
| --- | --- | --- |
| PostgreSQL | `ConnectionStrings:Default` | `ConnectionStrings__Default` |
| 老库 | `ConnectionStrings:LegacyMySql` | Worker：`Control__LegacyMySqlConnectionString`；过渡 Relay：`ConnectionStrings__LegacyMySql` |
| 控制库迁移 | 旧 `SchemaBootstrap` 启动自动建 | `xsb-migrator-migrate migrate`（发布步骤），宿主 `Control__MigrateOnStart=false` |
| SQLite | 部署目录 `migrator.db` | 新宿主不使用 |
| Web 密钥 | `ProgramData/.../DataProtection-Keys`（Windows） | `Control__Web__KeyPath` |
| 日志级别 | `Logging:LogLevel:Default` | `Logging__LogLevel__Default` |
| 指标 | `Migrator:OtlpEndpoint` | `Control__OtlpEndpoint` |
| 作业源 | SQLite `sync_job` | PG `control.job/job_revision`（`select`/Web 编辑） |

影子阶段写权仍在旧 daemon：新 Worker 保持作业清单为空或只领取显式对照请求，不启用定时；新 Web 只做登录/查询与受控提交；不要同时启动两个设备回执消费者（旧 daemon 与过渡 Relay 共用 advisory lock，只有一个能领取）。

> 当前发行版的根应用已退役内置 Web 控制台，只支持 `--cli <动词>` 与 `--relay-only`；无参数启动会直接退出并提示改用 `XsBigData.Migrator.Web`。旧控制台仅存在于历史发行包，回退时随之恢复，当前源码不再提供旧网页。

## 9. 切换注册清单

| 旧组件 | 位置 | 停用动作 | 新承接 |
| --- | --- | --- | --- |
| 旧 daemon（ETL + Web + 手动队列 + 旧 Relay 同进程） | 旧 `XsBigData.Migrator` 服务/单元 | `systemctl stop/disable` 旧单元；Windows 为 `sc stop XsBigData.Migrator` | Worker + Web + Relay |
| 手动队列 | 旧 Web「立即同步」`ManualSyncQueue` | 随旧 Web 停止；停止后不再有旧队列消费者 | 新 Web 提交、`xsb-migrator run` |
| 写 CLI | 旧 `XsBigData.Migrator --cli run/history/map/...` | 停用旧部署目录与调用脚本，保留只读导出 | `xsb-migrator`（读写身份分离） |
| 旧 Relay | 旧 daemon 内 `ValveCommandRelayService` | 随旧 daemon 停止；同窗口启动过渡单元 | `xsbigdata-migrator-legacy-relay.service`；新版 Relay 设备协议在 S4-02 |
| 旧 Web | 旧根应用自带 Blazor 控制台 | 与旧 daemon 一起停止 | `xsbigdata-migrator-web.service` |

停旧 daemon 会同时停掉旧 Relay，**不得**让设备回执通道中断：

```bash
# 先启动过渡单元：它因 advisory lock 暂时等待，不会与旧进程双消费
sudo systemctl enable --now xsbigdata-migrator-legacy-relay
sudo systemctl disable --now <旧 daemon 单元>
# 旧进程退出后 30 秒内过渡单元接管；确认日志出现“阀门命令转发已启动”
journalctl -u xsbigdata-migrator-legacy-relay -n 50
```

## 10. 过渡 Relay（`--relay-only`）

`legacy-relay` 发布包是旧根应用的独立产物，只装配 `ValveCommandRelayService`：不启动 Web、ETL、手动队列，也不读取 Web 密钥。其 PostgreSQL 身份需要 `control_logs/control_devices` 的读写（`migrator_legacy_relay`），MySQL 身份只需要控制日志表的 SELECT/INSERT/UPDATE。

同一时间只有一个实例能领取设备日志：旧 Relay 与新过渡单元使用同一 advisory lock。用模拟回执端验收时，停旧 ETL 后仅启动过渡单元，向 `control_logs` 插入待派发命令，确认老库 `yw_c_control_log_tbl` 恰好一行（`Memo=XS-<id>`），再把 `ExecuteResult` 置 `1`，确认 PG `control_logs.execute_result/executed_at` 与 `control_devices.on_off` 回写。

新版 Relay 的双库接管演练归 S4-03；本卡不改变设备命令协议。

## 11. 升级与回退

升级（不含密钥，按版本切换）：

1. 在构建机执行 `./deploy/publish.sh`，把新包传到目标机；
2. `sudo /path/to/bundle/deploy/install.sh /path/to/bundle <新版本>`（只切 `current` 符号链接，旧版本目录保留）；
3. 若含结构变更，先执行 `sudo xsb-migrator-migrate migrate`；
4. 依次重启 `relay -> worker -> web`，每步看 `systemctl status` 与 `journalctl`；
5. 抽验 `xsb-migrator result <请求号>` 与 `/health`。

在同一 PostgreSQL 控制面内回退兼容发行版时使用以下命令。涉及 SQLite 旧执行器的写权交回、原请求续接，或恢复 CDC 和快照时，先按仓库内《S3-01 切换与恢复操作手册》完成对应演练步骤。

```bash
sudo ln -sfn /opt/xsbigdata-migrator/releases/<旧版本> /opt/xsbigdata-migrator/current.new
sudo mv -Tf /opt/xsbigdata-migrator/current.new /opt/xsbigdata-migrator/current
sudo systemctl restart xsbigdata-migrator-web xsbigdata-migrator-worker xsbigdata-migrator-relay
```

控制库迁移只增不改；若新版本已应用旧版本不认识的迁移，回退前先确认旧版本仍可启动（版本校验只比较下限）。不可兼容时按 S3-01 的备份恢复流程处理。环境文件与密钥目录不随版本切换，回退后无需重新登录。

## 12. 已知边界与现场待办

| 项 | 说明 | 后续 |
| --- | --- | --- |
| 新版 Relay 设备逻辑 | 当前只上报心跳，不派发命令 | S4-02/S4-03 |
| Worker 的 DDL 范围 | 目标表与尝试私有表在 `legacy_mirror`/`staging` 内按需创建；检查点、批次、账号表不可直写 | 若现场要求完全无 DDL，后续把目标表预建收敛到发布步骤并收回 schema CREATE |
| systemd 实际安装 | 本卡交付单元、脚本与自检；在无 root 的构建环境只做了 `systemd-analyze verify` 与进程级启动验证 | 在目标 Linux 机按第 4、7 节执行并留存记录 |
| 过渡 Relay 回执模拟 | 自动化用例已覆盖“唯一领取 + 模拟回执 + 设备状态回写” | 现场用真实采集机回执再确认一次 |
| 旧库时区/零值日期 | 过渡 Relay 沿用旧应用 `Db.OpenMySqlAsync` 的 `AllowZeroDateTime/utf8mb4` 口径 | 切换前按 S0-03 清单复核现场数据 |
