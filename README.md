# xsbigdata-migrator

锡山农业大数据平台——老库(MySQL kyzhty)→ 新库(PostgreSQL xsbigdata) 数据同步服务。

2026-09-02 从主解决方案 `xsbigdata` 独立出来单独维护。设计初衷回答三个问题:**同步哪些表、多久同步一次、上次同步时间**;
隔离数据处置与数据质量报表在主系统(xsbigdata/web)的"数据治理"页完成,本仓库不做数据修理。

## 阶段 2 独立宿主测试

在隔离的 PostgreSQL 测试目标库中，以迁移身份运行 CLI 的 `migrate`，应用控制库迁移至版本 12。有旧 SQLite 配置时，可用 `import-legacy --sqlite <文件>` 导入账号和作业。测试目标库应先准备主系统结构，再执行 `scripts/control/roles.sql` 并为独立 Web 登录授予 `migrator_web`。启动宿主时通过环境配置对应身份的连接串。

```bash
dotnet build XsBigData.Migrator.slnx -c Release
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- migrate
Control__MigrateOnStart=false dotnet run --project src/XsBigData.Migrator.Web -c Release --no-build --no-launch-profile
```

Web 使用 `ConnectionStrings__Default` 或 `Control__ConnectionString`。用 `Control__Web__KeyPath` 指定服务账户独享的持久密钥目录可在 Web 重启后沿用会话。登录后可按作业修订编辑、提交、取消及按原编号查询。匿名 `/health` 检查控制库，逐作业健康归 S2-07。独立 CLI 的 `list [--db <库名>]` 使用 `Control__LegacyMySqlConnectionString` 读取 MySQL 表目录，`select show` 读取 PostgreSQL 配置，`requests [--limit N]` 查询最近请求。

独立 CLI 可用 `Control__Cli__QueryConnectionString` 和 `Control__Cli__WriteConnectionString` 分别连接具有 `migrator_query` 和 `migrator_cli` 权限的账户。使用 `Control__Cli__Actor` 指定审计操作人。用管理身份执行结构迁移，并先启动支持版本 8 的 Worker，再提交多目标请求。

`select add` 的 `--every` 用于启用定时运行。移出清单会停用定时运行，并保留已受理请求及历史。多目标 `run` 按输入顺序执行，子项失败后余项取消。传统提交输出的请求编号位于标准错误，传 `--json` 可在标准输出读取结构化结果。等待超时返回码为 3，可用 `result <编号>` 继续查询。历史导入的 `--limit` 接受非负整数。

### 全量快照与定向补读

独立 Worker 支持从 InnoDB 一致性视图装载全量快照。会话私有表随尝试连接关闭回收。发布事务在原 PostgreSQL 表上合并数据，并记录坏行、依赖、分段摘要和快照检查点。受限 Worker 应由迁移身份提前建好并授权目标表。现有目标表需具备相容的列类型和键约束。

```bash
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- run <表名> --mode full --json
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- run <表名> --mode reconcile --from-id 1 --to-id 99999 --json
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- snapshot-result <批次编号>
```

按请求编号查询批次，再用批次编号读取发布清单。整数主键摘要按每 100,000 个键分段，其他主键按规范化键的字典序前缀分段，无主键按包含重复次数的多重集对账。定向补读包含两端，只补区间内目标缺失的整数主键。已有异值和目标额外行留在分段对账结果中，增量水位独立。

源端签名使用实例标识、结构和可见的 InnoDB 表 ID。普通只读账号缺少 InnoDB 内部目录访问权时，使用创建时间识别表世代。两种信号都不可读时暂停。已知源重建后，核对目标结构，再执行 `select add <表名> --mode full --new-source-epoch` 建立新世代并运行全量。创建时间粒度内发生的同结构重建需按现场 DDL 记录主动换世代。

设置现有测试夹具的 `XSBIGDATA_TEST_MYSQL` 和 `XSBIGDATA_TEST_PG` 后，可复跑快照专项验收。

```bash
dotnet test --project tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj -c Release -- --filter-class '*MirrorSnapshotTests'
```

### MySQL 行日志与周期快照

```bash
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- cdc <表名> [<表名> ...] --every 30s
dotnet run --project src/XsBigData.Migrator.Cli -c Release --no-build -- cdc-status
```

把必须一起发布的表放入同一个 CDC 作业。相同表清单生成同一作业键，已发布的目标表由该作业管理。配置 `Control__Cdc__ConnectionString` 以使用 MySQL 5.7 的行日志，需要 SELECT、REPLICATION CLIENT、REPLICATION SLAVE 和初始快照短暂读锁所需的 RELOAD。行日志连接适配器支持本机回环，远程源可通过已经验证身份的隧道接入。源端需开启 binlog、使用 ROW 和 FULL 镜像，并保留上次提交所在文件及其后续日志。

当前支持有主键的 InnoDB 表，行日志解码覆盖整数和 UTF-8 的 VARCHAR/TEXT 列。涉及外键级联、列类型超出解码范围或无法取得复制能力的作业，在首次建基线时使用周期快照。优先用 `Control__LegacyMySqlConnectionString` 提供回退所需的只读连接。回退同样按组发布，`cdc-status` 会显示策略和原因。已有可信日志位点遇到源切换、断档、DDL 或前镜像不一致时会进入暂停，保留已提交数据和位点。核对源和目标后，用相同清单执行 `cdc ... --new-source-epoch` 建立新基线。执行 RESET MASTER、重配日志过滤或更换源节点也需建立新基线。初始快照与坐标在同一短暂全局读锁内锚定，释放锁后继续流式读取一致性视图。

`cdc-status` 显示最后连续文件及偏移、观测到的日志末端、剩余字节、源提交时间和上次发布时间。CDC 提交明细保存在 `control.mirror_cdc_commit`，其中的删除数单独统计。通用批次台账的更新数包含 CDC 的删除。验收时设置 `XSBIGDATA_TEST_MYSQL` 和 `XSBIGDATA_TEST_PG` 指向测试夹具，MySQL 5.7 夹具需要启用 ROW/FULL 日志。

```bash
dotnet test --project tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj -c Release -- --filter-class '*MirrorCdcTests'
```

按 S0-03 的现场盘点，老库为 MySQL 5.7.29，binlog 关闭，迁移账号仅有查询权限。`kyzhty_new.yw_d_sensor_tbl` 有台账修改，`yw_c_control_log_tbl` 有执行时间和结果回写，两张表的镜像都选择周期快照。实际启用 CDC 前需确认日志开启与保留期、专用复制权限及表结构资格，再建立带日志坐标的初始基线。现场新鲜度待实测。

Docker MySQL 5.7.44 / PostgreSQL 18.7 夹具验证了真实日志清理、换源、复制账号读权限不足和 binlog 关闭时的回退。在 2 秒调度间隔、单行样本下，binlog 关闭时从提交更新到目标发布，两次实测分别为 0.69 秒和 1.90 秒。

### 传感器映射、历史导入与隔离重放

`seed-catalog` 保留共用编号的不同传感器，重码的后续测点追加 `-L<老设备ID>`。`map` 优先使用主系统传感器的 `legacy_id` 匹配，仅对未绑定老 ID 的目标按规范化编码回退。保留人工映射，跳过多目标共用的编码，并撤销本轮确认指向其他老 ID 的自动映射。修复已有重码时，按顺序运行台账发布和映射。已越过同步水位的读数需另行对账补齐。

`history --limit N` 依次读取 `$history/front` 和 `$history/copy2`。额度为同一请求实际新增的读数和隔离行之和，已提交批次在接管时继续计入。新请求使用各段自己的已提交水位。前置库默认 `kyzhty`，可通过 `Control__LegacyHistoryFrontDatabase` 配置。主档为 `Control__LegacySensorDatabase` 所在库的 `yw_c_sensordata_tbl_copy2`。

`replay-quarantine` 只需要 PostgreSQL，自动处理已匹配设备的 `pending` 行。主系统治理入口只重放当前操作人认领且符合筛选范围的行。重放保留隔离原始值，遇到同键异值时将裁决写入 `legacy_mirror.sensor_conflict_evidence`。本阶段使用控制库迁移 009 和共享契约包 `XsBigData.Contracts` 1.1.0。

### 台账种子与普查发布

`seed-catalog` 从 PostgreSQL 的 `legacy_mirror` 读取九张源表，按基地白名单和外键顺序发布台账。按 `legacy_id` 对账和更新来源负责的列。基地产业、设备坐标、DVR 密码、传感器告警开关等由主系统维护，重跑保留现值。

先部署主系统的 `ControllerSourceBase` 迁移，再发布控制器。跨企业重号时已发布的原编号优先保留，其余编号追加 `-L<老ID>`。控制器的 `source_base_id` 记录原企业，通信节点和指令映射不随展示归属改变。

Worker 设置 `Control__SyncDeviceOnlineState=true` 后，给 `yw_d_controller_tbl` 和 `yw_d_sensor_tbl` 配置周期全量快照即可按老 ID 同步已绑定设备的在线状态。仅指定传感器源库的无隔离行完整快照触发更新。开关、启停、通信地址和台账配置不会随快照改变，新增设备仍需发布台账。

`census` 使用 MySQL 连接中指定的库，未指定时使用 `Control__LegacySensorDatabase`。同一请求从一个 InnoDB 一致性视图冻结十张源表（含单位字典）。接管时沿用原快照和映射版本。九张目标表、发布批次和步骤审计在同一个 PostgreSQL 事务中提交。

应用主系统表结构后，执行控制库迁移 010 和 `scripts/control/roles.sql`。输入清单及摘要保存在 `control.census_input_table`，步骤输出摘要与关系、字典计数保存在 `control.import_publication_step`。发布成功后清理冻结的明细行。没有匹配项的单位保留源编码，未解析的可空外键保留 NULL。

### 逐作业健康、告警与指标

Web 提供三层探针：`/health/live` 只表示进程存活；`/health/ready` 检查控制库可用且迁移版本不低于 12；`/health` 匿名访问时保持原有摘要（`status`、`contract`、空 `checks`），带登录会话或 `X-Api-Key` 时返回逐作业明细。`/operations/health` 是同一数据的登录页，逐作业列出最近尝试、最近成功、最近实质变化、源位置、目标检查点、最老排队时间与失败原因。

健康判定按启用状态和预期调度周期区分未首跑、空跑或无变化、运行中、等待重试、源数据积压、同步超期、源数据停更、失败、暂停和取消。`Control__Health__ExpectedUpdateSeconds__<作业键>`（秒）为作业声明源更新周期，只有配置了该值的作业才判定停更；静态表空跑或回读无变化保持空跑状态，不计落后。`Control__Health__PollSeconds` 控制扫描间隔，`Control__Health__ProbeTimeoutSeconds` 控制探针超时。

Worker 每轮扫描把活动问题登记到 `control.job_health_incident`，同一作业只保留一个未恢复事件，并向主系统 `alert_events` 写同步告警；恢复时关闭原告警并补一条已恢复记录。源世代变化或作业停用也按恢复处理。Relay 通过 `control.worker_instance` 独立上报心跳，设备命令的字段和告警由 S4-02 补齐。

指标沿用 Meter `XsBigData.Migrator`：`health.jobs`、`queue.oldest.age`、`batch.commits`、`job.attempts`、`job.duration`、`import.rows`、`quarantine.rows`、`relay.heartbeat`。标签只用作业类型、状态与健康状态；请求号、尝试号和批次号只出现在日志中（批次提交日志同时包含三者），不进入指标标签。配置 `Control__OtlpEndpoint` 后经 OTLP 推送。

```bash
dotnet test --project XsBigData.Migrator.Tests/XsBigData.Migrator.Tests.csproj -c Release -- --filter-class '*JobHealthMetricsTests'
dotnet test --project tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj -c Release -- --filter-class '*JobHealthTests'
```

`Control__Health__ExpectedUpdateSeconds__$sensorReadings` 默认取 `Migrator__StagnationThresholdMinutes` 的分钟数换算，可单独覆盖。

### Linux 部署与切换

Web、Worker、Relay 与 CLI 分别发布为独立进程单元，过渡期可用 `legacy-relay` 只运行旧阀门转发。发布、systemd 单元、环境样例、数据库登录身份模板、权限隔离自检与旧组件停用清单见 [deploy/README.md](deploy/README.md)。

```bash
./deploy/publish.sh                    # 产出 web/worker/relay/cli/legacy-relay 发布包
sudo ./deploy/install.sh <包目录> <版本>  # 安装用户、单元、环境样例与 CLI 包装器
sudo xsb-migrator-migrate migrate      # 发布步骤:结构迁移
sudo xsb-migrator-verify-isolation     # 权限隔离自检
```

固定 schema 由控制库迁移 `012_runtime_schemas.sql` 创建；常规启动只校验版本（Web/Worker 要求 12，Relay 要求 3）。旧 daemon 停用前先启动 `xsbigdata-migrator-legacy-relay.service`，advisory lock 保证设备日志只有一个消费者。

## 功能

**服务模式(默认,不带参数启动)**:Blazor Server 网页(MudBlazor)+ SyncDaemonService 常驻同步同进程托管。

- `/login` 登录(系统无 operator 用户时显示"初始化管理员"表单);viewer 看板 / operator 操作两级权限,BCrypt + 连败锁定,用户/审计/作业配置存 SQLite(migrator.db)
- `/` 作业总览:一行一作业——源表、启用、周期、上次成功时间、状态标签(读 etl_sync_state 原始字段)
- `/jobs/{key}` 作业编辑(周期/启停/备注;mirror 作业可改源表)、`/jobs/{key}/history` 运行历史(etl_sync_runs 分页只读)
- operator 行内"立即同步":与 daemon 抢同一把 advisory lock,天然互斥
- daemon 每 30s tick 从 SQLite 重读作业,改配置即时生效;水位/运行明细/告警直写 `legacy_mirror.etl_sync_state`、`etl_sync_runs`、`alert_events`
- 登录 Cookie 由原生表单 POST 的 `/auth/*` 端点签发(交互电路内响应已启动,SignInAsync 不可用)

**CLI 模式(`--cli <动词>`)**:无人值守迁移场景,`--cli history` / `--cli map` / `--cli run` 等(详见 `--cli` 不带动词的帮助)。

- 传感器读数专用管道(直灌 `sensor_readings` 月分区表)+ 通用表镜像
- 隔离表(quarantine_readings)处置状态机(与主系统治理页共用)
- PostgreSQL advisory lock 单实例保护(daemon 与网页手动触发共用)

## 构建

```bash
dotnet build XsBigData.Migrator.csproj
```

改造为 Blazor Server(网页配置同步作业、SQLite 存用户)的方案见 `document/Migrator-Blazor改造方案-2026-09-02.md`。

## 生产部署

1. **环境**:`DOTNET_ENVIRONMENT=Production`(launchSettings 默认 profile 已是 production-default);
   配置 `Migrator:EnforceProductionEnvironment=true` 后,环境被污染成 Development 会**启动即失败**(安全审查 H-4)。
2. **配置**:复制 `appsettings.Production.json.example` 为 `appsettings.Production.json`(已 gitignore)填写;
   `AllowedHosts` 必须写实际主机名/IP——为 `*` 或缺失时非 Development 启动即失败。
3. **密钥环**:DataProtection 密钥落 `ProgramData\XsBigData.Migrator\DataProtection-Keys`,
   Windows 上已启用 DPAPI 静态加密(安全审查 H-3);请将该目录 ACL 收敛到服务账户,并**纳入备份**——
   密钥丢失即全部会话/antiforgery 失效。首次启用 DPAPI 时存量明文密钥不可解属预期(重新登录即可)。
4. **传输**:有独立 Nginx 时配置 `Forwarded:KnownProxies/KnownNetworks`;纯 HTTP 内网部署显式
   `Migrator:UseHsts=false / RequireHttps=false / CookieSecure=none`。
5. **单实例约束**(审查 MIG-08,2026-09-11):登录失败限流(`Security/LoginAttemptGuard`)为进程内存态,
   多实例部署退化为"每实例一桶"、重启清零;控制台登录页前置 Nginx `limit_req` 可缓解。**本服务必须单实例部署**,
   advisory lock 只保护同步作业不保护登录限流。
6. **`/health` 匿名可达**(审查 MIG-13,2026-09-11):健康端点仅返回 ok/degraded 状态码,明细已收敛;
   状态码可被未认证方探测属已知接受。若需收紧,请在外层 Nginx 按 source IP 白名单限制 `/health`,勿加
   `RequireAuthorization`(容器/监控探针无法携带 Cookie)。
