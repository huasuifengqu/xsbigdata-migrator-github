# xsbigdata-migrator

锡山农业大数据平台——老库(MySQL kyzhty)→ 新库(PostgreSQL xsbigdata) 数据同步服务。

2026-09-02 从主解决方案 `xsbigdata` 独立出来单独维护。设计初衷回答三个问题:**同步哪些表、多久同步一次、上次同步时间**;
隔离数据处置与数据质量报表在主系统(xsbigdata/web)的"数据治理"页完成,本仓库不做数据修理。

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
