# Migrator Blazor 改造方案（2026-09-02）

> 定位：把 XsBigData.Migrator 从 CLI 控制台改为独立 Blazor Server（自宿主 daemon），
> 用 SQLite 存用户与作业配置，网页只回答三个问题：**同步哪些表、多久同步一次、上次同步时间**。
> 收边规则：本系统只服务"让同步持续正确地跑"，不服务"修理数据"——隔离处置/质量报表留在主系统治理页。

## 一、架构

- 项目形态：`XsBigData.Migrator` 改为 `Microsoft.NET.Sdk.Web`，Program.cs 同时挂 Blazor + `SyncDaemonService`（BackgroundService 原样保留）。
- CLI 命令保留为参数分支（`--cli history` 等），用于无人值守迁移场景；不带参数启动 = 服务模式。
- 数据分工：
  - **SQLite**（Migrator 私有）：users / audit_log / sync_jobs（作业配置）；
  - **PostgreSQL**（既有）：etl_sync_state / etl_sync_runs / quarantine_readings 运行时真相，网页只读；
  - **连接串**：留在 appsettings/环境变量（服务级凭据，不进网页、不进 SQLite；如需运行期可改，后续用 DPAPI 加密文件，参照 NKY_OA dbsecret.bin）。
- advisory lock 不变；网页手动触发与 daemon 用同一把锁，天然互斥。

## 二、SQLite 表（3 张）

```sql
users(id, username UNIQUE, password_hash, display_name, role,          -- role: viewer | operator
      must_change_password, created_at)
audit_log(id, user_id, action, detail, created_at)                     -- 改配置/触发任务均记录
sync_jobs(key TEXT PRIMARY KEY,            -- 对应 etl_sync_state.job_key，如 $sensorReadings / kyzhty_new.xxx
          source_db, source_table,         -- 通用镜像作业的源；管道作业可空
          kind TEXT DEFAULT 'mirror',      -- mirror=通用镜像 | sensor-pipeline=传感器专用管道
          enabled INTEGER DEFAULT 1,
          interval_seconds INTEGER DEFAULT 60,
          batch_size INTEGER DEFAULT 50000,
          note, updated_by, updated_at)
```

- 启动时若 sync_jobs 为空：从现有 `sync-jobs.json`（若存在）导入一次，否则播种 `$sensorReadings` 一条 sensor-pipeline 作业（幂等）。
- daemon 每 tick 从 SQLite 读一次作业表 → **改配置即时生效，无需重启服务**。

## 三、页面（4 个）

| 页面 | 内容 | 权限 |
|---|---|---|
| /login | 登录；系统无用户时显示"初始化管理员"表单（NKY_OA 同款） | 公开 |
| /（作业总览） | 一行一作业：源表、启用状态、周期、**上次成功时间**、状态标签（正常/落后/失败/停滞，读 etl_sync_state 原始字段，不在网页复算阈值） | viewer |
| /jobs/{key}（编辑） | 周期/batch_size/启停/备注；kind=mirror 时可编辑 source_db/source_table；**不展示连接串** | operator |
| /jobs/{key}/history（运行历史） | etl_sync_runs 分页只读：起止、水位前后、读/插/跳/隔离行数、错误 | viewer |

- 手动触发：作业行上"立即同步"按钮（operator），走 advisory lock，结果看 etl_sync_runs 最新行。
- 明确不做：隔离数据处置、重放、质量报表、水位手工修正（主系统治理页或 CLI 负责）。

## 四、与采集机演进的关系（设计约束）

- 新增一张源表 = sync_jobs 插一条 mirror 作业，**零代码**；
- 传感器管道是唯一的代码级特例，以 kind 标记隔离，未来采集机更换时其余表不受影响；
- 源端字段约定（ID/Device_ID/ReportTime/ReportValue）集中在管道一处，契约清晰。

## 五、实施步骤（约 2~3 天）

1. 项目转 Web SDK + SQLite EF（users/audit_log/sync_jobs）+ Cookie 认证 + 初始化管理员（0.5~1 天）
2. daemon 改为读 SQLite 作业表驱动调度（含每作业独立周期）（0.5 天）
3. 三个页面 + 手动触发 + 审计（1 天）
4. 发布为 Windows 服务（绝对路径、服务账号）+ 部署文档（0.5 天）

安全基线：只绑内网/localhost；密码 BCrypt；连败锁定；审计必记；网页不回显连接串。
