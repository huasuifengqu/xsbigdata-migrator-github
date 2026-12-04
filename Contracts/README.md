# XsBigData.Contracts

迁移器和主系统共用隔离读数、分区命名、告警和作业控制契约。主系统通过本地 NuGet 包源固定契约版本。

隔离重放在同一个 PostgreSQL READ COMMITTED 事务内顺序执行 `StageReplay`、`InsertReplayReadings` 和 `FinishReplay`。调用方绑定状态、认领人和键集参数，核对处置行数后提交。读数冲突证据表由迁移器控制库脚本创建。
