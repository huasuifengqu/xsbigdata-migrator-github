-- S2-08:运行期 schema 由发布迁移固定创建,Worker 不再执行数据库级 CREATE SCHEMA。
-- legacy_mirror 已由 004 创建;此处补齐 staging 并兼容空库/旧库重复执行。
CREATE SCHEMA IF NOT EXISTS legacy_mirror;
CREATE SCHEMA IF NOT EXISTS staging;
