# Migration 状态

当前没有可执行的正式 Migration。禁止将归档草案作为当前模型运行。

[0001 历史草案](archive/0001_initial_schema.sql.txt)保留原始内容，未执行；归档为 `.sql.txt`，不属于迁移序列。它包含旧 PlanNode、NodeRun 和独立 Investigation 表，与当前 ActionNode Ledger 模型不兼容。

M1 下一步先评审 Task / PlanVersion / ActionNode、唯一 Ledger 及 Revision、ResultBlock / Artifact 和 Sandbox 只读业务数据结构，再编写正式迁移与 PostgreSQL 集成测试。迁移工具与正式编号在该任务确定；不得自动导入 archive，也不得复制旧稿直接执行。参见 [Schema 设计](../docs/SCHEMA_DESIGN.md)。
