# ADR-0002 受约束的 Agent 自主调查

**状态**　已采用，适用于 v0.1

## 背景

超时可能来自链路、服务或响应丢失。不同故障需要的取证顺序会变化。同一案例也可能已有部分有效证据。

## 决策

- v0.1 采用受约束的自主调查。每个调查案例给定问题、允许的工具与 Skills、证据验收条件、总时限、步骤及调用上限、token 预算、停止与升级条件。
- M1 实现实际运行的 LangGraph Agent Loop 和 Tool Calling。Agent State 记录调查上下文和引用。Agent 根据新证据自主选择调查方向、Tool 和 Skill，调整假设、计划及恢复或升级建议。
- Agent 按需通过 Runtime 读取 Plan、Result Artifact 与相关历史，组织当前 Agent State。Agent 选择调查路径并提交带证据引用的假设、推断和结论，Runtime 校验权限、来源和引用后追加到对应 Result。
- Runtime 在工具派发前强制校验权限、参数及预算，持久记录消费情况。拒绝的提案也消耗决策步数。
- 默认优先只读取证。可恢复性依赖工具契约和现有授权。无法获得关键证据或预算耗尽时按恢复策略暂停。
- LangGraph 编排节点、LLM 调用、Tool Calling、条件路由和调查循环，提供 Checkpoint 和 Interrupt / Resume。调查约束、证据规则与预算由项目维护。恢复时从 Runtime 重新读取权威业务状态。

ActionNode 是 PlanGraph 中的行动单元，其快照由已验收 ResultBlock 生成。Context Service 按需读取这些快照和必要历史；每轮 execution_id 对应一个 ResultBlock，多个 Artifact 保留观察、证据、假设、推断、决策和结论的来源与修订。快照及 Agent State 均不替代完整执行记录。Task 009 已实现数据库事务与最小任务归属校验；真实 LLM 决策、工具调用、完整权限预算和编排恢复仍待实现。

## Task 008 对齐

Agent 负责维护每个 ActionNode 唯一 Ledger 的调查项、发现与 Artifact 引用，提交更新携带 expected_revision。遇到 OCC 冲突，Agent 重读最新状态和 Diff 后自主决定合并；Runtime 只校验与持久化。M1 用至少两个读取 PostgreSQL 业务数据的只读工具验收真实模型选择与决策。执行与恢复生命周期见[架构文档](../ARCHITECTURE.md)。

## 备选方案

| 方案 | 取舍 |
| --- | --- |
| 固定调查流程 | 调用可预测、便于回归。对已有证据和意外故障的适应有限。 |
| 无案例约束的自主调查 | 调查路径自由，成本、证据覆盖和停止点更难约束和验收。 |

## 后果

Agent 可根据证据走不同调查路径并复用有效结果。验收须覆盖新证据引发的计划变化、预算耗尽时的停止，以及结论和工具轨迹的可追溯性。详见[架构文档](../ARCHITECTURE.md)。

## 开放问题

- 各故障类别的步骤、时限和 token 上限如何校准？
- 缺少权威来源时，哪些证据足以支持中间诊断，哪些结论应保留为未知？
- 哪些 Skill 产物具备可复用的稳定格式？


## Task 009 落地

Ledger 使用 action_node_id 主键；ResultBlock 使用 execution_id 主键，execution_no 在行动内唯一；Artifact 不重复保存行动和任务。跨版本使用不同 ActionNode，Ledger 不共享。Task 无当前版本指针，发布计划在事务内协调，部分唯一索引限制单个 ACTIVE 版本。expected_revision 与 update_id 分别处理 OCC 和重试；租约 token / generation 排除过期执行者。新正式 Migration 不加载历史稿，具体字段与保证见[Schema Design](../SCHEMA_DESIGN.md)。
