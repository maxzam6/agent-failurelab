# ADR-0002 受约束的 Agent 自主调查

**状态**　已采用，适用于 v0.1

## 背景

超时可能来自链路、服务或响应丢失。不同故障需要的取证顺序会变化。同一案例也可能已有部分有效证据。

## 决策

- **下一步主要依据当前 ActionNode 的 Ledger，由 LLM 自主决定。** 每轮从 PlanGraph、ActionNode、Ledger 和相关 Result / Artifact 组织上下文，模型判断待调查项和信息缺口。Python Orchestrator 负责循环、结构校验和路由。Runtime 负责权限、范围、依赖、预算、状态、并发和幂等校验，允许拒绝提案。调查方向和证据的语义解释由模型决定。
- 六种结构化意图为 `REQUEST_CONTEXT`、`SELECT_SKILL`、`CALL_TOOL`、`UPDATE_LEDGER`、`COMPLETE`、`YIELD`。Skill 步骤可依据 Ledger 跳过或调整。工具派发须通过 Gateway，M1 只允许只读工具。
- LLM 以 Patch / Diff 提交 Ledger 修改、基线 revision、稳定 update_id 和 Artifact 引用。可信编排层将核验后的 Patch 转换为当前存储接口的完整候选 items。Runtime 保留 OCC 和幂等校验，版本冲突由 Agent 重读 Ledger 与 Diff，再由 LLM 判断如何合并。
- `COMPLETE` 由 Runtime 按状态、引用和约束验收。优先核验已有记录，缺记录时可只读查询权威外部状态。完整状态查询可证明 `GOAL_SATISFIED`，只有匹配指定操作的权威记录可证明 `OPERATION_CONFIRMED`。两者不能相互替代。
- 正常执行、崩溃接管和外部状态变化后的继续执行共用同一个 Agent Loop。Checkpoint 恢复先定位编排进度，再重读权威记录。发现未落账或冲突时，先核验，再按幂等规则补录和更新 Ledger。

**实现状态**　Runtime 数据库约束与 M1.2 Context Service 已实现。上述 AgentDecision、模型驱动循环、Patch 适配、完整治理与编排恢复属于已确定设计，尚待实现。编排 ActionContext 和 GovernanceResult 契约尚未冻结。详见[架构文档](../ARCHITECTURE.md#ledger-驱动的-agent-loop)。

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
