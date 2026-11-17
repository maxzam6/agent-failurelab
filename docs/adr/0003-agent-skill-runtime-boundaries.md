# ADR-0003 Agent、Skill、Tool 与 Runtime 的职责边界

**状态**　已采用，适用于 v0.1

## 背景

Agent 可根据证据提出不同调用。Skill 能封装领域经验。写操作、权限和状态变更需要可复核的执行规则，尤其是在同一操作存在多个派发尝试时。

## 决策

| 角色 | 责任 |
| --- | --- |
| Agent | 核心决策主体。通过 LLM Agent Loop 分析证据、提出和验证假设、选择 Skill 和 Tool、动态调整计划，并提出恢复或升级。 |
| Skill | 版本化的领域调查方法。描述适用场景、目标、必要输入、推荐步骤、所需工具、预期输出和完成条件。Agent 通过 SELECT_SKILL 选择，并按 Ledger 调整推荐方法。 |
| Tool | 一个具体的可调用能力，例如查 Operation 状态、查 Sandbox 提交凭据、读 Gateway 事件或探测数据库。声明输入、权限、时限、副作用及重试契约。 |
| Runtime | 持有 Plan Graph、行动级 Ledger / Revision 和 Result Store，提供计划及结果读取、Artifact 追加和复核能力。负责状态迁移、版本、Checkpoint 协调、权限、预算、Operation、Attempt、Outbox 和审计。 |
| Gateway | 工具统一入口，负责注册、路由、参数与授权校验、凭据、幂等和可靠派发。通过 Runtime 登记 Operation 与 Outbox，捕获工具结果和执行事件供 Runtime 持久化。 |

Agent 通过 Runtime 读取相关 Result、证据和未解决事项，并提交假设、推断、结论建议和复核请求。Runtime 从受信上下文识别提交者，校验权限、`execution_id` 所属执行和引用，将产物追加到相关 Result Block。工具观察和证据保留来源，Agent 判断单独标记，后续修订保留原记录。Agent 无数据库访问权限。调查语义推理和路径选择由 Agent 完成，Runtime 执行状态和证据规则。

Agent、Runtime 和 Gateway 在同一应用内协作。外部工具调用经 Gateway，首个业务适配器 Exchange Infrastructure Sandbox 保留 HTTP 边界并提供权威运维结果。首个场景及阶段见 [ADR-0005](0005-exchange-infrastructure-sandbox.md)。LangGraph 编排 Agent 节点、LLM 和工具调用、条件路由与调查循环。Agent State 保存必要的标识与引用，Context Service 按需组装临时上下文，Checkpoint 保存编排进度。业务恢复从 Runtime 的持久记录及 Sandbox 权威凭据核验状态。详见[架构文档](../ARCHITECTURE.md)。

ActionNode 是 PlanGraph 中的行动单元，其快照由已验收 ResultBlock 生成。Context Service 按需读取这些快照和必要历史；每轮 execution_id 对应一个 ResultBlock，多个 Artifact 保留观察、证据、假设、推断、决策和结论的来源与修订。快照及 Agent State 均不替代完整执行记录。Task 009 已实现数据库事务与最小任务归属校验；真实 LLM 决策、工具调用、完整权限预算和编排恢复仍待实现。

## 注册与派发

Skill Registry 独立于 Gateway 的 Tool Registry。首版 Skill Registry 计划读取仓库内版本化定义，包含适用场景、目标、输入、推荐方法、可用 Tool、预期输出和完成条件。SELECT_SKILL 解析调查方法，CALL_TOOL 才提出具体工具调用。Skill 可以引用 Tool，不能授予权限或绕过 Gateway。Skill Registry 和 Gateway 工具执行仍待实现，不新增 Skill 表或独立服务。

模型基于 Ledger 和 Context 提议动作。Python Orchestrator、Runtime 与 Gateway 校验结构、权限、行动范围、依赖、预算和执行状态。M1 只允许 READ_ONLY。后续写操作还须在产生副作用的权威系统事务内复核业务前置条件。Gateway 捕获工具结果及异常，Runtime 保存执行证据，Agent 决定 Ledger 调查内容。参见[三层核验](../ARCHITECTURE.md#tool-操作前的三层核验)。

## 备选方案

| 方案 | 取舍 |
| --- | --- |
| Agent 直接持有客户端与凭据 | 路径短。各调用点均需独立维护权限、超时、去重和审计，容易出现覆盖缺口。 |
| Skill 自行编排任务和执行工具 | 单个领域流程可封装完整。跨 Skill 的授权、预算和生命周期状态易失去统一裁定。 |
| 一开始拆成独立 Agent、Skill 和 Gateway 服务 | 便于分别部署。v0.1 会增加网络故障点和运维成本。 |

## 后果

模型可动态决策，所有工具执行仍具有统一的权限、记录及恢复入口。需要为每个 Tool 明确效果类型、结果证据、并发语义和 retry policy。工具输出进入调查流程时须视为数据。

## 开放问题

- Sandbox 能承诺哪些操作结果、幂等键作用域与保留期？
- 初期角色、目标资源和恢复操作的授权粒度如何定义？
- 哪些审计字段可持久化原始内容，哪些只保存脱敏载荷或受控引用？


## M1.2 已实现边界

M1.2 通过进程内 Context Service 组织只读查询。可信编排层提供 Scope，模型提出固定类型的 ContextRequest，Runtime 验证任务归属并读取权威数据。Agent State 保留引用，临时 ContextBundle 保留每次观察的来源和时间。服务单独处理有限的基础设施重试，编排层负责有上限的模型请求修正。详见 [M1.2 Context Service](../ARCHITECTURE.md#m12-context-service)。

M1.2 的 Dynamic Freshness Policy 由可信调用层按数据类型、来源与操作策略解析。模型可表达新鲜度需求，但不能降低系统要求。高风险写入必须由实际产生副作用的权威系统在执行时复核前置条件。见 [Dynamic Freshness Policy](../ARCHITECTURE.md#dynamic-freshness-policy)。
