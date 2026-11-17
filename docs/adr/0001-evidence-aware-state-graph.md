# ADR-0001 Plan Graph、Agent State 与线性 Result Store

**状态**　采用 v0.1 架构决策，Task 009 已实现正式八表 Schema

## 背景

一条任务可能已完成多个步骤，只有一个写操作因响应丢失而待确认。恢复既要保存已发生的业务事实，也要重新检查已过期的运行观察。顺序日志能回看过程，但难以定位哪些后续步骤受某条证据影响。

## 决策

- Plan Graph 表示整个 Task 的计划。每个 Plan Version 是独立 DAG 快照。Agent 根据结果调整计划，Runtime 在发布时校验完整候选图无环，并以当前计划版本为条件提交。
- ActionNode 保存计划定义、`required_state`、`preconditions` 和 `declared_effects`。每次节点执行以 `execution_id` 标识，产生以 execution_id 为主键、action_node_id 为外键的 Result；任务与版本通过行动推导。同一节点可有多次 Execution。一个 Execution 可包含多轮 LLM Turn、多个 Tool 调用和多个 Artifact，只对应一个 ResultBlock。
- ActionNode 还保存 `current_status_snapshot`、`latest_execution_id`、`snapshot_updated_at` 和 `status_summary`。快照来自已验收 ResultBlock，是可重建的物化视图；迟到结果不能无条件覆盖更新状态。Runtime 已通过行动行锁、租约令牌和执行轮次维护投影，支持从历史重建。
- Result Store 统一保存执行和调查产物。ResultBlock 保存执行状态、输入输出、时间和 `observed_effects`，归集 `TOOL_INVOCATION`、`OBSERVATION`、`EVIDENCE`、`HYPOTHESIS`、`INFERENCE`、`DECISION`、`CONCLUSION`、`OTHER` 八类 Artifact。每轮 execution_id 唯一对应一个 ResultBlock，Result 为同一概念的简称。Artifact 通过引用追溯来源、关联执行、证据与修订。历史结果经重新验收后按引用复用。
- ActionStatus 使用 READY、RUNNING、PAUSED、SUCCEEDED、FAILED、UNKNOWN、BLOCKED；ExecutionStatus 独立使用 RUNNING、SUCCEEDED、FAILED、UNKNOWN。Evidence Validity 按主张与用途独立评估，使用 `VALID`、`STALE`、`REVOKED`、`CONFLICTED`。
- 写节点跨重规划复用稳定意图。Operation 和 Outbox 同事务登记。每次实际 HTTP 派发使用独立 `attempt_id`，通过执行事件追踪。安全重发保留 `operation_id`、`idempotency_key`、`payload_hash` 与 `dispatch_deadline`。 [Sandbox 接口契约](../SANDBOX_CONTRACT.md)
- 原始证据及执行事件只追加。观察过期只影响要求当前有效的依赖。撤销或冲突也可能影响历史主张。若缺少独立证据支撑已记录的成功，追加更正当前投影并保留成功事件。MVP 在派发前核验直接依赖与证据，复用通过当前验收的输出。复杂 DAG 失效传播后续实现。
- Agent State 保存执行 Scope 所需的标识、已观察 Ledger revision 和有界引用、消息窗口。模型需要业务快照时通过 Context Service 临时读取。PostgreSQL 保存权威的业务状态与历史，LangGraph Checkpoint 保存编排进度。恢复时重新读取业务记录并核验引用。

## Task 008 对齐

每个 ActionNode 初始化唯一 Ledger，跨执行轮次复用。Agent 管理当前调查项与发现，Runtime 以 expected_revision 执行 OCC，原子更新完整快照并追加 Diff / Revision、身份、时间和 Artifact 引用。冲突由 Agent 重读后决定合并，Runtime 不做语义合并。该行动工作表取代旧案例级独立 Investigation 存储设计；ResultBlock / Artifact 仍保存每轮执行及追加产物。

同一行动只允许一个有效写入执行者，不同行动可以并行。M1 仅允许读取 PostgreSQL 业务数据的只读工具，Gateway 捕获返回和异常交 Runtime 保存。主动让出后新建 execution_id / ResultBlock；崩溃恢复沿用原执行并核验已完成步骤。两者都重读最新 Ledger 和必要 Diff，再进入同一个 Agent Loop。Checkpoint 仅保存编排进度。人工 Task PAUSE 的引用清单与此执行生命周期的区别见 [ADR-0004](0004-human-escalation.md)。详细生命周期与尚未实现的约束见[架构文档](../ARCHITECTURE.md)。

## 备选方案

| 方案 | 取舍 |
| --- | --- |
| 线性步骤加执行日志 | 实现直接。分支恢复需要额外推断依赖和可复用范围。 |
| 独立 Result Tree | 可以按结果层级浏览。额外的父子关系会重复表达计划依赖，并增加重规划时的同步成本。 |
| 单一节点状态同时表达结果和时效 | 状态读写较直接。已完成探测与探测结果过期可能同时成立，单一状态会丢失其中一项信息。 |
| 只保存 LangGraph 检查点 | 可恢复编排位置。业务操作、证据时效和依赖失效仍需要明确的记录与规则。 |
| 任意有环的业务执行图 | 可直接表达循环依赖。失效传播和重跑终止条件更难验证。 |

## 后果

可用节点依赖定位受影响范围，并按节点查看多次执行或复用结果。需处理计划并发发布、过期证据、迟到结果和租约接管。一次操作超时可留下未知的 Attempt 观察和待对账的 Operation，进行中的 Result 在结束时记录核实结果；已经结束的记录不覆盖，更正通过新执行与追加 Artifact 保留。调查循环由编排层承载，每版计划可独立校验。 [Schema 设计](../SCHEMA_DESIGN.md)

## 开放问题

- 接入外部证据源时，哪些来源时间或版本可用于 Dynamic Freshness Policy 核验？
- 证据更正后，哪些后继输出可以凭独立证据重新验收？
- 图版本与尝试事件的保留策略如何平衡审计与调试成本？


## Task 009 落地

Ledger 使用 action_node_id 主键；ResultBlock 使用 execution_id 主键，execution_no 在行动内唯一；Artifact 不重复保存行动和任务。跨版本使用不同 ActionNode，Ledger 不共享。Task 无当前版本指针，发布计划在事务内协调，部分唯一索引限制单个 ACTIVE 版本。expected_revision 与 update_id 分别处理 OCC 和重试；租约 token / generation 排除过期执行者。新正式 Migration 不加载历史稿，具体字段与保证见[Schema Design](../SCHEMA_DESIGN.md)。
