# ADR-0001 证据感知的 Plan Graph 与线性 Result Store

**状态**　采用 v0.1 架构决策，物理 Schema 为草案

## 背景

一条任务可能已完成多个步骤，只有一个写操作因响应丢失而待确认。恢复既要保存已发生的业务事实，也要重新检查已过期的运行观察。顺序日志能回看过程，但难以定位哪些后续步骤受某条证据影响。

## 决策

- Plan Graph 是唯一的任务组织结构。每个版本保存 DAG，边连接本版节点并记录所需主张和用途。发布时校验完整候选图无环，并以当前计划版本为条件提交。
- Plan Node 声明 `required_state`、`preconditions`、`declared_effects`。Result Store 以 `task_id`、`plan_version_id`、`plan_node_id` 线性关联节点。同一节点可有多条 Result。Result 保存输入输出、状态、证据与 `observed_effects`。按声明与观察缩小复核范围。
- Execution Status 使用 `PENDING`、`RUNNING`、`SUCCEEDED`、`FAILED`、`UNKNOWN`、`BLOCKED`。Evidence Validity 按主张与用途独立评估，使用 `VALID`、`STALE`、`REVOKED`、`CONFLICTED`。
- 写节点跨重规划复用稳定意图。Operation 和 Outbox 同事务登记。每次实际 HTTP 派发使用独立 `attempt_id`，通过执行事件追踪。安全重发保留 `operation_id`、`idempotency_key`、`payload_hash` 与 `dispatch_deadline`。 [Sandbox 接口契约](../SANDBOX_CONTRACT.md)
- 原始证据及执行事件只追加。观察过期只影响要求当前有效的依赖。撤销或冲突也可能影响历史主张。若缺少独立证据支撑已记录的成功，追加更正当前投影并保留成功事件。MVP 在派发前核验直接依赖与证据，复用通过当前验收的输出。复杂 DAG 失效传播后续实现。
- PostgreSQL 保存权威的业务状态投影与事件历史，LangGraph Checkpoint 保存编排进度。两者关联任务与计划版本，恢复时以业务记录重新校验检查点引用。

## 备选方案

| 方案 | 取舍 |
| --- | --- |
| 线性步骤加执行日志 | 实现直接。分支恢复需要额外推断依赖和可复用范围。 |
| 独立 Result Tree | 可以按结果层级浏览。额外的父子关系会重复表达计划依赖，并增加重规划时的同步成本。 |
| 单一节点状态同时表达结果和时效 | 状态读写较直接。已完成探测与探测结果过期可能同时成立，单一状态会丢失其中一项信息。 |
| 只保存 LangGraph 检查点 | 可恢复编排位置。业务操作、证据时效和依赖失效仍需要明确的记录与规则。 |
| 任意有环的业务执行图 | 可直接表达循环依赖。失效传播和重跑终止条件更难验证。 |

## 后果

可用节点依赖定位受影响范围，并按节点查看多次执行或复用结果。需处理计划并发发布、过期证据、迟到结果和租约接管。一次操作超时可留下未知的 Attempt 观察和待对账的 Operation，Result 依据核实后的业务结果更新。调查循环由编排层承载，每版计划可独立校验。 [Schema 设计](../SCHEMA_DESIGN.md)

## 开放问题

- 哪些时效性证据采用固定有效期，哪些以源端版本或事件判定？
- 证据更正后，哪些后继输出可以凭独立证据重新验收？
- 图版本与尝试事件的保留策略如何平衡审计与调试成本？
