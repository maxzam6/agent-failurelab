# ADR-0005 Exchange Infrastructure Sandbox 作为首个外部适配器

**状态**　领域决策已确定，接口及模拟机制待实现和评审。

## 背景

Agent FailureLab 聚焦数字资产交易所基础设施的故障诊断与安全恢复。首个场景需要同时验证模型能否按 Ledger 自主调查，以及在运维操作有副作用、结果未知时能否安全对账。

## 决策

- 第一个外部适配器为 Exchange Infrastructure Sandbox，保留独立 HTTP 边界。首个场景为 Consumer Deployment Regression，覆盖 Consumer 部署、消息积压和下游 Projection 滞后。
- M1.3 提供六类只读调查 Tool，验收诊断及恢复建议。M2 开放受治理的 `ROLLBACK_DEPLOYMENT`，沿用 Operation、Attempt、Outbox 及权威终态协议。M3 验收同一 Agent Loop 内的恢复、故障注入和评估。
- 用 PostgreSQL 模拟消息分区及消费进度。Runtime 与 Sandbox 可共用开发实例，各用独立 schema、访问角色和事务，跨边界通过 HTTP。Operation 提交、服务恢复和注入器真值各自核验。
- 保留 Ledger 驱动决策、六种 AgentDecision、Context Service、Skill 与 Tool 分离、人工 TaskControlCommand 边界和定向外部通知设计。

## 结果

Sandbox 提供可观察的基础设施状态和可重复的故障时间线。真实消息队列和更多运维接口留作后续扩展。物理数据布局、模拟推进节奏、服务授权和回滚资格策略仍需实现评审。

[领域设计](../SANDBOX_DESIGN.md) · [接口契约](../SANDBOX_CONTRACT.md) · [Agent / Skill / Runtime 边界](0003-agent-skill-runtime-boundaries.md)
