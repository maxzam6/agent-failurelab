# Operational Reviewer 冻结说明

Reviewer 审查 Primary 已提出的行动，结合已取得的观察、Ledger、剩余预算和当前提案给出 APPROVE、REVISE 或 ESCALATE。它没有工具权限。Primary 继续负责提议，Runtime 和 Gateway 继续负责校验、权限、派发及安全交接。

## 运行模式

| 模式 | 入口 | 对现场调查的影响 |
| --- | --- | --- |
| 默认关闭 | 使用正常 Agent 入口，`REVIEWER_ENABLED` 留空或设为 `0` | 跳过 Reviewer 初始化、ContextV2、模型请求及审查约束。原有 Primary 预算与 Runtime 安全检查照常生效。 |
| Shadow | 对已有 Trace 调用下述回放命令 | 只使用截至指定提案的事件，在新文件记录判决。消耗独立的 Reviewer 请求，不回写原 Execution。 |
| Active | 为正常 Agent 入口设置 `REVIEWER_ENABLED=1` | 在原有结束、重复、停滞或复审触发点检查提案。修正消耗 Primary 决策轮次。无效响应、超时或复审失败走安全交接。 |

在已配置 Primary 的 PowerShell 环境运行 Shadow。序号取自该 Trace 中 `accepted=true` 的 `decision_validation` 事件，输出文件必须尚不存在。

```powershell
$env:REVIEWER_MODEL = 'deepseek-flash'
uv run --env-file .env python -m evaluation.reviewer_shadow <trace.jsonl> <sequence> <new-shadow.jsonl>
```

启用 Active 时同样指定 `REVIEWER_MODEL`，另设 `$env:REVIEWER_ENABLED = '1'`，再运行原 Agent 入口。设置 `AGENT_TRACE_DIR` 可保存详细时间线。切回默认模式使用 `$env:REVIEWER_ENABLED = '0'`。V2 的单次输出上限为 2,200 Token，超时上限为 40 秒，受 Execution 剩余时间限制。`REVIEWER_MAX_CALLS` 默认为 0，表示没有额外固定次数上限。

## 模块边界

原先 Active 的触发判断、读取审查数据、构建上下文和检查约束分散在 Primary 图的多个阶段。现在图在启用时加载 `agent.active_review.ActiveReview`，将上述工作交给该入口。模型适配器和判决校验仍在 `agent.reviewer`，证据投影和约束分别在 `agent.review_context` 与 `agent.review_constraints`。修复就绪状态的结构判定由 `agent.repair` 共享。Shadow 复用相同上下文构建和判决逻辑。Reviewer Trace、`evaluation.reviewer_metrics` 和 `evaluation.dual_view_metrics` 保留原有接口。

## 默认关闭的依据

Shadow 在 Upstream Event 的历史提案中发现了 Primary 已取得却遗漏的 v1 反证。Active 配对实验显示，发现已有反证和引导下一步调查的效果有差异。

| 场景 | 关键证据（Primary → Active） | 总 Token | 耗时 | Active 结局 |
| --- | --- | --- | --- | --- |
| Projection Writer | 1/2 → 2/2，两份证据均关联到最终 Ledger | 107,968 → 148,357 | 43.52 → 65.12 秒 | COMPLETE |
| Upstream Event | 1/2 → 0/2，未取得 Broker 检查或 v1 反证 | 56,996 → 130,333 | 21.52 → 51.30 秒 | 复审返回无效枚举，安全交接 |

每个场景只有一对 Active 对照。两例实际硬约束拦截均为零，其独立收益仍未知。历史 Trace 的跨节点信息和证据明细可能不完整，截断也可能隐藏反证。现有样本显示成本和耗时上升，调查质量改善不稳定，因此保留为可选实验能力。货币成本尚未配置。

历史报告与实验产物索引见 [M2.1 原型](OPERATIONAL_REVIEWER.md) 和 [M2.2 双视图实验](DUAL_VIEW_REVIEW.md)。
