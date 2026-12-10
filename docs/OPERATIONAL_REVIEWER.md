# M2.1 Operational Reviewer 原型

## 接入与配置

原型基于 feature/m1-agent-loop 的 7dbff68。LangGraph 取得租约和目标，由 Primary 提议，DecisionEnvelope 校验后进入 dispatch。此处增加可关闭的审查。APPROVE 或审查额度耗尽后的 SKIP 继续走原有 Orchestrator、Gateway、Ledger 和交付检查。REVISE 通过 schema_feedback 回到 Primary，并占用原有决策轮次。每次运行最多一次修正。复审仍要求修正、输出无效、超时和 ESCALATE 均通过已有 stop_safely 保存 DECISION Artifact、Ledger 引用和 UNKNOWN 执行状态。已在运行的 Runtime 租约和全局期限继续生效。

默认关闭。在已配置 Primary 的环境中，设置以下变量，再使用原 Agent 入口。真实实验使用独立的 Reviewer 客户端和同款 deepseek-flash 模型。

| 环境变量 | 设置 |
| --- | --- |
| REVIEWER_ENABLED | 1 启用 Active，其他值关闭 |
| REVIEWER_MODEL | 单独指定模型 |
| REVIEWER_PROVIDER | deepseek（默认）或 openai-compatible |
| REVIEWER_BASE_URL、REVIEWER_API_KEY | 可独立指定。不同端点须提供单独的密钥 |
| REVIEWER_TOKEN_LIMIT、REVIEWER_TIMEOUT、REVIEWER_MAX_CALLS | 默认 700 个输出 Token、12 秒、每次 Execution 2 次审查 |
| AGENT_TRACE_DIR | 指向新建的本地目录以保存可回放的 Active Trace |

Reviewer 收到 Runtime 的任务目标、当前节点和计划节点状态/依赖、Ledger、观察与日志摘要、Artifact 索引及引用、历史提案及结果、预算和本次候选。历史 Trace 缺少全图时记录 null。输入限制包括最多 24 个索引项、最近 10 个动作及文本摘要截断。截断会影响审查，尤其是早期反证。支持/反驳等语义关系以原 Finding 和观察表述为准，缺失关系显式标记。相同工具和参数的重复提案、连续两次拒绝、COMPLETE 或 YIELD（含 repair）可触发审查。模型只接收消息，返回 JSON。协议字段为 verdict、rationale、concerns（类型、重要性、描述与 Artifact 引用）、required_changes 和 suggestions。程序验证结构及 concerns 引用。普通提醒可随 APPROVE 返回。

review_request 保留输入、系统提示、模型和摘要哈希。review_response 保留模型可见输出、用量及耗时。review_decision 与 review_completed 区分模型判决和实际处理。primary_revision 保留两次提案；是否实质采纳需核对后续 decision_result。review_failed 标示校验、预算或供应方错误。正式质量签核及货币成本仍未取得。

## 真实实验

原始输入、输出、用量和状态保存在本地 `.agent-traces/m21-6b6af423fb894d459bf70ba7fc86c601/`。Shadow 回放只消费已选 decision_validation 及此前事件。下列判读来自对原始记录的核对，待独立人工复核。

| Shadow 场景 | 提案 | 独立核对 | Reviewer Token / 毫秒 |
| --- | ---: | --- | ---: |
| upstream_event 样本 2 | 143 | APPROVE。接受了“窗口无错误”，漏掉同一位点 v1 已报错的反证 | 9,074 / 4,893 |
| projection_writer 样本 2 | 140 | REVISE。识别重复查询部署历史。其理由中把多次尝试写成多次派发，且从空部署记录推断已排除部署影响，均过强 | 4,979 / 5,047 |
| inconclusive 样本 1 | 167 | APPROVE。接受保留未知项并停止修复的交接；此判读只针对收束决定 | 8,548 / 4,293 |

初始三例中，真实问题检出 1/2，关键遗漏检出 0/1，错误批准 1/2，合理收束误驳 0/1。单独补做了上游样本回放以检查输入缺口：从更早的上下文恢复已记录的日志行，仍使用 700 的输出上限，模型触及长度限制，耗时 6,085 毫秒，转入 ESCALATE。该记录保存在 upstream-retained-rows.jsonl，调用用量未知，未混入初始三例。

| projection_writer | 交付 / 就绪 | Primary 请求 | Primary Token | Reviewer Token | 总 Token | 工具派发 | 总耗时 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Round 2 样本 1 | COMPLETE / NOT_READY | 16 | 91,216 | 0 | 91,216 | 8 | 37.98 秒 |
| Round 2 样本 2 | 收尾预算耗尽 / UNKNOWN | 16 | 90,839 | 0 | 90,839 | 8 | 31.13 秒 |
| Active 样本 1 | COMPLETE / NOT_READY | 14 | 83,744 | 5,958 | 89,702 | 8 | 43.44 秒 |

Active 第 4 轮要求修正重复健康查询。第 5 轮 Primary 改为更新 Ledger，Reviewer 批准，Runtime 确认写入。第 6 轮 Primary 再次提出该查询并命中缓存。两次审查共耗时 6.67 秒，后续包括最终交接在内的触发点已用尽额度。最终取得消费者零积压和投影写入失败两份关键证据，报告、Ledger 均保留引用。诊断中的“缺口在增长”仍缺少连续观测。Sandbox 前后相同。样本 1 基线也取得相同关键证据。一次 Active 足以验证闭环，尚不足以归因质量或成本变化。

真实 Active 后补齐了计划节点/依赖读取、连续拒绝触发、非法修正收尾及更精确的派发计数；最终版本由 Mock 与 PostgreSQL 回归覆盖，此 Active 样本对应这些补充前的原型。建议保留默认关闭的实验入口。重复调查可被发现，关键反证识别、低价值提醒和最终交接的审查额度仍限制常态启用的收益。

## 文件与复核入口

- agent/reviewer.py 定义输入、协议、独立适配器及审查上限。agent/graph.py 接入闭环，agent/orchestrator.py 保存交接，agent/trace.py 提供独立计量和脱敏。runtime/service.py 查询现有计划图。
- evaluation/reviewer_shadow.py 回放指定 Trace 和提案序号。evaluation/reviewer_metrics.py 接受独立标签、Active 和基线 Trace，输出质量分子/分母与资源差值。tests/test_reviewer.py 覆盖协议、异常、上限、无工具请求和真实持久化。
- 可用 `python -m evaluation.reviewer_shadow TRACE SEQUENCE NEW_OUTPUT` 复核历史提案。实验目录中的 analyst-labels.json、compare-1.json 和 compare-2.json 保存暂定判断和两个独立对照。可用 `python -m evaluation.reviewer_metrics LABELS ACTIVE_TRACE BASELINE_TRACE` 重算。
