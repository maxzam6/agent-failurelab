# Task 015：Execution 决策与证据追踪

追踪默认关闭。启用后，每个 Execution 向 `AGENT_TRACE_DIR/<execution_id>.trace.jsonl` 追加事件；同一 Execution 续跑使用新的 `run_id`。不修改 Runtime Schema、模型 Prompt、提案选择、工具或 Ledger 验收。文件写入失败不会改变 Agent 的决策和派发，但该次 Trace 会有缺口。

```powershell
$env:AGENT_TRACE_DIR = 'D:\agent-failurelab\.agent-traces'
uv run --env-file .env python -m agent.demo
```

评测代码也可在构造 `DecisionOrchestrator` 时传入 `scenario_label=case`，该字段只进入 `execution_started` 事件，不进入模型上下文。现有外部评测脚本的简短 `trace` 数组仍可保留；JSONL 按 `execution_id` 与它关联。**不在 Trace 中写 Ground Truth。** 不需要调用真实模型来测试追踪；`tests/test_trace.py` 使用 HTTP Mock。

JSONL 使用 `schema_version=1`。每行都有 `sequence`、UTC `timestamp`、`execution_id`、`run_id`、`turn` 和 `event`。主要事件如下：

| 事件 | 关键字段 |
| --- | --- |
| `execution_started` / `execution_finished` | commit SHA、预算、评测标签、模型、`total_model_calls`、`decision_turns`、Gateway 预算尝试数、观测到的 Token 汇总、耗时、最终状态。模型请求按 `model_request` 计数，失败后再次发送会产生新请求。评测用请求与结果事件配对，兼容旧 footer |
| `context_availability` | Ledger revision、已知 Artifact、Context Index 候选、进入模型工作视图及省略的 ID 和原因、工作视图全文 |
| `model_request` / `model_request_failed` | 适配器实际发给供应方的 model、参数、消息角色与内容、可见 Artifact ID、Ledger revision、工具名称、描述和 Schema；请求失败时记录异常类型与延迟 |
| `provider_response_raw` | 供应方可观察的 content、按原始顺序排列的所有 tool calls、finish reason 和 usage；不采集内部思维链 |
| `model_response` | 每个候选的 ID、顺序、原始参数、action、工具及参数、accepted/rejected/discarded、适配器最终选择、Token 与延迟 |
| `decision_validation` / `decision_result` | Schema 接受或拒绝、执行结果与错误阶段 |
| `tool_selected` / `tool_scope` / `tool_cache` / `gateway_execution` | 原始与规范化参数、范围与权限、缓存命中、是否派发、重试、耗时、错误码 |
| `artifact_persisted` / `tool_observation` / `context_index_added` / `context_read_result` | 生成的 Artifact ID、结果概要、结果形态与列表条数、原始内容摘要哈希、缓存索引及回读状态 |
| `ledger_patch_proposed` / `ledger_patch_validated` / `ledger_patch_rejected` / `ledger_patch_committed` | 原补丁、实际字段、修订前后的 finding 和 artifact_refs、验证及提交结果；`text_artifact_ids_without_refs` 标出文字提到但结构化引用遗漏的 ID |
| `final_diagnosis` | COMPLETE/YIELD、报告正文及 `report_artifact_refs` 整体引用、最终 Ledger 的独立引用、未知项、诊断等级及确认状态 |

按 `sequence` 排序重建一次运行：先看 `model_request` 确认实际可见消息与工具，再用 `provider_response_raw` 对照 `model_response.candidates` 和 `decision_validation`，随后沿 `tool_selected` → `tool_scope` → `tool_cache` → `gateway_execution` → `tool_observation` 确认取证。将 `context_availability` 与 `context_index_added`、`context_read_result` 对齐，区分“已入库”和“模型看到了”。最后比较 `ledger_patch_proposed`、`ledger_patch_committed` 与 `final_diagnosis`。`artifact_persisted.content_digest` 可用于回读原 Artifact 后校对摘要来源。

一份可按顺序阅读的**脱敏示意文件**见 [TRACE_EXAMPLE.jsonl](TRACE_EXAMPLE.jsonl)。它展示了两个原始提案中只选第一个，以及 finding 提到 Artifact ID 但 `artifact_refs` 仍为空。实际文件每行是一个 JSON 对象。下面摘出两行：

```jsonl
{"schema_version":1,"sequence":8,"execution_id":"00000000-0000-0000-0000-000000000001","run_id":"00000000-0000-0000-0000-000000000002","turn":2,"event":"model_response","candidates":[{"order":0,"proposal_id":"call-1","action_type":"CALL_TOOL","tool_name":"query_service_logs","disposition":"accepted"},{"order":1,"proposal_id":"call-2","action_type":"YIELD","disposition":"discarded","reason":"LATER_PROPOSAL"}],"adapter_result":"FIRST"}
{"schema_version":1,"sequence":15,"execution_id":"00000000-0000-0000-0000-000000000001","run_id":"00000000-0000-0000-0000-000000000002","turn":3,"event":"ledger_patch_validated","submitted_fields":[{"type":"UPDATE","changes":{"finding":"Artifact 00000000-0000-0000-0000-000000000003 shows earlier errors"}}],"candidate_items":[{"finding":"Artifact 00000000-0000-0000-0000-000000000003 shows earlier errors","artifact_refs":[]}],"text_artifact_ids_without_refs":[{"artifact_id":"00000000-0000-0000-0000-000000000003"}]}
```

Trace 写入前会按字段名脱敏 API Key、Authorization、token、password、cookie 等，并替换运行环境中的模型和 Sandbox 密钥、Bearer 值及 URL 密码。追踪目录应仅供本地评测使用；模型消息、工具参数、诊断正文及供应方原始响应可能含业务内容，不应上传或提交。`.agent-traces/` 与 `*.trace.jsonl` 已被 Git 忽略。

当前边界：报告没有结构化 Claim 模型，所以 `final_diagnosis.claims` 将整段结论记录为一条并附报告级引用，不能证明每个句子均受支持。供应方未返回的候选、缓存 Token 或内部状态无法补录。写入失败或进程崩溃时文件可能不完整，按最后一条事件判断缺口。Context Index 中存在但未进入消息的证据会标记省略，不能据此推断模型是否从正文推知该证据。
