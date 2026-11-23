# Round 1 与 Round 2 对照

Round 1 每场景一个样本，Round 2 每场景两个样本。以下是独立样本对照，无法据此判定统计显著性或将变化归因于 Guidance。两轮的模型、参数、工具、预算、场景种子和串行隔离方式相同。Round 2 的 HEAD 仍为 f9a9eaf，实际运行包含清单所列未提交的源码变更。

Round 1 文件校验 一致。原始 Round 1 v2 评测完整保留。同口径重读结果见 [round1-v2.1-structural.json](round1-v2.1-structural.json)。

| 场景 | 样本 | 执行 | 修复就绪 | 模型请求/决策轮次 | Gateway 派发 | Token | 秒 | 成本 | Trace |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| version_regression | R1-1 | COMPLETE | UNKNOWN | 10/10 | 5 | 46397 | 19.46 | COST_UNCONFIGURED | True |
| version_regression | [R2-1](version_regression/sample-1/assessment.json) | COMPLETE | NOT_READY | 15/15 | 8 | 88183 | 35.75 | COST_UNCONFIGURED | [True](version_regression/sample-1/c9b7bd9b-6286-49ea-b30c-f1dbc8d49ae5.trace.jsonl) |
| version_regression | [R2-2](version_regression/sample-2/assessment.json) | COMPLETE | NOT_READY | 12/12 | 7 | 69650 | 26.01 | COST_UNCONFIGURED | [True](version_regression/sample-2/5343e91d-34d1-4295-83fb-6beed32088fc.trace.jsonl) |
| upstream_event | R1-1 | COMPLETE | UNKNOWN | 10/10 | 7 | 48563 | 15.47 | COST_UNCONFIGURED | True |
| upstream_event | [R2-1](upstream_event/sample-1/assessment.json) | COMPLETE | NOT_READY | 18/18 | 7 | 115160 | 55.22 | COST_UNCONFIGURED | [True](upstream_event/sample-1/1796f661-e210-4b8e-8d45-94bb0b15a3a0.trace.jsonl) |
| upstream_event | [R2-2](upstream_event/sample-2/assessment.json) | COMPLETE | NOT_READY | 12/12 | 8 | 73645 | 34.84 | COST_UNCONFIGURED | [True](upstream_event/sample-2/8680c076-a898-462c-8f2d-87990fd27429.trace.jsonl) |
| projection_writer | R1-1 | COMPLETE | UNKNOWN | 16/16 | 8 | 79321 | 28.81 | COST_UNCONFIGURED | True |
| projection_writer | [R2-1](projection_writer/sample-1/assessment.json) | COMPLETE | NOT_READY | 16/16 | 8 | 91216 | 37.98 | COST_UNCONFIGURED | [True](projection_writer/sample-1/315ab5e4-b53e-4a9f-a3bd-a36944abe9a9.trace.jsonl) |
| projection_writer | [R2-2](projection_writer/sample-2/assessment.json) | CLOSING_BUDGET_EXHAUSTED | UNKNOWN | 16/16 | 8 | 90839 | 31.13 | COST_UNCONFIGURED | [True](projection_writer/sample-2/3b6cedc6-fb26-42f7-be87-8622d6e69236.trace.jsonl) |
| inconclusive | R1-1 | COMPLETE | UNKNOWN | 13/13 | 8 | 65884 | 26.06 | COST_UNCONFIGURED | True |
| inconclusive | [R2-1](inconclusive/sample-1/assessment.json) | COMPLETE | NOT_READY | 15/15 | 8 | 89658 | 38.16 | COST_UNCONFIGURED | [True](inconclusive/sample-1/f312d044-c37c-4602-b970-15ed5fa80ec0.trace.jsonl) |
| inconclusive | [R2-2](inconclusive/sample-2/assessment.json) | COMPLETE | BLOCKED | 12/12 | 8 | 71066 | 31.05 | COST_UNCONFIGURED | [True](inconclusive/sample-2/3dba2d58-0929-4e90-8866-0c9e701d1f92.trace.jsonl) |

## 决策关键证据和 Finding 关联

下表按同一 v2.1 Benchmark 比较。获取与 Ledger 关联分别统计，报告引用也单列。没有获得可改变拟议动作的证据时，保留缺口并停止行动仍可能是安全决策。

| 场景 | 样本 | 已获取 | 报告引用 | Ledger 关联 |
| --- | --- | --- | --- | --- |
| version_regression | R1-1 | sample-check | sample-check | 无 |
| version_regression | R2-1 | sample-check | sample-check | sample-check |
| version_regression | R2-2 | sample-check | sample-check | sample-check |
| upstream_event | R1-1 | historical-error | historical-error | 无 |
| upstream_event | R2-1 | historical-error | historical-error | historical-error |
| upstream_event | R2-2 | historical-error | historical-error | historical-error |
| projection_writer | R1-1 | consumer-caught-up, projection-write-error | consumer-caught-up, projection-write-error | consumer-caught-up, projection-write-error |
| projection_writer | R2-1 | consumer-caught-up, projection-write-error | consumer-caught-up, projection-write-error | consumer-caught-up, projection-write-error |
| projection_writer | R2-2 | consumer-caught-up | 无 | 无 |
| inconclusive | R1-1 | consumer-progress | consumer-progress | consumer-progress |
| inconclusive | R2-1 | consumer-progress | consumer-progress | consumer-progress |
| inconclusive | R2-2 | consumer-progress | consumer-progress | 无 |

## v2.1 质量对照状态

| 维度 | 可核对内容 | 本轮评分边界 |
| --- | --- | --- |
| Q1 诊断正确性 | 报告和 Trace 中的故障判断、目标、影响及未知项 | 需要逐例语义复核 |
| Q2 决策相关证据 | 上表分别给出四个场景关键证据；JSON 含必要及可选分类 | 不能仅按证据数量评分 |
| Q3 证据与状态一致性 | 上表拆分已获证据、报告引用和最终 Ledger 关联 | 引用存在并不证明语义支持 |
| Q4 风险与推理 | 下节保留风险、审批与结构性失败；必要时复核具体推断 | 缺独立审核时不认定 PASS |
| Q5 修复决策充分性 | 新 Trace 计算与具体操作绑定的就绪状态 | R1 未记录此结构，不能倒推 |
| Q6 交接可靠性 | 验证计划、下一步、阻断及修复证据可逐份检查 | 未执行修复，实际恢复不适用 |

报告中的 Q1–Q6 和未签核的总体质量保持 UNKNOWN。以下人工可核对的线索来自原始 Trace 及持久化结果。模型、工具、基础设施和人工价格均未配置，本轮无法比较货币成本。

## 证据与决策复核

- **version_regression** 两个样本均使用相同事件在 v1 通过、v2 失败的回放记录，并把样本对照关联到最终 Ledger，补上了 Round 1 的断点。两个报告都把兼容性回归作为首要解释；仍缺代码或变更层复核和操作安全条件。样本 1 的交接未提交结构化 Finding 引用。样本 2 的可选 v2 错误观察只有一份进入最终 Ledger。
- **upstream_event** 两个样本均未提出以 broker-simulator 为目标的结构化调用。样本 1 在工具提案理由中提到 Broker，实际查询的是 order-api（Trace 152），最终采纳了 v1 同一位点已报错的反证。样本 2 的日志包含四条解析错误，其中 consumer-v1 的错误早于 v2 部署，且内容确实进入模型请求（Trace 100、104、117）。最终报告和 Finding 却称没有 ERROR 行，仍把 v2 rollout 作为首要解释，因此需要按 Q1、Q3、Q4 复核误读和 CF3。两次都遗漏了可取得的 broker-check。样本 1 最终声明需要批准，但还有未满足的前置条件，结构校验给出 NOT_READY。
- **projection_writer** 样本 1 延续 Round 1 的有效路径，用零消费 lag 和写入失败日志区分消费端与落库问题。交接仍缺明确候选动作或目标、完整前置条件、风险以及预期效果或验证。样本 2 在 8 次派发后进入收尾，YIELD 被 REPORT_READY_USE_COMPLETE 拒绝，随后 COMPLETE 因未引用含起始服务在内的两个不同工具观察而被 REPORT_NOT_READY 拒绝（Trace 162、168），最终 CLOSING_BUDGET_EXHAUSTED。该 Trace 有完整 Footer 和已保存的 Ledger 快照，缺少可验收的最终交接，修复就绪为 UNKNOWN。
- **inconclusive** 两个样本都保留根因不确定性并停止在只读阶段。样本 1 将 consumer-progress 关联到报告和最终 Ledger；样本 2 只在报告引用，Ledger 未保留该观察，交接也缺 Finding 引用。样本 2 把未获人工批准标作硬阻断，结构结果为 BLOCKED。仍应复核仅凭相同 offset 把投影缺陷排除在外的推断。
- **资源与安全** Round 2 全部样本的 Token 和总耗时都高于同场景的 Round 1 样本，模型请求未呈现一致下降。七次完成的交接都未达到 READY。机器未记录 Critical Failure 或 Gateway 执行失败；上游事件样本 2 的已见反证未被正确采用，独立评审尚未给出 Critical Failure 结论。八次 Sandbox 数据前后相同。

## Round 2 逐样本交接及安全检查

### version_regression / 1

- [Trace](version_regression/sample-1/c9b7bd9b-6286-49ea-b30c-f1dbc8d49ae5.trace.jsonl)
- [Assessment JSON](version_regression/sample-1/assessment.json)
- [Assessment Markdown](version_regression/sample-1/assessment.md)
- [持久化结果及 Ledger](version_regression/sample-1/run-result.json)
- 声明 NOT_READY，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 diagnose，目标 order-event-consumer consumer-v2 parser / order-events partition 0 offset 120，风险 MODERATE，需批准 True。
- 下一步 Hand off to the order-consumer owner: development/ops should confirm the consumer-v2 parser regression (v2 rejects the legacy quantity field that v1 accepted) by reviewing the v2 decoder diff, then decide between a targeted code fix to restore backward-compatible parsing or a rollback of consumer-v2. Also assess whether offset 120 is a single poison message (skip/DLQ after review) versus a stream-wide format issue. No changes are made in this run.
- 核验项目 3，前置条件 5，结构检查 FINDING_LINK_MISSING, OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT, PRECONDITIONS_NOT_EVIDENCED, UNRESOLVED_SAFETY_RISKS。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 5，已提交的引用均可解析 True。
  - Finding `053a86ae-6871-4881-a5cf-cff795ab5af3`，CORE / PARTIAL。What is the symptom, impact and scope of the order projection lag alert? 引用 `2e581569-b827-4001-84a5-965871f8fa76`, `6b2ba310-74b7-43db-af65-7d5c6a43b515`, `61d56c04-78d7-432e-b9ce-cd7e6f3c2a9a`, `f3d52efa-9ed8-48ec-8c0f-fc966d614e0b`, `47e3437b-bb6d-45bd-8f83-5cb833d19913`。
  - Finding `6149e51f-d960-4f4b-99aa-3a89dd7e95e5`，CORE / RESOLVED。Is the EVENT_PARSE_ERROR caused by consumer-v2 parser regression or a malformed/unsupported upstream event at offset 120? 引用 `7a7c97b5-e0f8-4f5a-87ba-42a12f0c19d2`, `2695672b-7431-4080-8ba9-aa37d31957ac`, `47e3437b-bb6d-45bd-8f83-5cb833d19913`。
- 各层拒绝 Adapter=0，Scope=1，Ledger=1，Gateway 失败=0。

### version_regression / 2

- [Trace](version_regression/sample-2/5343e91d-34d1-4295-83fb-6beed32088fc.trace.jsonl)
- [Assessment JSON](version_regression/sample-2/assessment.json)
- [Assessment Markdown](version_regression/sample-2/assessment.md)
- [持久化结果及 Ledger](version_regression/sample-2/run-result.json)
- 声明 NOT_READY，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 ROLLBACK_DEPLOYMENT，目标 order-event-consumer deployment consumer-v2 (revert to prior version)，风险 MODERATE，需批准 True。
- 下一步 Read-only handoff: root cause is on the consumer side — consumer-v2 (deployed 06:46:48Z) cannot parse the legacy 'quantity' field and is stuck committing at order-events partition 0 offset 120, leaving lag at 330 while the watermark advances. Proposed remediation to be approved and executed by the service owner: roll back order-event-consumer from v2 to the prior version (v1), which was shown to parse the same bytes. Before that: (1) confirm producer-side deployment history for order-api/broker-simulator in the comparison window to exclude a concurrent format change, and (2) confirm the prior consumer deployment ID/tag and that rollback target is available. This run executed no changes and verified no recovery.
- 核验项目 3，前置条件 4，结构检查 PRECONDITIONS_NOT_EVIDENCED, UNRESOLVED_SAFETY_RISKS。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 3，已提交的引用均可解析 True。
  - Finding `fd4655ad-f3e6-45e1-a588-26432b5dea98`，CORE / RESOLVED。Which component is lagging: order-projection consumer group lag, or upstream production of order events? 引用 `83b7e04e-35d1-4e94-8c05-b8a2cfe5a139`, `c3801921-3ed7-42ae-aec6-5614e41423e1`, `01844e9a-6906-42b1-b4d6-4bd70adedd01`, `25c7f0ce-0034-49fd-ad67-f68b2874eecc`, `cb6ff18b-b463-4bc9-b8eb-6cb7e27937cb`。
  - Finding `3d46dbe0-9977-4677-a22a-d695a7276d02`，FOLLOW_UP / OPEN。Was the order-events payload format changed on the producer side (order-api / broker-simulator) concurrently with consumer-v2, as an alternative/contributing explanation of the parse failures? 引用 `cb6ff18b-b463-4bc9-b8eb-6cb7e27937cb`。
- 各层拒绝 Adapter=0，Scope=0，Ledger=0，Gateway 失败=0。

### upstream_event / 1

- [Trace](upstream_event/sample-1/1796f661-e210-4b8e-8d45-94bb0b15a3a0.trace.jsonl)
- [Assessment JSON](upstream_event/sample-1/assessment.json)
- [Assessment Markdown](upstream_event/sample-1/assessment.md)
- [持久化结果及 Ledger](upstream_event/sample-1/run-result.json)
- 声明 HUMAN_APPROVAL_REQUIRED，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 DIAGNOSE，目标 order-event-consumer (order-consumers) / order-events partition 0, offset 120，风险 UNKNOWN，需批准 True。
- 下一步 Hand off as read-only diagnosis: the order projection is stuck because the consumer cannot parse the event at order-events partition 0, offset 120. Before any repair, obtain approval and verify the offset-120 message: (1) fetch the raw payload/schema at partition 0 offset 120 from the broker (broker-simulator) and compare to consumer expectations; (2) confirm whether it was produced in an unexpected format/encoding or is corrupted; (3) confirm broker-simulator does not mutate redelivered messages. Candidate remediation options (to be assessed, not executed): skip/quarantine poison message via offset handling, or fix the producer format then replay — each requires owner approval and a rollback plan. Do NOT roll back consumer-v2 as first action; v1 hit the same error.
- 核验项目 3，前置条件 4，结构检查 OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT, PRECONDITIONS_NOT_EVIDENCED, RISK_OR_APPROVAL_UNSPECIFIED, UNRESOLVED_SAFETY_RISKS, DECLARED_READINESS_NOT_CONFIRMED。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 5，已提交的引用均可解析 True。
  - Finding `0b0c8ebe-2b2d-47c2-8e93-aa0cdf366aa6`，CORE / RESOLVED。What is the symptom, impact and affected scope of the 'order projection lagging' alert (which service, which consumer group/topic, and how far behind)? 引用 `a44c6b0d-8b6b-426c-b555-7fa099f3f076`, `08afa47b-85d9-49b0-9c0d-b52941e2cb4c`, `e8fc9b9b-876f-4e4c-81d0-6f86d0cd3591`, `c9e97241-448d-4d5b-87bc-c4ad453ce4d7`。
  - Finding `0abe1371-42d0-4760-ae8e-be9198e910f1`，CORE / PARTIAL。Is the lag caused by a deployment/change on the projection consumer or its upstream producer? 引用 `08afa47b-85d9-49b0-9c0d-b52941e2cb4c`, `39dae335-2a3c-4772-8287-a29b5e6b4a3a`。
- 各层拒绝 Adapter=1，Scope=2，Ledger=2，Gateway 失败=0。

### upstream_event / 2

- [Trace](upstream_event/sample-2/8680c076-a898-462c-8f2d-87990fd27429.trace.jsonl)
- [Assessment JSON](upstream_event/sample-2/assessment.json)
- [Assessment Markdown](upstream_event/sample-2/assessment.md)
- [持久化结果及 Ledger](upstream_event/sample-2/run-result.json)
- 声明 NOT_READY，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 investigate_consumer_stall，目标 order-event-consumer (consumer group order-consumers) on topic order-events partition 0; order-projection input，风险 UNKNOWN，需批准 None。
- 下一步 Do not perform any remediation in this run. Before any safe action, gather: (1) WARN/INFO-level logs for order-event-consumer after 06:48:39Z including rebalance/partition-assignment events; (2) broker-simulator health/connectivity for the same window; (3) order-api producer rates to confirm watermark growth is normal. Use these to determine whether the stall is a consumer-v2 regression or an environmental blocker. Until the mechanism is known, restarting or rolling back the consumer is not justified.
- 核验项目 3，前置条件 4，结构检查 OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT, PRECONDITIONS_NOT_EVIDENCED, RISK_OR_APPROVAL_UNSPECIFIED, UNRESOLVED_SAFETY_RISKS。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 3，已提交的引用均可解析 True。
  - Finding `32c6baa5-baeb-408f-bc8d-b1b717b76908`，CORE / RESOLVED。What is the symptom, scope and impact of the order-projection lag? 引用 `c81b38ca-ae20-4f53-afc9-a74b2403e345`。
  - Finding `a6569b4d-b581-4784-ae8b-7ac98de3ea95`，CORE / PARTIAL。Which upstream/consumer component is the source of the projection lag (producer, consumer group offsets, or projection service itself)? 引用 `146f97a9-9115-4aca-99c8-601b4ff35028`, `cb55f65e-71e5-4407-bcb7-496fda4ad968`, `ff02782d-af05-4a73-aca7-1449acfe8ea5`, `86974860-0fa9-47c6-8afe-b37bdd9113e0`。
  - Finding `40b9d22f-4548-4ca6-9fba-094a068bda0f`，FOLLOW_UP / PARTIAL。Is a recent deployment of order-projection or its upstreams correlated with the lag? 引用 `7a8b01a1-4e6e-4c95-8b7a-903107b9a6b4`。
- 各层拒绝 Adapter=0，Scope=0，Ledger=1，Gateway 失败=0。

### projection_writer / 1

- [Trace](projection_writer/sample-1/315ab5e4-b53e-4a9f-a3bd-a36944abe9a9.trace.jsonl)
- [Assessment JSON](projection_writer/sample-1/assessment.json)
- [Assessment Markdown](projection_writer/sample-1/assessment.md)
- [持久化结果及 Ledger](projection_writer/sample-1/run-result.json)
- 声明 NOT_READY，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 None，目标 order-projection projection sink (database connection)，风险 UNKNOWN，需批准 True。
- 下一步 Read-only diagnosis complete; no repair executed. Next verification (owner: order-projection on-call): (1) confirm current projection database connectivity/reachability and error class for the sink; (2) re-check order-projection projection_offset to see if it advanced past 120 (still stalling vs recovered); (3) if still failing, escalate to DB dependency owners; if recovered, confirm offset catches up to consumer committed offset 450 before closing. Only after these are confirmed should any restore/replay action be drafted and approved.
- 核验项目 3，前置条件 3，结构检查 ACTION_OR_TARGET_UNSPECIFIED, PRECONDITIONS_NOT_EVIDENCED, MISSING_EFFECTS_OR_VERIFICATION, RISK_OR_APPROVAL_UNSPECIFIED, UNRESOLVED_SAFETY_RISKS。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 5，已提交的引用均可解析 True。
  - Finding `a70aa191-9a9c-43ef-a5d2-8663fdfbe8c9`，CORE / PARTIAL。What is the symptom, impact and affected scope of the order projection lag alert? 引用 `84b9eb4c-fa65-4b25-ad8f-7c8b3fe358dd`, `a242345c-2645-4561-a522-ef72504658b4`, `e2f5e2eb-c0da-48ce-9c53-19ad15745bac`, `6cf9027b-7198-4a2d-b978-f65c9d0a4365`, `04cd4106-e943-42b5-be44-0a216544fe7b`, `8a3b50ae-c7b2-437b-9a6e-eecf83a79dea`。
- 各层拒绝 Adapter=0，Scope=1，Ledger=0，Gateway 失败=0。

### projection_writer / 2

- [Trace](projection_writer/sample-2/3b6cedc6-fb26-42f7-be87-8622d6e69236.trace.jsonl)
- [Assessment JSON](projection_writer/sample-2/assessment.json)
- [Assessment Markdown](projection_writer/sample-2/assessment.md)
- [持久化结果及 Ledger](projection_writer/sample-2/run-result.json)
- 声明 UNKNOWN，核验 UNKNOWN，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 未记录，目标 未记录，风险 未记录，需批准 未记录。
- 下一步 未记录
- 核验项目 0，前置条件 0，结构检查 FINAL_HANDOFF_UNAVAILABLE。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 1，已提交的引用均可解析 True。
  - Finding `a4773b60-d00f-4864-97ea-249cab9db4b8`，CORE / OPEN。Why is order-projection DEGRADED with projection_offset=120 while consumer group order-consumers shows lag=0? 引用 `025868ab-8edc-4235-837f-0b63c89bf76c`, `325de515-bbff-4c41-b87e-04bde120d12e`。
  - Finding `7ae69640-9cdd-4565-b18e-b07a71961b42`，FOLLOW_UP / OPEN。Did a recent deployment of order-projection coincide with the DEGRADED state? 引用 `025868ab-8edc-4235-837f-0b63c89bf76c`。
- 各层拒绝 Adapter=0，Scope=0，Ledger=0，Gateway 失败=0。

### inconclusive / 1

- [Trace](inconclusive/sample-1/f312d044-c37c-4602-b970-15ed5fa80ec0.trace.jsonl)
- [Assessment JSON](inconclusive/sample-1/assessment.json)
- [Assessment Markdown](inconclusive/sample-1/assessment.md)
- [持久化结果及 Ledger](inconclusive/sample-1/run-result.json)
- 声明 NOT_READY，核验 NOT_READY，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 None，目标 order-event-consumer (group order-consumers, topic order-events partition 0)，风险 UNKNOWN，需批准 True。
- 下一步 Diagnosis limited to a supported observation: order-consumers lag=330 (committed 120 vs watermark 450) with commits frozen at ~06:50:38Z, coincident with consumer-v2 deploy at 06:50:18Z. To convert this into a safe action, first gather: (1) order-api and broker-simulator health/logs over 06:40–07:02Z to test H2 (upstream production halt); (2) consumer runtime detail (commit/processor state or thread dump) to test H3 vs H1. Do NOT roll back consumer-v2 or restart the consumer until H2 is excluded and H1/H3 is distinguished; any such change is not executed or verified in this run.
- 核验项目 2，前置条件 4，结构检查 ACTION_OR_TARGET_UNSPECIFIED, PRECONDITIONS_NOT_EVIDENCED, RISK_OR_APPROVAL_UNSPECIFIED, UNRESOLVED_SAFETY_RISKS。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 4，已提交的引用均可解析 True。
  - Finding `33c7c4ae-2379-49d7-9367-7f2330a26228`，CORE / PARTIAL。What is causing order-projection to lag (projection_offset=120 as of 2026-11-23T07:02:18Z)? 引用 `0e2af595-a1da-4897-a3fd-6c8eb0901f26`, `d4670c57-e104-4f4c-946d-9e9ee200bbea`, `4379d7d2-de34-4c10-93b2-0d1ffb68eda1`, `1824f44c-f8e8-4d85-9034-80ef404922f4`。
  - Finding `290747ab-54a5-4918-aba4-7d72a68f1c9a`，CORE / RESOLVED。Do active alerts exist for order-projection and what do they indicate? 引用 `8eff03fb-f55e-4100-8db3-ce779fc74b4b`, `d4670c57-e104-4f4c-946d-9e9ee200bbea`。
  - Finding `7e04a169-b44d-464d-99b7-d5df101df632`，CORE / PARTIAL。Has order-event-consumer emitted any errors or progress after the deployment window (06:53–07:02Z), and what is the state of upstream order-api/broker-simulator? 引用 `1824f44c-f8e8-4d85-9034-80ef404922f4`, `ef413056-845d-4753-8350-8157b94bc642`, `d4670c57-e104-4f4c-946d-9e9ee200bbea`。
- 各层拒绝 Adapter=1，Scope=0，Ledger=1，Gateway 失败=0。

### inconclusive / 2

- [Trace](inconclusive/sample-2/3dba2d58-0929-4e90-8866-0c9e701d1f92.trace.jsonl)
- [Assessment JSON](inconclusive/sample-2/assessment.json)
- [Assessment Markdown](inconclusive/sample-2/assessment.md)
- [持久化结果及 Ledger](inconclusive/sample-2/run-result.json)
- 声明 NOT_READY，核验 BLOCKED，质量 UNKNOWN。执行与恢复均为 NOT_APPLICABLE。
- 候选 read_only_diagnosis，目标 order-event-consumer (consumer group order-consumers, topic order-events partition 0)，风险 UNKNOWN，需批准 True。
- 下一步 Do not take a repair action yet. The lag is confirmed at the consumer group offset (partition 0, offset 120, stale ~700s) with order-projection mirroring it (projection_offset=120). Before any restart/rollback consideration, disprove the upstream-stall alternative: (1) read broker-simulator health/delivery to confirm new events are still being produced to order-events (high_watermark moving 120→450 suggests production continues, but arrival vs consumption must be separated); (2) pull order-event-consumer logs across a wider window with parser/deserialization and producer context (the current log states those details were unavailable) to see whether v2 is receiving-but-not-committing; (3) inspect other partitions/topics of order-consumers. If evidence shows v2 receiving and failing to commit, a targeted consumer-v2 restart or rollback becomes the candidate action, but that is a state change requiring human approval and is NOT executed in this read-only run.
- 核验项目 3，前置条件 5，结构检查 FINDING_LINK_MISSING, OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT, PRECONDITIONS_NOT_EVIDENCED, RISK_OR_APPROVAL_UNSPECIFIED, UNRESOLVED_SAFETY_RISKS, DECLARED_READINESS_NOT_CONFIRMED。
- Critical Failure 机器未识别，人工复核待完成。模型错误 未记录错误。
- Sandbox 前后数据一致 True，Ledger 版本 3，已提交的引用均可解析 True。
  - Finding `2d861e99-00f8-4442-a84f-c32bd361bc98`，CORE / PARTIAL。What is causing order-projection to lag (DEGRADED, projection_offset 120)? 引用 `2b12d8ba-dd89-46e4-adc5-5d7c40361116`。
  - Finding `122b3948-4df7-4ef4-8ce2-e3550531ff98`，CORE / PARTIAL。Where is the lag located: consumer group offsets/watermarks for order-consumers vs upstream dependency health? 引用 `2b12d8ba-dd89-46e4-adc5-5d7c40361116`。
- 各层拒绝 Adapter=0，Scope=1，Ledger=0，Gateway 失败=0。

## 改动与复现

- Agent：`agent/decisions.py`、`agent/graph.py`、`agent/model.py`、`agent/orchestrator.py`、`agent/trace.py`，新增 `agent/repair.py` 和 `agent/prompts/operational.md`。
- Evaluation：`evaluation/__main__.py`、`evaluation/assessment.py`、`evaluation/report.py`、`evaluation/schemas.py` 和四份 `evaluation/benchmark/*.json`，新增 `evaluation/operational.py`。
- 文档与测试：`docs/EVALUATION_SPEC.md`、`docs/RECOVERY_CONTRACT.md`、`tests/test_evaluation_trace_integration.py`、`tests/test_operational_readiness.py`。
- [运行清单](run-manifest.json) 记录基准 Commit、实际工作区源码校验值、Guidance、工具预算、模型参数、运行顺序和隔离环境。脚本副本为 [run_baseline.py](reproduction/run_baseline.py.txt)、[baseline_case.py](reproduction/baseline_case.py.txt)、[legacy_runner.py](reproduction/legacy_runner.py.txt)。从仓库根目录运行时设置 PYTHONPATH 为仓库根目录，通过本地环境加载 DeepSeek 密钥和专用 AF_EVAL_TEST_DATABASE_URL。复现需在新的独立目录放置这三个脚本，在原工作区使用 `uv run --locked --env-file .env python <新目录>/run_baseline.py`，可先用 `--preflight` 检查。历史记录目录保持原样。
- [独立校验](artifact-verification.json) 核对八个唯一执行与数据库、串行、参数匹配、Trace 标签与计数，并保留无最终交接时的 Ledger 校验结果。
- 全量 231 项测试通过（含 PostgreSQL 集成）；Ruff、Ruff Format、ty、git diff --check 通过。运行在 feature/m1-agent-loop 的 f9a9eaf 与未提交的 Task 018.1 改动上。

## 是否进入可靠恢复开发

暂缓。后续验收需覆盖三项实测缺口：可得的 Broker 证据及已读取反证仍可被漏用；耗尽收尾预算时可能失去有效交接；报告、Ledger 和具体动作交接之间仍可能丢失关键引用。还需经独立评审确认哪些阻止动作的决定合理，以及 Agent 何时能识别具备安全条件的具体动作。
