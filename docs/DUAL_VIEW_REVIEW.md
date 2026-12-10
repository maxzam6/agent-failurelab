# M2.2 双视角审查实验

**建议保留默认关闭。** 在固定历史提案上，Reviewer 找到了被报告忽略的 v1 解析错误。真实交互中，一次形成了比同场景基线更完整的交付，另一次在读到关键日志之前升级交接。两次 Active 的整套系统耗时和 Token 都增加。

## Primary 回归与架构

起点是 feature/m1-agent-loop 的 7dbff68 加工作区中的 M2.1。实验目录的 primary-before.json 保存实施前的 Prompt、Guidance、模型与上下文构建器、Graph、Orchestrator、Runtime 和 Gateway 源码哈希。Primary 从任务目标与 ActionNode 启动，读取 Ledger、Artifact 和缓存，继续使用原有调查 Prompt、Operational Guidance、权限过滤后的工具目录以及 Gateway。关闭 Reviewer 时使用原 DecisionEnvelope 和 ClosingEnvelope。开启时，终止提案可附最多四条带类型、引用和不确定性的 Claim，以及处置、范围、缓解和对证据的说明。下一轮通过新增 reviewer_feedback 或原反馈通道获得意见。

回归测试比较了既有状态投影、一个历史收尾上下文、两份指南和两个工具提案 Schema 的摘要。增加反馈后原投影逐字段一致。42 项索引测试保留全部 ID。全量 **249 项**通过，含 PostgreSQL 集成与 Alembic 检查。Ruff、格式、ty 和 git diff --check 均通过。

M2.1 将最近 24 个索引项和 10 个动作交给 Reviewer。V2 从当前计划的节点及依赖、节点所属 Artifact、当前 Ledger、提案和 Trace 构建临时关系视图。历史回放只读取直到选定 decision_validation 的前缀，合并先前仍可取得的日志行。当前 ActionNode 的 Ledger 链接与 Primary 在 Claim 上声明的支持关系分别标来源。Reviewer 对矛盾、遗漏和语义支持的判断保持为审查意见。真实计划查询不再设 25 节点和 50 条边的截断限制。

所有取得的 Artifact 保留索引。详情先看含错误信号的记录，再考虑提案引用和 Finding 引用；详情最多 11,500 字符，每项最多 1,800 字符。清单给出缺明细原因、截断、覆盖、指南摘要与粗估 Token。时间线区分提案、校验、Gateway、缓存、重试、观察持久化、Ledger 提交和审查。程序能够取得的服务依赖来自真实观察。历史记录缺乏其他节点或语义映射时只能给部分视图。当前版本对跨节点 Finding 仍仅直接加载当前 Ledger，详情排序也无法保证识别每一种反证。完整时间线依赖 Trace 开启。

REVIEWER_ENABLED 默认为关闭。启用时单独设置 REVIEWER_MODEL，可配置 REVIEWER_PROVIDER、端点和密钥。默认输出上限 2,200 Token、超时 40 秒，仍受当前执行剩余时间约束。REVIEWER_MAX_CALLS 默认 0 表示没有额外固定上限，正数打开紧急熔断。保留结束、重复、停滞和修正复审触发条件。每次被驳回的提案可修正一次，复审仍无法通过则安全交接。已经完成的 review_event_id 复用结果；Runtime 使用同一 Execution 的 DECISION Artifact 保存校验后的约束和判决。供应方请求与数据库不是原子事务，中途进程崩溃的网络调用无法保证供应方恰好执行一次。

## 四个 Shadow 样本

两版均使用真实 deepseek-flash，输入相同历史提案。旧版 700 Token / 12 秒，新版 2,200 Token / 40 秒。这是整套配置对照，无法单独归因于上下文布局。下表索引数包括历史已建的非观察 Artifact。评测标签为本次依据 Trace 的暂定判读，独立人工签核仍待完成。

| 场景、提案序号 | 旧版 | 最终 V2 | 新旧索引数 | V2 总 Token |
| --- | --- | --- | --- | ---: |
| upstream_event，143 | 输出长度耗尽，升级 | REVISE，准确定位同位点 v1/v2 均有解析错误，反驳报告“没有 ERROR 行”的表述 | 8 → 16 | 16,127 |
| projection_writer，140 | REVISE，指出重复查询 | REVISE，区分实际派发和缓存命中；仍错误地预判下一次必耗费派发预算，并偏早建议收束 | 7 → 14 | 12,369 |
| inconclusive，167 | APPROVE | APPROVE，接受带未知项的有限诊断和 NOT_READY | 8 → 16 | 15,864 |
| version_regression，172 | 输出长度耗尽，升级 | APPROVE，接受解析器差异证据，同时指出空日志不足以证明生产端没有变更 | 8 → 16 | 16,626 |

在有明确标注的关键遗漏和矛盾上分别检出 1/1，两项来自同一提案；错误批准 0/2，错误驳回 0/2。处置判断暂定正确 2/3，其中投影场景仍有可用的区分性检查；已判读的未就绪判断正确 3/3。没有真实 READY 正例。

## Active 配对

两个场景各有一份独立 Primary-only 对照。复用 Round 2 种子、隔离数据库、模型和 Primary 预算。研发期间首轮两个 Active 均因 Reviewer 引用无效 ID 而提前升级，原件保存在实验根目录。完善协议提示和约束持久化后，另存最终四例 Shadow 和两个 Active；复用相同 Primary-only 对照，不将早期失败混作成功。以下为最终结果。

| 场景 / 配置 | 执行 | 关键证据 | Primary / Reviewer 请求 | Primary / Reviewer Token | 总 Token | 派发 / 命中 | 总秒数 |
| --- | --- | ---: | --- | --- | ---: | --- | ---: |
| upstream_event / Primary | COMPLETE | 1/2 | 10 / 0 | 56,996 / 0 | 56,996 | 8 / 0 | 21.52 |
| upstream_event / Active | REVIEW_ESCALATED | 0/2 | 11 / 5 | 77,109 / 53,224 | 130,333 | 5 / 2 | 51.30 |
| projection_writer / Primary | CLOSING_BUDGET_EXHAUSTED | 1/2 | 17 / 0 | 107,968 / 0 | 107,968 | 8 / 1 | 43.52 |
| projection_writer / Active | COMPLETE | 2/2 | 15 / 3 | 117,015 / 31,342 | 148,357 | 5 / 0 | 65.12 |

上游 Active 在消费指标上连续获得批准。第 10 轮被要求改变查询范围，第 11 轮 Primary 提出了分区 1 的新查询，复审 evidence_omissions 的 status 不符合枚举，Runtime 安全交接。Primary 没有取得 Broker 检查或 v1 反证。系统多用 73,337 Token 和 29.78 秒，少派发 3 次。Shadow 能发现已取得的反证，真实运行却没有把调查引向该证据。

投影 Active 把重复健康查询改为部署历史检查，随后获得消费已追平和写入失败两份证据，并将二者关联到最终 Ledger。报告的三个关键 Claim 均有可解析且与其限定语相符的证据。交付为 DIAGNOSIS_ONLY / NOT_READY / NOT_STARTED。该例比基线少派发 3 次，多用 40,389 Token 和 21.60 秒。所有运行前后 Sandbox 数据一致。

两个场景的重复派发率均由 1/8 降至 0/5，按相同工具及规范化参数计算。实际硬拦截均为 0。投影终止时三条 MUST_CONSIDER_EVIDENCE 得到满足。NO_REPEAT_WITHOUT_NEW_EVIDENCE 允许有刷新目的的检查，并让时效性健康及指标查询沿用已有新鲜度机制。测试验证相同静态查询会被拦截，改变范围或新增证据可解除。真实样本只显示反馈改变了后续提案，无法识别硬约束独立收益。有效修正并经复审执行 1 例；另 1 例改变提案但在复审时失败。货币成本保持 COST_UNCONFIGURED。

## 交付位置

- Agent：agent/decisions.py、agent/model.py、agent/model_context.py、agent/graph.py、agent/orchestrator.py、agent/trace.py、agent/reviewer.py、agent/review_context.py、agent/review_constraints.py。计划图读取位于 runtime/service.py。
- 评测与测试：evaluation/reviewer_shadow.py、evaluation/dual_view_metrics.py、tests/test_dual_view.py、tests/fixtures/primary-context-m22.json，另复用 M2.1 的评测及集成测试。
- 本地实验目录为 `.agent-traces/m22-2fea0448b28d4c7f8910c2115310b9d0/`。旧版与首轮结果在根目录，最终版在 `final/`。每个 Active 和对照样本均含 Trace、result.json 和 assessment.json。final/paired-metrics.json 给出分子/分母、缓存、模型延迟及资源指标，final/assessment-labels.json 记录判读范围。使用 `python -m evaluation.dual_view_metrics <final目录>` 重算。
