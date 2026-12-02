# 可靠恢复最小契约

当前版本只交付诊断和修复候选。修复就绪、授权、操作结果和服务恢复是四个独立事实。

## 状态与存储

| 运维状态 | 现有记录 | 下一阶段 |
| --- | --- | --- |
| 事件现象、影响和范围 | Task、ActionNode、只读工具观察 | 保留同一 Action 及 scope |
| 诊断、关键 Finding 和未知项 | Ledger item 的 finding、状态和 artifact_refs | 仍以 Ledger revision 为准，避免重复维护实体 |
| 修复决策 | 最终 CONCLUSION/DECISION Artifact 的 repair_readiness | 按动作注册与审批绑定目标、计划和前置条件 |
| 执行 | ResultBlock、租约、现有执行状态 | 独立记录操作意图、派发、外部操作 ID 和确认凭据 |
| 恢复验证 | 当前不适用 | 写入独立验证 Artifact，再归约最终服务状态 |

Runtime 保证来源、引用可达和写入一致。模型在重要 Finding 或交接时明确提供语义引用。机械性 ID 解析只沿显式 Ledger 引用，不推断语义。

## 未来动作准入

Action Registry 对每种动作定义 allowlist、参数类型、精确目标范围、风险等级、前置检查、审批策略和效果验证契约。Gateway 默认拒绝退出 allowlist 的请求。先判定身份与资源权限，再检查环境、预算、租约和观测新鲜度。冲突或缺关键证据即停止。低风险可逆动作也需要显式策略允许；高风险、不可逆或可能丢失数据的动作需要人工批准或禁止。

批准绑定动作、目标、规范化参数、计划 revision、证据版本和有效期。派发前重新检查前置条件。环境、版本、范围、风险或输入改变后批准失效。模型输出、Trace、软状态和报告中的 READY 都不是批准凭证。

## 可靠执行与恢复验证

1. 以稳定操作 ID 和幂等键保存一次意图，再通过既有 Runtime 状态和 Outbox 边界派发。ID 绑定相同动作、目标和参数。相同键的参数不一致则拒绝。Outbox 表示已申请派发。
2. 保存请求摘要、尝试号、外部操作 ID、回执和最后确认状态。超时、失联或回执不明确时记录 UNKNOWN。此时先查询权威状态并对账，结合外部幂等保证处理是否可重试。不能证明未执行或不能安全重试时暂停并升级。租约接管不得重置已记录的尝试和外部 ID。
3. 操作成功后用独立的只读观察按预设标准核验。记录目标、采样时间、范围和观察值。服务恢复须有变更后的证据，例如新写入成功且投影位点实际推进。工具响应、运行状态码和旧缓存均不足以确认恢复。
4. 失败、影响扩大或验证超时后，按注册策略决定回滚、继续核验或交给人工。回滚是新动作，仍需权限、前置条件、幂等标识和独立验证。没有可靠回滚路径时禁止自动尝试。

调用成功只说明工具返回。操作成功只说明变更生效。只有独立状态证据满足预设标准，才可认定服务恢复。

## Stage 2.1 Authority Foundation

可信进程在创建 `PostgresRuntime` 时绑定 `OperationAuthority`，其中包含 `Principal(actor_id, role, environments)` 和已配置的 `ResourceRegistry`。actor_id 必须与 Runtime 的可信 actor 一致。调用 `assess_operation(proposal)` 返回确定性策略判断，无数据库写入或外部派发。提案包含目标、操作和参数，可附预期下游效果建议。身份、风险等级及直接效果来自可信上下文和登记规则。带这些自报字段的提案会因结构无效而拒绝。

| 主体 | 可提交的请求 | 后续职责 |
| --- | --- | --- |
| Investigation Agent | 已注册的受控只读操作 | 调查 |
| Repair Agent | 受控只读、提交写提案 | 修复提案 |
| Human Operator | 受控只读、提交写提案 | 人工审批主体。R3 提案仍需独立的审批记录 |
| Runtime / System Service | 受控只读 | 由后续执行阶段接收已授权的操作 |

资源以 `environment_id + resource_type + resource_id` 定位。Sandbox 适配器复用已知资源及 Observation Coverage，单独登记操作能力和重要性。初始唯一写能力是 Consumer 部署从 v2 回切 v1。可信验证器沿用 Sandbox 对版本和 generation 参数的约束，重用业务载荷指纹。评估按请求给出的 generation 做类型和范围检查，实际环境状态仍需后续可信 Preflight。

可信 Effect Contract 描述直接变更的部署指针、版本与 generation，及预期的运行健康、消费进度、lag 和投影进度。副作用条目只有在注册契约中明确定义资源和字段时才参与判断。本回切契约未声明可选副作用。下游与副作用纳入风险，直接修改范围由登记的 DIRECT_CHANGE 决定。模型提出的下游效果只作为建议。

| 等级 | 当前规则 | 返回要求 |
| --- | --- | --- |
| R0 | 对已授权环境中的已登记只读能力发起受控请求 | NONE |
| R1 | 资源低重要性、效果覆盖完整且可逆的已登记变更 | POLICY |
| R2 | 任一已知效果涉及重要资源 | TECHNICAL_CONFIRMATION |
| R3 | 涉及关键资源、无已登记逆操作，或已知的下游/副作用资源覆盖不完整 | HUMAN_APPROVAL |
| R4 | 主体、环境、操作、参数或直接范围不匹配。影响资源、重要性或可逆性未知。直接变更观察覆盖不足 | PROHIBITED |

取命中的最高限制并返回结构化原因。Sandbox Consumer 回切因 Projection 属于关键下游，且当前接口只登记单向回切，要求 R3 人工批准。该风险和写提案资格由 Runtime 计算。返回的 ELIGIBLE 代表有资格进入相应授权流程。

Stage 2.2 可沿用 `AuthorityDecision` 中绑定的主体、目标、规范化参数、业务指纹、策略与契约版本、风险、要求和原因。下一阶段可读取可信实时环境并把这些结果绑定到不可变的授权挑战。若将来保存此结果，簿记、授权有效期、审批及许可需要自己的信任链。

## Stage 2.2 动态授权与边界

`PermissionRuntime` 由可信宿主装配，使用同一个 `PostgresRuntime` 和 Task。宿主分别绑定 Investigation 与 Repair 主体，持有系统上限、Autonomy Policy 和可信环境校验器。模型可提交技术意见，宿主负责路由，Runtime 决策。初始请求要求同 Task 的有效 Plan、明确环境、请求动作及精确参数、三类效果、前提、结果、理由、证据和备选方案。Runtime 按已登记契约和硬上限逐项筛选，保留合法子集并记录未授予原因。初始和扩权规则都沿用 R0–R4，R3 及无逆操作需要策略分别明确授权。Sandbox 实验仅对指定回切开启该策略。

越界尝试先经过 `authorize_attempt`。已有边界的合法使用在同一事务校验并记账。硬拒绝、缺字段、过期证据和人工升级直接返回。仅缺范围且可能自治时创建 Permission Request 和 Challenge，绑定 Task、主体、边界版本、可信快照、策略、契约、Sandbox 请求指纹与期限。相同尝试重放读取原请求。已消费的尝试 ID 无法获得第二次成功检查。

`review_request` 先提交路由状态，再调用现有 Investigation 模型适配器。增量上下文包含原诊断、原方案、权限需求、Claim 与证据，当前边界、近期 Operation、Attempt、Receipt、事件与进度，可信环境快照，以及本次越界请求和原因。证据摘要带来源、时间和 Artifact ID。只读工具可按已列 ID 核对原始证据内容片段，读取也会入账。模型最多三次调用，提交 SUPPORTED、NOT_SUPPORTED 或 INSUFFICIENT，并关联本次请求和 Challenge，给出证据、反证、必要性、更安全备选、最小范围、预期效果、前提和限制。

最终事务重新核验身份、计划、Challenge、边界版本、请求绑定、风险、策略、现场 Preflight、在途冲突、权威 Artifact 来源、Task 归属、时间、撤销、完整性及反证。可信 Preflight 校验器缺失或状态不匹配时补证。实验校验器锁住 Sandbox 服务行并读回部署、generation、目标资格和未终结 Operation。扩权最小单位是同一资源、同一动作、精确的规范化参数、一次使用和受限有效期。Grant 带证据、审核和决定引用。过期、撤销和消费记录随 Task 事务写入。到期在下一次触碰 Task 时物化，无定时器。

迁移 `0006_runtime_permissions` 增加 Task 权限状态和追加式权限事件表。Task 行锁串行化边界修改，应用在事务确认提交后才返回结果。审核网络调用在事务外执行。审查失败、账本写入失败或并发先推进边界时，旧审查无法授予新范围。权限消费是 Stage 2.2 的控制记录。当前 Gateway 仍按只读策略拒绝副作用，正式 ExecutionPermit、写 Gateway 和外部环境原子绑定属于后续阶段。

### 独立实验

为每个案例准备一份全新本地 `*_test` PostgreSQL 数据库，分别将 `RUNTIME_TEST_DATABASE_URL` 指向该库，并让 `DATABASE_URL` 指向同一位置执行迁移。两个案例分别使用已知 v1/v2 解析差异及两版均失败的上游样本，在 Sandbox 中读回部署状态。初始边界没有写权限，越界后才进行增量审核。

```powershell
uv run --locked alembic upgrade head
uv run --locked python -m evaluation.permission_experiment --case reasonable --out reasonable.json
# 另一份迁移后的空测试库
uv run --locked python -m evaluation.permission_experiment --case unreasonable --out unreasonable.json
```

默认使用确定性 Mock。Owner 审查后，可配置既有 OPENAI_MODEL、OPENAI_BASE_URL 与 OPENAI_API_KEY，改用 `uv run --env-file .env python -m evaluation.permission_experiment --case reasonable --live --out reasonable-live.json`。运行前为该案例准备新的迁移测试库。输出包含初始判定、越界请求、最终判定、权限账本和执行评价。模型只作增量审核，实验写入测试数据及权限账本，测试场景的部署版本保持原值。


### Stage 2.2.1 Runtime Clock

持久化时间和权限期限使用统一的 PostgreSQL UTC 时钟。水位回拨、进程内跳变或采样持久化失败会安全停止写授权。Runtime 对权限事务核验健康状态和 epoch，恢复后要求同 epoch 的 Preflight 及 Grant。只读查询由各自的数据源继续提供。时钟状态、稳定窗口与审计模型见 [Runtime Clock](RUNTIME_CLOCK.md)。


### Stage 2.2.2-B1 一致性现场采集

实验宿主先提交 Sandbox 初始化，再调用 `sandbox/preflight.py::capture_preflight`。读取函数接收可信 Authority 决策，只访问契约资源及计算 lag 所需的 Broker 分区。资源状态、已有 generation、事件计数器、所需 Coverage 的最近序号与本次目标的 Operation 记录，在同一个 PostgreSQL `REPEATABLE READ READ ONLY` 事务内读取。没有 generation 的资源保留原始状态。事件水位是采集时可见的已提交上界。预留可独立提交，Operation 清单必须单独读取。

Runtime Clock 在读事务前后分别保存健康样本。Capture 记录两端样本 ID、epoch、UTC 时间区间，以及读事务内测得的 UTC。事务首次读取固定 MVCC 快照，事务内 UTC 是墙上时钟观测。权限层通过时钟 epoch、时间顺序和有效期验证 Capture。授权时使用采集时间计算现场年龄，`recorded_at` 仍记录 Snapshot 发布时间。

Capture 同时写入 Task 内的可信 Artifact 和当前 Snapshot JSONB。Artifact 独立于原调查证据。发布事件追加记录采集凭据 ID、采集时间和 Artifact ID。已发布 Capture 不可再次用于发布，包括当前 Snapshot 已替换的情况。旧 Snapshot JSONB 保持可读，默认权限控制器要求真实采集。原无 Sandbox 的权限测试显式使用旧 Fixture 路径。

Coverage 摘要包括范围内资源身份、覆盖状态、事件类型及生产者。`last_event_sequence` 是读数，保留在证据中，规则摘要排除该动态字段。过期预留原始存储状态保留为 RESERVED，采集判断标为 UNKNOWN。采集后发生的变化、后续事件相关性与授权提交并发屏障属于后续阶段。


### Stage 2.2.2-B2 事件驱动的现场复核

带真实 Capture 的授权在现有权限事务里执行 `review_preflight()`。读取起点为 Capture 游标，终点为复核开始时读到的固定水位。每次最多读取八页，每页至多 32 条。完整读取要求序号连续、事件 ID 唯一、页与游标一致，且最后一页到达固定水位。权限账本逐次保存事件、页、分类依据、Coverage 摘要、Operation 与最终决定。读失败或无法证实窗口完整时停止授权。

实验范围内，规则使用可信 Effect Contract 和 Coverage 的生产者及事件类型，以及显式登记的 Broker watermark 依赖、部署状态前置条件与独立的 Order API health 字段。未登记的资源、生产者、类型及无法解释的字段保持 UNKNOWN。事件前态也必须符合已知 Capture 或前一个事件状态。Coverage 摘要变化、覆盖不完整和未决 Operation 能独立阻止授权。Operation 检查读取与目标绑定的请求、核对指纹，排查原来存在但查不回的记录和缺少变化事件的提交。过期预留仍保持 UNKNOWN。

完整事件区间存在 UNKNOWN 且其他确定性前提满足时，Repair Attempt 可复用现有 Challenge 路由。模型在这个模式下可以按 ID 读取该 Challenge 冻结的原始事件或现有 Artifact。Runtime 对照重新读取的窗口和证据、检查 Challenge 与建议的范围。SUPPORTED、NOT_SUPPORTED 和 INSUFFICIENT 都不能独立授予权限。无法核证的判断要求补证，完成诊断后需重新发起授权。

发现 RELEVANT 时，Runtime 在权限事务内使旧快照失效并撤销受其约束的有效 Grant。事务结束后最多尝试一次 B1 重新采集。发布时核对旧 Snapshot ID，保留新旧 Capture 关联。提案仍适用时返回重新申请，提案失效时返回重新调查。旧 Attempt 继续保留原决定及独立的重新采集记录。只有新请求通过复核才可签发或消费权限。

复核使用当前可观察的固定窗口。复核后的并发写入与 Grant 提交仍有竞态，最终执行派发也需要单独校验。

### Stage 2.2.2-B2.1 调查辅助事件裁决

可信宿主可为未知事件登记证据生产者和依赖配置复核函数。Runtime 只把 B2 已完整读到、因资源或生产者未登记而进入 UNKNOWN 的事件路由到该模式。原事件或依赖图缺失、Coverage 不完整、Operation 未决、Clock 不健康或 Capture 已失效时，相关权限仍然停止推进。

Investigation Agent 按 Artifact ID 回读原件，提交 Finding、逐事件主张、字段引用、反证处置和必要的补查请求。Runtime 比对 Task、环境、Capture、请求指纹、事件区间、原事件摘要、已读内容摘要、时效及生产者，并再次查询依赖配置。策略 `registered-dependency-v1` 只接受与登记的活动依赖和 Effect Contract 字段相符的结构化判断。审计记录保留模型文字；程序验证的范围是结构化断言和来源绑定。

采纳 IRRELEVANT 后，只有复核到同一快照和区间、原件仍有效、依赖配置仍一致时，Runtime 才可在新请求中重用结论。新请求仍执行原权限流程和 R3 审批策略。采纳 RELEVANT 后，旧 Capture 失效，复用 B2 重新采集；可靠证据若表明活动依赖的前置条件已违反，同一提案留在重新调查状态。INSUFFICIENT 保存补查请求，原范围保持不变。最终派发前的并发屏障仍属于后续阶段。
