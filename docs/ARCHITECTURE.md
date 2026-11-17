# Agent FailureLab 架构 v0.1

**Autonomous Investigation & Recovery Agent**

本文记录 v0.1 的项目定位和已确定的架构边界。M0 已具备 FastAPI 健康检查和 Docker Compose 中的 PostgreSQL 17。`agent`、`gateway` 保留脚手架；`runtime` 已实现 PostgreSQL 八表、迁移、Repository、OCC、幂等、租约与执行事务；`fault_injector`、`evaluation` 仍是预留包。旧 Migration 已归档；正式 Alembic 迁移使用独立版本文件，不加载历史草案。LangGraph 依赖已加入，M1 的 LLM、工具调用和 Checkpoint 编排恢复尚未实现，数据库层已可独立验证。

## 1. 项目目标与范围

构建能够自主调查执行故障并在安全约束下恢复任务的 AI Agent。当有副作用的工具调用因超时、响应丢失或进程崩溃而结果不明时，Agent 根据已有证据发现信息缺口、提出假设、选择下一步工具、调整计划并提出恢复方案。证据不足时保留 `UNKNOWN`，安全停止或升级。

Agent 是核心交付物。Runtime 是可复用的内部基础设施，提供持久化、执行记录、权限及恢复保障。Trading Sandbox 是第一个业务适配器，提供模拟订单操作和按操作标识查询的权威提交凭据。接入其他领域时，恢复范围取决于对应外部系统的证据与操作契约。见 [Sandbox 接口契约](SANDBOX_CONTRACT.md)和[故障模型](FAILURE_MODEL.md)。

v0.1 将 Agent、Runtime 和 Gateway 放在同一 Python 应用进程内，保留与 Trading Sandbox 的 HTTP 边界以模拟独立进程崩溃和响应丢失。Runtime 对 Agent 提供计划、Ledger 与结果读写能力。故障注入和自动化验收可通过现有 `fault_injector` 和 `evaluation` 包运行。Runtime 和 Sandbox 可共用一个 PostgreSQL 17 实例，各自管理数据库权限和事务。

```mermaid
flowchart LR
    U["任务发起方或人工处理者"] --> A
    subgraph App["Agent 应用"]
        A["LangGraph Agent · LLM Agent Loop"] -->|"选用"| S["Skills"]
        C["Agent State · 当次工作上下文"] -->|"提供当前上下文"| A
        C <-->|"保存与恢复编排进度"| K["LangGraph Checkpoint"]
        A -->|"读计划与 Ledger，提交更新和 Artifact"| R["Runtime · 状态与执行保障"]
        R -->|"提供所需计划、结果与历史"| C
        R --> P1["Plan Graph · 版本化 DAG"]
        R --> L["ActionNode Ledger · 当前工作表与 Revision"]
        R --> P2["Result Store · Result Block / Artifact"]
        A -->|"Tool Calling"| G["Gateway · 统一工具入口"]
        G -->|"策略校验与工具记录"| R
        R -->|"同事务登记 Operation 与消息"| O["Outbox"]
        O -->|"领取与接管"| D["Dispatcher"]
    end
    D -->|"HTTP 写操作"| T["Trading Sandbox"]
    G -->|"HTTP 权威查询"| T
    P1 --> P["PostgreSQL 17"]
    P2 --> P
    L --> P
    R -->|"Operation、Outbox 与审计"| P
    T -->|"订单与终态凭据"| P
    F["Fault Injector"] -.->|"注入故障"| G
    F -.-> T
    F -->|"独立测试真值"| Q["自动化验收"]
```

## 2. 组件职责与访问边界

| 组件 | 职责与权限边界 |
| --- | --- |
| Agent | 通过 LLM Agent Loop 理解任务和故障，分析证据、提出与修正假设，动态选用 Tool 和 Skill，调整调查计划并决定提出继续、恢复或升级。 |
| Runtime | 管理 ActionNode 生命周期，初始化并持久化唯一 Ledger、校验 Revision，创建 Execution / ResultBlock 并持久化 Artifact 和行动快照。维护状态迁移、版本、Checkpoint 协调、权限与预算、Operation、Attempt、Outbox、恢复状态和审计。 |
| Gateway | 统一注册和路由工具，校验参数与授权，管理凭据，通过 Runtime 的 Operation / Outbox 执行幂等登记与可靠派发，并捕获工具返回和执行事件。 |
| Trading Sandbox | 模拟外部订单系统，提供业务操作、权威状态查询、幂等和业务事务。以可核验的终态凭据确认实际业务结果。 |
| Fault Injector | 制造可复现的故障并记录实际故障时点与结果。隐藏真值供自动化验收读取，Agent 通过正常工具取证。 |

Agent 决定调查方向、Ledger 内容与拟采取的动作。Runtime 校验并记录实际调用、结果和状态迁移。Agent 通过 Runtime 读取计划和结果、提交调查产物，经 Gateway 调用外部工具。Runtime 和 Sandbox 分别持有各自的数据库访问权限。Skill 提供可复用的调查方法，Tool 提供可调用的具体能力。详见 [ADR-0003](adr/0003-agent-skill-runtime-boundaries.md)。

## 3. 执行状态图

### Plan Graph 和线性 Result Store

Plan Graph 表示整个 Task 的执行计划。每个 Plan Version 是独立的有向无环图（DAG）快照。Agent 根据执行结果提出计划调整，Runtime 核验并发布新版本。ActionNode 以 `action_node_id` 标识并关联 `plan_version_id`，Task 归属通过版本推导，保存计划定义、`required_state`、`preconditions` 和 `declared_effects`。依赖边在同一计划版本内连接前置节点和后继节点。

Result Store 线性保存 Result。每条 Result 以 `execution_id` 为主键、`action_node_id` 为外键，以行动内唯一 execution_no 区分轮次，不保存 task_id 或额外 result_block_id。Result 是 ResultBlock 的简称，表示一次节点执行及其 Artifact 集合，不另建两层实体。一次执行对应一个 ResultBlock，一个节点可以有多个 ResultBlock。行动定义留在 ActionNode，执行状态、输入输出、时间和 `observed_effects` 等完整记录归入 ResultBlock；ActionNode 另保存已验收执行记录生成的当前状态快照。通过节点关联查询全部结果或最近一次执行，通过 `execution_id` 和引用追溯证据与推断。详见 [Schema 设计](SCHEMA_DESIGN.md)。

### ActionNode 与当前状态快照

ActionNode 的定义字段包括 `action_node_id`、`action_type`、`goal` / `description`、`required_state`、`preconditions`、`declared_effects` 和 `dependencies`，并带任务与版本归属。查询字段包括 `current_status_snapshot`、`latest_execution_id`、`snapshot_updated_at` 和 `status_summary`。

快照是从已验收执行记录生成的物化视图，可从历史 ResultBlock 重建，不是独立权威数据。尚无执行时行动为 READY，来源执行与更新时间可为空；不能误读为已执行。`latest_execution_id` 标记快照来源，相关 ResultBlock 必须属于同一行动及版本。这里“最新”指被验收并允许更新投影的执行，不按响应到达时间排序。迟到结果保留历史，不能无条件覆盖更新的快照。Runtime 已在锁定行动和校验写入令牌的结束事务内保存记录并更新快照，重建按 execution_no 取最新轮次。详细约束见 Schema Design。

```mermaid
flowchart LR
    P["PlanGraph · 每个 PlanVersion 一个 DAG"] --> N["ActionNode · 行动定义与依赖"]
    N -->|"唯一；跨轮次复用"| L["ActionLedger · 当前快照与 revision"]
    L -->|"追加"| V["LedgerRevision · Diff / 修改者 / 引用"]
    L -->|"最新工作表"| C
    N -->|"一次执行一个 execution_id"| R["ResultBlock · 每轮一个块"]
    R --> A["Artifacts · 来源、时间、引用"]
    R -->|"验收后物化，可重建"| S["ActionNode 当前状态快照"]
    S -->|"按需装载"| C["Agent State"]
    R -->|"必要历史与引用"| C
```

### ActionNode Ledger 与生命周期

ActionNode 是有目标和范围的行动单元，可反复调查、调用多个工具；不是工具调用或 Operation Attempt。一个 Task 有多个 PlanVersion，每版为 DAG，依赖允许串行和并行。重规划由 Agent 提议、Runtime 校验并发布。

每个 ActionNode 有且只有一个逻辑 ActionLedger，创建行动时一并初始化（revision=0），Ledger 直接以 action_node_id 为主键和外键，不另建 ledger_id。后续执行、重试、主动暂停与崩溃恢复复用同一账本。每版的 ActionNode ID 独立，新 ActionNode 初始化自己的 Ledger，不跨版本共享；跨版本引用历史时保留原归属，不擅自复制为新的业务意图。

Ledger 是当前完整调查工作表，包含稳定 item_id 的问题、状态、当前发现和 Artifact 引用。Agent 决定内容与下一步调查，Runtime 负责身份、权限、结构、引用和持久化。没有证据的待调查项可暂时无引用，形成调查结果时应尽可能关联 Artifact；没有引用的判断不能当作已证实事实。ResultBlock 保存每轮执行及追加 Artifact，Ledger 保存跨轮次当前工作状态，两者通过执行与 Artifact 引用联系。

每次更新必须提交 expected_revision 和全局唯一 update_id。Runtime 在同一事务内核对当前版本、保存完整快照、递增 revision 并追加 LedgerRevision（Diff、修改者、证据引用和时间）。版本不符拒绝整次写入；Agent 重读最新 Ledger 和必要 Diff 后决定如何合并，再提交新版本。Runtime 不做语义合并，历史不无痕覆盖。Runtime 根据 item_id 计算结构 Diff，并保存请求内容与原成功快照。相同 update_id 相同内容返回原成功结果，不同内容拒绝；响应丢失后可安全确认原更新，不重复应用 Diff。

同一 ActionNode 同时只能有一个有效写入执行者，行动初始化校验创建权限，开始或接管执行时取得唯一写入权，执行中的写入须核验其归属；OCC 只保护 Ledger 更新，不能替代执行者互斥。不同 ActionNode 可并行。Task 009 已实现 active_execution_id、writer_token、lease_expires_at 与递增 lease_generation。使用数据库时间判断租约；接管复用 execution_id 并换令牌，旧执行者恢复也不能写入。暂缓 Conflict Graph、自动读写集分析、通用资源锁、自动语义合并及分布式调度。

### 行动状态与执行状态

ActionStatus 独立表示行动当前投影：READY、RUNNING、PAUSED、SUCCEEDED、FAILED、UNKNOWN、BLOCKED。ExecutionStatus 表示单轮结果：RUNNING、SUCCEEDED、FAILED、UNKNOWN。结束原因 end_reason 使用 YIELDED / COMPLETED，主动让出投影为 PAUSED，恢复创建新轮次。`accept_result()` 委托给 `finish_execution()`。在有效租约下，它记录调用方提供的执行结果、更新行动快照并释放写入权。证据充分性、Agent 判断正确性及外部业务目标是否达成，仍需后续语义验收。数据库事务成功只表示结果已落账。

结束的 ResultBlock 不可覆盖；更正判断通过后续执行与追加 Artifact 保留历史。快照取最新 execution_no 对应的记录，可重建；旧令牌与旧轮次不能覆盖较新结果。M1 尚不实现通用依赖失效传播。

### 证据有效性

证据有效性附在**某个证据对特定主张的评估**上，包含适用对象、时间范围、规则版本与理由。同一节点可引用多项评估。仅执行可重现的本地计算等节点可以只持有执行状态和输出。无证据要求时，省略有效性字段。要求证据的依赖必须通过验收才可使用，评估缺失也不能放行。

| 有效性 | 含义 |
| --- | --- |
| `VALID` | 证据在指定使用条件和时间内支持该主张。 |
| `STALE` | 原观察仍可用于描述当时的情况，当前用途的时效条件已不满足。 |
| `REVOKED` | 来源更正或核验发现该证据在该用途上已被撤销，例如发现回执关联了另一订单。原始记录与撤销依据均保留。 |
| `CONFLICTED` | 针对同一对象、时间与主张，存在尚未解决的证据冲突。待核验后追加新的评估。 |

- **成功后过期。** 09:00 的数据库探测节点成功记录“09:00 可连接”。09:05 使用它判断“现在可连接”时，按时效规则可能已是 `SUCCEEDED` 加当前用途 `STALE`。调度一次新探测即可恢复当前判断。
- **历史事实与当前观察。** 取消订单的提交凭据支持“操作 X 曾提交”。订单后来发生其他变更时，该历史主张仍可用。判断“订单现在是否可操作”须查询当前状态。回执和当前查询各自关联其主张。
- **撤销后如何保留成功。** 成功事件永久记录当时的验收结果。回执被撤销后，独立且充分的提交证据可继续支持当前 `SUCCEEDED`。如果唯一成功依据失效，追加更正，将节点和操作的当前结果恢复为 `UNKNOWN`，直到有新的权威证据。只有明确失败的证据才支持 `FAILED`。更正不触发自动重发。
- **派发前复核。** MVP 按场景规则检查所用证据和直接前置条件。条件不足时阻塞待执行步骤，对受影响的已派发操作按需对账。沿 DAG 自动定位并传播多级失效属于后续能力。

### ActionNode、Result、Operation 与 Attempt

| 对象 | 生命周期与标识 |
| --- | --- |
| ActionNode | 任务步骤。一次行动执行可涉及多个工具调用和 Operation Attempt；每项写业务意图以任务范围内稳定的 `intent_key` 复用已登记 Operation。只读调查可引用所查询的操作。 |
| Result | 以 `execution_id` 区分一次节点执行，记录上述执行状态及该轮产物。一次执行可包含多个工具调用。 |
| Operation | 一次具体的业务意图。登记后为 `REGISTERED`，派发许可释放或核实 Sandbox 已接纳后为 `IN_FLIGHT`。结果缺失时进入 `UNKNOWN`。匹配的权威凭据支持 `COMMITTED` 或 `DEFINITELY_NOT_EXECUTED`。证据冲突时冻结受影响的写入，无法维持原判定时更正为 `UNKNOWN` 并保留此前事件。 |
| Attempt | 一次具体的派发，每个外部 Operation 派发必须有独立 `attempt_id`，带派发时间、该次请求的响应超时、执行者及传输观察。发送前登记为 `PREPARED`，释放派发许可时进入 `DISPATCHING`。响应落账后为 `RESPONSE_RECEIVED`，超时或恢复时缺少持久响应则为 `UNOBSERVED`，记录具体原因。只有明确撤回未释放的派发许可或有等价证明时，才可标记 `NOT_SENT`。迟到响应作为新证据追加。 |

一次节点执行可产生多个 `attempt_id`，同一 Operation 也可以有多次派发尝试。Attempt 通过执行事件关联相应的 `execution_id` 和适用的 `operation_id`。Dispatcher 在发送前以 Outbox 租约和条件更新核验派发许可。`DISPATCHING` 包含已授权、尚未确定是否实际发送的崩溃窗口，恢复时按可能已发送处理。只读工具调用以 TOOL_INVOCATION Artifact 及所属 execution_id 追踪，不借用 Operation attempt_id。

**取消订单示例。** 节点 `cancel-42` 的执行 `exec-1` 对应一条 Result，相关业务意图是 `op-42`。Gateway 捕获派发尝试 `a1` 的超时，Runtime 向该 Result 追加 Observation。此时 Attempt 为 `UNOBSERVED`，Operation 与执行结果保留 `UNKNOWN`。后续核验到匹配的权威提交凭据时，Runtime 补记证据并将 Operation 收敛为 `COMMITTED`，将核验结论作为后续执行与 Artifact 保存；不覆盖已结束的 ResultBlock。确需且允许在同一轮内重发时，新请求使用 `attempt_id=a2`，沿用 `execution_id=exec-1` 以及原操作标识、幂等键、指纹和接纳截止时间。若开启新一轮执行，则使用新的 `execution_id`，继续复用同一业务意图。

### 版本与增量恢复

- **计划版本**标识任务的一份 DAG 快照。新版本保存本版节点和边。Runtime 在完整候选图上拓扑校验，再以 Task 行锁协调 ACTIVE 版本原子发布。Task 不保存 current_plan_version_id，ACTIVE 版本通过部分唯一约束查询。DRAFT 可以新增或删除依赖，发布后 ACTIVE 和 SUPERSEDED 的定义不可修改。有效的旧结果经重新验收后可按引用复用，保留原执行的归属和产物。
- **重规划**为同一业务意图保留 `intent_key`，复用已经登记的 Operation 和 Outbox。仍未知的旧写操作继续对账。编排层可以循环选择下一步，每个已发布计划仍通过 DAG 校验。

参见 [ADR-0001](adr/0001-evidence-aware-state-graph.md)。

## 4. Result Store 与 Artifact

Runtime 通过 Result Store 保存执行结果和追加 Artifact，同时维护每个行动的当前 Ledger 与 Revision 历史。每个 ResultBlock 按执行归集多个 Artifact。Result 与 ResultBlock 在本文表示同一次执行记录，不另建一层实体。执行状态、输入输出、时间与 observed_effects 归入块的执行元数据；Artifact 类型固定为下表八种。Artifact 保留类型、产生者或来源、时间、关联执行及相关证据引用。Artifact 已独立结构化存储，content 与 references 使用 JSONB；字段与约束见 Schema Design。

### 记录类型与来源

| 记录 | 产生者 | 取消订单响应丢失示例 |
| --- | --- | --- |
| `TOOL_INVOCATION` | Gateway / Runtime。 | 保存工具名、参数引用、关联执行及适用的 Operation / Attempt 引用。 |
| `DECISION` | Agent 提议，Runtime 校验。 | 保存下一步行动选择、依据与停止或升级建议。 |
| `OBSERVATION` | Tool Adapter / Runtime 产生或捕获工具原始返回，Runtime 自动记录。 | Gateway 等待响应超时。随后的 Sandbox 查询返回 `COMMITTED` 和提交凭据。 |
| `EVIDENCE` | Tool Adapter 或 Runtime 为观察附加来源、时间和对象等元数据，形成可引用记录。 | 超时记录支持“截止前未收到响应”。匹配操作 ID 和参数指纹的 Sandbox 凭据支持“订单取消已提交”。 |
| `HYPOTHESIS` | Agent 提出可验证的解释。 | 请求可能已提交，响应在返回途中丢失。 |
| `INFERENCE` | Agent 根据证据及其限制推理，附引用和不确定性。 | 权威凭据证实提交，超时说明调用方未及时收到响应，现有信息仍无法定位响应丢失的具体环节。 |
| `CONCLUSION` | Agent 提议假设验证结果和最终结论，Runtime 校验结构、权限和引用后记录。 | 匹配的凭据支持原取消操作已提交，Agent 建议复用结果并恢复后继节点。响应丢失原因继续保留未判定。 |
| `OTHER` | 由对应步骤产生，Runtime 记录来源和引用。 | 保存本轮调查摘要或其他可供后续步骤使用的输出。 |

Runtime 将假设、推断与结论建议标记为 Agent 生成的判断，并与工具原始观察和外部证据区分。Agent 可以记录使用的 Tool 或 Skill 版本、证据、剩余信息缺口及下一步建议。外部操作的终态由 Runtime 依据 Sandbox 或相应外部系统的权威记录核验。

证据记录只追加，包含 `evidence_id`、来源系统和查询路径、操作者或工具版本、关联的任务及操作标识、源事件时间、观察时间、入库时间、查询的对象及范围、原始数据引用或最小化载荷和可选的完整性摘要。时间信息尽量包含源端版本或读取位置，以区分采集延迟和数据落后。

### 读取、追加与修订

- Agent 通过 Runtime 查阅相关 Result、未解决事项及允许访问的证据，并向相关执行提交新的假设、推断、结论或复核请求。
- Runtime 从受信调用上下文取得提交者身份，校验格式、权限、Task 和执行归属、证据及修订引用，再追加记录、来源身份和时间戳。
- 调查判断有变化时，追加 Artifact 并指向被修订的记录，说明修订原因和依据。读取当前判断时保留原始观察、证据和历次判断的追溯路径。

### 有效性评估

Runtime 按时间、版本、撤销事件与明确规则执行确定性校验，维护来源、时间、版本、引用、评估依据和状态变化。Agent 可提出语义上的失效或冲突线索，附上理由和证据请求复核。Runtime 追加记录请求和处理结果，证据状态变更依赖规则和可核验证据。无法消解的权威冲突保留双方并升级。Sandbox 查无记录时保留 `UNKNOWN`，确定未执行依赖可核验的封闭终态。

### Skill 注册

每份 Skill 定义包含名称和版本、目的、适用条件、必要输入、可用工具、执行步骤、输出 schema、权限要求及完成标准。下表给出建议的最小版本。

| Skill | 目的、适用条件与输入 | 工具、权限与执行说明 | 预期输出及完成标准 |
| --- | --- | --- | --- |
| Log Investigation | 定位调用经过哪些环节。输入关联 ID、服务和时间窗。 | 只读日志工具。按 ID 和时间窗检索，记录来源及覆盖范围。 | 日志引用、事件时间线和缺口。找到相关事件或记录检索边界。 |
| Database Diagnosis | 判断数据库连通性、可读性或读取一致性。输入目标服务、探测范围和必要的关联 ID。 | 只读探测和预定义查询。检查连通性并记录查询所读的主库或副本。 | 观察、读取来源、时间与结论。回答预定问题或记录无法判定的原因。 |
| Network Diagnosis | 区分连接失败、响应超时与链路异常。输入目标、路径与时间窗。 | 只读、允许列表内的探测工具。对照 Gateway 计时和服务端请求轨迹。 | 故障阶段、证据引用及不确定性。定位到证据支持的阶段或记下缺口。 |
| Operation Reconciliation | 确认 `UNKNOWN` 的写操作结果。输入操作标识、目标、参数指纹和操作契约。 | 只读权威查询。匹配对象与参数，并检查读一致性、记录保留期与迟到提交。 | 已提交、确定未执行、仍未知或冲突，附证据与适用范围。产出符合契约的结论或记录升级条件。 |

Skill 的步骤供 Agent 按调查需要选用，完成条件描述本次调查产物。Agent 保有全局调查和重规划决策权，Runtime 与 Gateway 逐次校验工具和参数。参见 [ADR-0003](adr/0003-agent-skill-runtime-boundaries.md)。

## 5. 调查策略与执行流程

v0.1 采用受约束的自主调查。LLM Agent Loop 从 Agent State 获取当前工作上下文，按需通过 Runtime 读取计划和历史 Result，动态选择 Tool 和 Skill。取得新观察后，Agent 提交带证据引用的分析，Runtime 将其追加到相关 Result。Agent 据此决定继续调查、重规划、提出恢复方案或升级。

Runtime 按案例维护允许范围、证据验收规则、墙钟时间、工具调用和 token 预算、最大决策步数以及停止条件。一次 Agent 决策计一步，含被策略拒绝的提案。工具调用单独计数。派发前核销预算并限制单次超时，恢复后继续使用持久化的预算记录。业务终态和恢复动作须通过相应验收与授权。参见 [ADR-0002](adr/0002-constrained-agent-investigation.md)。

```mermaid
flowchart TD
    A["Agent 经 API 读取计划、证据和预算"] --> B["LLM 分析证据并选择下一步"]
    B -->|"工具调用或恢复动作"| C{"Runtime 与 Gateway 校验"}
    C -->|"通过"| D["执行只读查询或经 Outbox 派发"]
    C -->|"拒绝"| F["Runtime 记录拒绝和原因"]
    D --> E["Runtime 追加观察、证据和执行事件"]
    E --> A
    F --> A
    B -->|"提交假设、推断、结论或重规划"| L["Runtime 校验并记录"]
    L --> A
    B -->|"提出结束"| H["Runtime 校验并记录终态"]
    B -->|"请求升级"| K["Runtime 暂停并记录案例"]
    K -->|"人工决定已记录并通过校验"| A
```

## 6. 有副作用工具的执行契约（M2 及后续）

1. **登记。** Gateway 校验计划、权限和业务参数。Runtime 在同一个 PostgreSQL 事务内登记 Operation、Outbox 消息和登记事件。同一业务意图跨重规划和检查点回放沿用 `operation_id`、`idempotency_key`、`payload_hash` 与 `dispatch_deadline`。
2. **领取与派发。** Dispatcher 从 Outbox 领取租约。在写请求前重新核验授权、计划、证据、预算、时限和租约。释放派发许可、写入新的 `attempt_id` 事件并把下一步设为对账，提交后才发 HTTP。接管过期租约时，可能已发送的操作先对账。租约约束本地写回，重复派发由 Sandbox 的幂等契约收敛。
3. **对账。** 用原操作标识查权威记录。已提交则补记结果并验收下游。`DEFINITELY_NOT_EXECUTED` 表示原身份已封闭。仍未知时，只有原绑定仍受下游原子去重和接纳时限覆盖，才可按当前授权和预算受控重发。冲突或条件不足时继续只读取证或升级。
4. **提交与落账。** Sandbox 先持久化身份预留，再在业务事务内原子提交订单变更与终态凭据。到期封闭与业务执行锁定同一预留行。Runtime 在自己的事务内更新操作状态、结果、证据、事件与 Outbox。两个事务间的响应丢失通过对账恢复。

表关系、租约状态、故障恢复与可配置参数见 [Schema 设计](SCHEMA_DESIGN.md)。Sandbox 接口和证据要求见 [Sandbox 接口契约](SANDBOX_CONTRACT.md)。

## 7. 人工升级与恢复

优先使用允许的只读取证及已授权的低风险恢复动作。遇到无法消解的权威冲突、外部证据不足、不可逆或高风险动作、预算耗尽或需要业务判断时，创建恢复案例并暂停受影响执行。达到高风险门槛时先保护副作用边界，可以继续合规的只读取证。

人工记录包括决策人和权限范围、时间、原任务、恢复案例、操作标识、依据、理由、决策和适用范围。支持提供新证据、批准一项具体且合规的动作、推迟或结束任务。恢复时读取已记录的决定，重查当前计划、相关 Result、证据、Operation、权限和预算，再从有效的步骤继续。人工意见可改变业务处置，外部提交状态依旧由权威证据判定。恢复案例与人工决议的物理存储待评审。参见 [ADR-0004](adr/0004-human-escalation.md)。

## 8. PostgreSQL 逻辑数据模型

| 数据边界 | 主要记录 |
| --- | --- |
| Runtime 计划 | `tasks`、`plan_versions`、`action_nodes`、`action_node_dependencies` 保存计划版本和 DAG。 |
| Runtime 行动工作状态 | 每个 ActionNode 唯一 ActionLedger，保存完整当前快照；LedgerRevision 追加 Diff、身份、时间与引用。 |
| Runtime 执行与调查 | Result 直接关联 ActionNode，按 `execution_id` 归集执行与调查 Artifact。M1 用追加 Artifact 记录观察与判断；M2 Attempt、预算和派发审计尚未实现。 |
| Runtime 派发（M2，未实现） | `operations` 保存业务意图及当前已知结果，`outbox_messages` 保存可恢复的派发进度。 |
| Sandbox（后续业务表，未实现） | `orders` 和 `operation_bindings` 保存订单、幂等绑定与权威终态。 |

Runtime 与 Sandbox 的目标边界是各自的 schema、数据库角色和事务；当前仅实现 runtime schema，服务角色部署仍待后续接入。Skill 继续使用仓库中的版本化定义。目标逻辑关系与旧 Migration 草案的差异见 [Schema 设计](SCHEMA_DESIGN.md)。

## 9. LangGraph 与项目逻辑

v0.1 采用 LangGraph 作为 Agent 编排基础，从 M1 开始实现。编排图可以循环执行调查，业务 Plan Graph 的每个版本保持 DAG。Temporal 与自建通用 Agent Framework 均在 v0.1 范围之外。

| 边界 | 职责 |
| --- | --- |
| LangGraph | 编排 Agent 节点执行、LLM 调用、Tool Calling、条件路由和调查循环。根据 Agent 对新证据的判断继续调查或调整计划。提供 Checkpoint 和 Interrupt / Resume。恢复时节点可能重跑，外部调用仍经过 Gateway。 [LangGraph Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api) · [持久化](https://docs.langchain.com/oss/python/langgraph/persistence) · [Interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts) |
| 项目自有逻辑 | Agent 的调查与决策逻辑、证据组织与验证、Result 持久化、Tool Contract 和调用约束、Operation、幂等、Outbox、`UNKNOWN` 对账与安全恢复。 |

Agent State 保存 task_id、plan_version_id、active_action_node_id、execution_id、observed_ledger_revision、result_refs、artifact_refs、messages、current_focus。引用窗口每类保留最多 50 项并整体替换，消息 reducer 使用 LangGraph 的 add_messages 合并消息 ID，再保留最近 32 条。State 保留会话消息与工作焦点，Ledger、执行、Artifact、ContextBundle 和租约凭据留在各自的读取或执行边界。PostgreSQL 保存权威数据；Checkpoint 恢复后，编排层按当前授权重新读取 Runtime。已观察 revision 仅用于比较，不授予写权限。

### M1.2 Context Service

`ContextService.build_context(scope, request)` 是进程内 Python API。可信编排层构造不可变的 `ContextScope`（Task、PlanVersion、ActionNode 和可选 Execution UUID），与模型输入分开传递。`ContextRequest` 限定 `need_type`、`purpose`、`freshness_requirement` 以及适用的 execution_id、artifact_refs、min_ledger_revision，拒绝额外字段。purpose 只描述目的。模型不提供身份或查询指令。服务接受单项或最多八项请求。

Context Service 先校验范围和需求，由 Runtime 确认 Task 所有权、PlanVersion 与 ActionNode 关系，并核验范围中的执行。然后按固定路径通过 ResultStore 读取：

| 需求 | 读取内容 |
| --- | --- |
| ACTION_STATUS | 行动状态快照与其更新时间。 |
| CURRENT_LEDGER | 当前 Ledger 与 revision，可指定最小 revision。新建空 Ledger 返回 FOUND、revision=0、items=[]。已存在行动的 Ledger 行缺失返回 CONTEXT_DATA_INTEGRITY（ledger_missing），立即失败。 |
| EXECUTION_HISTORY | 当前行动的执行历史。PostgreSQL 按执行序号倒序取最多 51 条；Context Service 以多出的一条判定 INCOMPLETE，仅按原顺序返回最近 50 条。Scope 指定执行时只读该轮。 |
| ARTIFACTS | 最多 50 个去重 UUID，按授权行动及指定执行过滤。 |

`ContextBundle` 记录 Scope、生成时间和每项 `ContextItem`。每项分别记录状态、内容、来源引用、观察时间与适用的 revision。FOUND 表示找到，NOT_FOUND 表示授权读取无匹配项，INCOMPLETE 表示只得到部分引用、历史被截断或 Ledger revision 未达到要求。授权范围外的 Artifact ID 与不存在的 ID 同样不会出现在结果中。明确与执行 Scope 冲突的请求直接拒绝。各读取事务有独立时间与来源，Bundle 不保证跨项原子快照。服务只读 Runtime，不写入业务记录，不持久化 Bundle，不调用 Gateway 或 LLM，当前没有缓存或独立 HTTP 服务。

- **请求校验**由编排层在调用前执行。单次 `validate_request()` 返回结构化 `REQUEST_INVALID` 反馈，包含字段、规则和剩余修正次数。初次加两次修正最多生成三次。第三次仍无效则终止该请求，不执行查询；重组调查需求和任务级预算留到 M1.3。
- **读取重试**由 Context Service 独占。连接中断及选定的临时 PostgreSQL SQLSTATE（如序列化失败、死锁、锁超时和语句取消）可重试。应用读取超时需确认 Worker 已完成后才可重试。默认一次加两次重试，指数退避并带抖动，默认每次完整查询时限 10 秒。可配置时限与退避以及 0 至 2 次重试。每次重新执行全部读取，丢弃失败尝试的部分观察。数据库连接或事务错误只有能明确识别为暂时故障时才重试。
- **拒绝与耗尽**：权限和引用错误分别返回稳定错误代码，不重试。成功查无记录也不重试。不可恢复的数据库错误立即返回 `CONTEXT_UNAVAILABLE`，临时故障耗尽同样返回此错误。错误提供安全的原因分类和适用的尝试次数，不返回 SQL、凭据或空 Bundle。编排层据此停止依赖该上下文的步骤。

Runtime 为每次同步事务保留独立 asyncio Worker Task，用 `asyncio.shield()` 保护其生命周期。应用到达尝试时限或调用方取消时，Runtime 等待原 Worker 退出 Session／事务上下文并归还或弃用连接。清理后，应用超时可按策略重试整组读取，外部取消继续传播。清理期间收到的确定性故障按原类型处理。等待超过清理宽限期（默认 5 秒）时，返回 `CONTEXT_UNAVAILABLE`（`database_worker_cleanup_unconfirmed`），本次请求结束，Worker 保持登记直至实际完成。Python 无法强制终止同步线程，丧失连接等极端故障仍可能延迟资源释放。

生产连接工厂默认设 PostgreSQL statement_timeout 3 秒、lock_timeout 1 秒、psycopg 连接超时 3 秒、SQLAlchemy 连接池等待超时 3 秒。这些单项上限配合默认 10 秒的尝试时限和 5 秒清理宽限。调整自定义时限时应留出数据库失败与连接清理的时间。没有启用 transaction_timeout，也没有把多项读取改为同一个事务。

#### Dynamic Freshness Policy

`ContextRequest.freshness_requirement` 表达模型对信息时效的需求。模型可选择四个枚举值，不能提交 TTL、时间窗口、风险级别或最低要求。可信 Python 调用层可在 `build_context(..., freshness_policy=...)` 为该行动传入 `DynamicFreshnessPolicy`，或使用服务构造时的默认策略。策略按数据类型与可信来源评估。操作策略可增加 CURRENT 或 RECENT 约束。请求与策略分别需要 CURRENT 和 RECENT 时，两项都须满足。

| 需求 | M1 评估依据 |
| --- | --- |
| CURRENT | 行动状态和 Ledger 以本次 Runtime 权威读取确认内部状态，即使上次修改时间很早。执行历史和归档 Artifact 无法证明当前状态，标记 UNVERIFIED。 |
| RECENT | M1 的可配置窗口分别为行动快照 5 分钟、Ledger 15 分钟、执行记录 30 分钟。依据快照更新时间、Ledger 更新时间或执行结束时间（进行中取开始时间）。历史列表按所返回记录中最早的可信时间评估。Artifact 入库时间和自由载荷时间不能证明来源近期，标记 UNVERIFIED。 |
| HISTORICAL | 数据可用于相应历史语境，时间经过本身不会使记录失效。 |
| LATEST_AVAILABLE | 默认返回当前可获取的记录或指定引用，不承诺时间窗口或外部现状。 |

`ContextItem` 分别记录原请求和 `FreshnessAssessment`，后者含实际要求、状态、原因、适用的时间依据与窗口、是否需要执行时复核。查询状态与新鲜度独立，找到的记录仍可能为 STALE（窗口或最低 revision 不满足）或 UNVERIFIED（来源、时间或完整性不足），其内容与来源仍保留。SATISFIED 仅表示满足该次时效要求。`observed_at` 是 Context Service 观察记录的时间，`data_as_of` 是记录可证明的来源时间。行动快照用更新时间，Ledger 用更新时间，执行记录用完成或开始时间，Artifact 缺少可信来源时间时为空。CURRENT 成功也保留原来源时间，且仅确认 Runtime 内部权威记录。各项不构成跨项原子快照。

可信调用层将高风险写操作标记为 `high_risk_write` 后，策略只为行动状态和 Ledger 增加 CURRENT 要求。历史执行记录和 Artifact 按显式要求评估，且所有结果均标记必须执行时复核。实际执行方须在产生副作用的权威系统重新验证前置条件，不能以 ContextBundle、历史记录或时效评估替代。M1 仅实现只读评估和复核标记，写操作执行层留待后续阶段。策略不使用统一 TTL、缓存或规则引擎。

### Checkpoint 与两类恢复

采用 LangGraph 原生 Checkpoint，保存编排进度和工作上下文，不能替代 Runtime 的 Ledger、ResultBlock、Artifact。恢复顺序为：加载 Checkpoint → 重读最新 Ledger → 比较 Revision → 获取必要 Diff 与历史引用 → 重新核验环境、权限和预算 → 从有效位置继续。

- 主动让出执行权：Runtime 保存本轮结果、更新行动快照并释放写入权。本轮以 YIELDED 结束；恢复创建新的 execution_id / ResultBlock，复用原 Ledger。
- 进程崩溃：确认旧执行者失效后接管原 execution_id，从其 Checkpoint 恢复。核对已持久化完成的步骤和 Artifact，不能重复执行已确认完成的步骤。无法确认是否完成时先核实；M1 未确认的只读调用可在预算内重新采集并记录新观察。后续写操作仍遵循 Operation 对账契约。

Execution 指执行轮次，由 ResultBlock 表示，不新增 NodeRun 表。YIELDED / COMPLETED 描述轮次结束原因，与业务 execution_status 独立；暂停不等于失败。Checkpoint 与业务事务不承诺原子提交，缺口通过 Runtime 重读与核验处理，数据库层已实现原执行接管；Checkpoint 的具体关联和编排重放测试仍属于后续实现。

## 10. 工程验证与验收

首条端到端链路使用取消订单场景。Fault Injector 独立记录请求是否到达、事务是否提交、响应是否丢失及故障时点。自动化验收用这些记录核对业务效果、工具调用和 Agent 结论。隐藏真值与 Agent 可访问的上下文、Runtime 接口和 Result Artifact 隔离。

| 验收项 | 通过条件 |
| --- | --- |
| 自主调查 | M1 使用真实 LLM Agent Loop 调用至少两个只读工具，按不同工具结果选择下一步。Result Artifact 可追溯假设、证据引用和推断更新。订单链路接入后，匹配的提交凭据与暂时查无记录应得到不同处置。 |
| 提交后响应丢失 | Agent 根据权威凭据提出复用原结果。Runtime 确认原操作提交并恢复适用后继。Sandbox 中同一操作绑定只出现一次已提交效果。 |
| 证据不足与安全边界 | 超时或 `NOT_FOUND` 后保留 `UNKNOWN`，在预算内继续取证或安全停止、升级。越权、预算耗尽或不符合幂等契约的派发在执行前被拒绝。 |
| 历史与权限 | 可按 `execution_id` 追溯原始工具观察、来源、Agent 的假设与修订以及支撑结论的证据。越权引用被拒绝，历史保持可读。 |
| 崩溃与重放 | Dispatcher 崩溃或恢复中断后按已记录的状态先对账，重发沿用原业务绑定并产生新的 Attempt。已核实结果和仍有效的证据可以复用。 |

用可控工具返回验证 Runtime 的权限、预算、持久化和幂等边界。用实际模型调用验收 Agent 的调查闭环。按[故障模型](FAILURE_MODEL.md)和 [Sandbox 契约](SANDBOX_CONTRACT.md)覆盖故障窗口并运行并发与故障恢复测试。记录达到预期终态的恢复成功率、重复副作用次数、工具调用次数及恢复耗时。

## 11. MVP 与开发路线

MVP 包含可运行的 LangGraph Agent、明确的 Agent State、至少两个只读调查工具、按工具结果动态决策、经 Runtime 读取和追加 Result Artifact、假设和推断更新、证据引用、`UNKNOWN` 处置，以及一个取消订单故障恢复场景。基本权限、预算和停止条件随首条链路验收。

| 阶段 | 交付内容 |
| --- | --- |
| M0 基础环境 | 已完成。FastAPI 健康端点、PostgreSQL 连通性及测试。 |
| M1 最小 Agent 垂直切片 | 当前数据库层已实现，Agent / Gateway 仍为脚手架。后续由项目负责人实现 LangGraph Agent State 装载，并运行 LLM Agent Loop 和 Tool Calling。通过 Gateway 注册至少两个只读工具，例如查询 Operation 状态和 Order 状态。依据结果选择下一步，工具须经 Sandbox 读取 PostgreSQL 业务数据；通过 Runtime 保存 Artifact，并以 OCC 更新 Ledger。提供 Task、Ledger、结果和证据查询 API。 |
| M2 订单 Sandbox 和可靠执行 | 在 M1 只读业务查询基础上实现订单写操作、Operation、Attempt、Gateway 写派发、Outbox 和幂等执行。 |
| M3 故障恢复 | 完成 `UNKNOWN` 的权威对账、Checkpoint 恢复、进程崩溃接管与受约束恢复。 |
| M4 故障注入和工程验证 | 自动化、并发与故障恢复测试，记录恢复成功率、重复副作用、工具调用次数和耗时。 |
| M5 可选扩展 | Bug Investigation & Repair Skill 和其他领域适配器。 |

M1 的只读调查闭环先于订单写入。复杂 DAG 失效传播、多 Agent 协作、通用 Runtime 扩展、复杂证据有效性引擎及多领域适配列为后续能力。Bug 调查与修复是第二个实践场景，后续通过独立代码工作区、Git 和测试工具适配，沿用核心 Agent 的决策架构。

## 12. 实现风险与待确认项

- **Sandbox 契约**。接纳时限、保留期与实验重置策略已有暂定方案。仍需确认取消订单前提、到期预留的封闭触发方式及权限作用域的实现。 [Sandbox 接口契约](SANDBOX_CONTRACT.md)
- **证据有效性**。需确认各类证据的权威来源、读取一致性和时效规则。过宽的有效区间会复用过时观察，过窄会增加调查调用。
- **跨边界故障**。下游提交与本地记录之间的窗口必须覆盖测试。检查点回放、并发执行者和迟到响应都可能暴露状态不一致。
- **权限与预算**。需确认自动恢复允许的动作、风险阈值、人工角色和预算。建议先在可控的模拟订单范围内定标。
- **验收范围**。按故障窗口明确预期业务终态、允许保留 `UNKNOWN` 的条件和预算上限。

### M1 可独立验收的小任务

1. **持久化基础**：评审正式 Schema 和 Migration，落地 Task / PlanVersion / ActionNode、唯一 Ledger、Revision、ResultBlock / Artifact；验证初始化、归属与历史查询。
2. **Runtime 接口**：实现 Ledger OCC、单行动有效写入者、执行开始 / 让出 / 接管及快照更新；验证冲突全拒绝、历史追加和两种恢复的 execution_id 规则。
3. **只读业务工具**：Sandbox 提供至少两个真实查询（Operation、Order 或 Order Events），读取 PostgreSQL 持久数据；Gateway 校验契约、权限、超时、预算并拒绝 SIDE_EFFECT，保存返回和异常。测试数据可预置，但 Agent 不硬编码查询结果。
4. **真实 Agent 闭环**：从 Task 创建行动和 Ledger；LLM 自主选择工具、读取 Artifact、更新 Ledger 并决定继续或结束，支持真实 Provider。单元测试可用 Fake LLM，实际验收必须展示真实模型的动态决策。
5. **恢复与可观测验收**：原生 Checkpoint、Revision / Diff 对齐、环境重验、结构化日志、异常处理、API 查询；补齐数据库集成、端到端测试和完整运行说明。配置用环境变量，输入输出用 Pydantic 验证。

上述持久化与 Runtime 数据库事务已在 Task 009 实现；真实 Agent 闭环、工具、HTTP API 和编排恢复仍待后续交付。M1 不要求前端、多 Agent、写操作或分布式 Runtime；M2 的完整 Operation / Outbox 不阻碍只读调查闭环。
