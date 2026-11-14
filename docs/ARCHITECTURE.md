# Agent FailureLab 架构 v0.1

**Autonomous Investigation & Recovery Agent**

本文冻结 v0.1 的项目定位和核心职责边界。后续设计调整须以实际实现问题为依据。M0 已具备 FastAPI 健康检查和 Docker Compose 中的 PostgreSQL 17。仓库中的 `agent`、`gateway`、`fault_injector`、`evaluation` 目前是预留包，数据库迁移为草案。

## 1. 项目目标与范围

构建能够自主调查执行故障并在安全约束下恢复任务的 AI Agent。当有副作用的工具调用因超时、响应丢失或进程崩溃而结果不明时，Agent 根据已有证据发现信息缺口、提出假设、选择下一步工具、调整计划并提出恢复方案。证据不足时保留 `UNKNOWN`，安全停止或升级。

Agent 是核心交付物。Runtime 是可复用的内部基础设施，提供持久化、执行记录、权限及恢复保障。Trading Sandbox 是第一个业务适配器，提供模拟订单操作和按操作标识查询的权威提交凭据。接入其他领域时，恢复范围取决于对应外部系统的证据与操作契约。见 [Sandbox 接口契约](SANDBOX_CONTRACT.md)和[故障模型](FAILURE_MODEL.md)。

v0.1 将 Agent、Runtime 和 Gateway 放在同一 Python 应用进程内，保留与 Trading Sandbox 的 HTTP 边界以模拟独立进程崩溃和响应丢失。Ledger API 是 Runtime 内部接口。故障注入和自动化验收可通过现有 `fault_injector` 和 `evaluation` 包运行。Runtime 和 Sandbox 可共用一个 PostgreSQL 17 实例，各自管理数据库权限和事务。

```mermaid
flowchart LR
    U["任务发起方或人工处理者"] --> A
    subgraph App["Agent 应用"]
        A["Agent · LLM Agent Loop"] -->|"选用"| S["Skills"]
        A -->|"状态 API 与 Ledger API"| R["Runtime · 状态、账本与执行保障"]
        A -->|"Tool Calling"| G["Gateway · 统一工具入口"]
        G -->|"策略校验与工具记录"| R
        R -->|"同事务登记 Operation 与消息"| O["Outbox"]
        O -->|"领取与接管"| D["Dispatcher"]
    end
    D -->|"HTTP 写操作"| T["Trading Sandbox"]
    G -->|"HTTP 权威查询"| T
    R -->|"计划、结果、账本、Outbox 与审计"| P["PostgreSQL 17"]
    T -->|"订单与终态凭据"| P
    F["Fault Injector"] -.->|"注入故障"| G
    F -.-> T
    F -->|"独立测试真值"| Q["自动化验收"]
```

## 2. 组件职责与访问边界

| 组件 | 职责与权限边界 |
| --- | --- |
| Agent | 通过 LLM Agent Loop 理解任务和故障，分析证据、提出与修正假设，动态选用 Tool 和 Skill，调整调查计划并决定提出继续、恢复或升级。 |
| Runtime | 持久化 Plan Graph、Result Store、Evidence & Investigation Ledger 和原始工具观察。维护状态迁移、版本、Checkpoint 协调、权限与预算、Operation、Attempt、Outbox、恢复状态和审计。 |
| Gateway | 统一注册和路由工具，校验参数与授权，管理凭据，通过 Runtime 的 Operation / Outbox 执行幂等登记与可靠派发，并捕获工具返回和执行事件。 |
| Trading Sandbox | 模拟外部订单系统，提供业务操作、权威状态查询、幂等和业务事务。以可核验的终态凭据确认实际业务结果。 |
| Fault Injector | 制造可复现的故障并记录实际故障时点与结果。隐藏真值供自动化验收读取，Agent 通过正常工具取证。 |

Agent 决定调查方向与拟采取的动作。Runtime 执行校验，记录实际调用、结果和状态迁移。Agent 通过状态 API 和 Ledger API 访问 Runtime，经 Gateway 调用工具。Agent 无数据库访问权限，也无绕过 Gateway 执行外部写操作的权限。Skill 提供可复用的调查方法，Tool 提供可调用的具体能力。详见 [ADR-0003](adr/0003-agent-skill-runtime-boundaries.md)。

## 3. 执行状态图

### Plan Graph 和线性 Result Store

Plan Graph 是任务唯一的组织结构。每个计划版本保存一份有向无环图（DAG）。Plan Node 以 `task_id`、`plan_version_id`、`plan_node_id` 标识，记录 `required_state`（执行所需状态）、`preconditions`（执行前置条件）和 `declared_effects`（可能影响的资源或状态）。依赖边在同一计划版本内连接前置节点和后继节点，可声明所需主张和用途。

Result Store 使用线性的 `node_runs`。每条 Result 以同样的三列关联计划节点。同一节点可有多条 Result，按 `run_no` 排序。Result 保存执行状态、输入和输出引用、时间、证据引用及 `observed_effects`。采用方案 C，派发前声明可能影响范围，执行后记录实际观察。Runtime 结合两者定位需复核的资源和依赖。Result 之间的执行顺序通过节点内序号与事件记录。

### 执行状态

节点的当前执行状态由 Result 与调度条件判定，尚无执行时视为 `PENDING`。Runtime 在调度前校验依赖、前置条件、预算和权限。调查节点可以成功记录一次明确的超时观察。取消订单节点成功需要与操作标识、参数及目标一致的权威提交证据，以及下游所需的输出。

| 状态 | 含义 |
| --- | --- |
| `PENDING` | 节点已列入计划，等待调度。 |
| `RUNNING` | 已开始处理该步骤，例如正在调用 Sandbox 或执行本地计算。 |
| `SUCCEEDED` | 已达到节点的成功验收条件并关联证据。 |
| `FAILED` | 有充分证据表明步骤以失败结束。对取消订单，匹配的无副作用终态可支持失败。 |
| `UNKNOWN` | 已尝试执行，但证据不足以判定步骤结果。 |
| `BLOCKED` | 依赖、权限、预算或人工决策阻止调度或继续。已派发写入的未知结果仍单独保留。 |

典型迁移为 `PENDING → RUNNING → SUCCEEDED / FAILED / UNKNOWN`。未调度的节点可在 `PENDING` 与 `BLOCKED` 之间切换。已知安全的再次派发可使未知节点进入 `RUNNING`，单纯取证则由独立调查节点推进。`UNKNOWN` 可经对账收敛为 `SUCCEEDED` 或 `FAILED`。依赖节点重新放行前须重验前置条件。迁移与更正均通过追加事件更新当前投影。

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

### Execution Node、Operation 与 Attempt

| 对象 | 生命周期与标识 |
| --- | --- |
| Plan Node | 任务步骤。写节点以任务范围内稳定的 `intent_key` 关联零个或一个已登记 Operation。只读调查可引用所查询的操作。 |
| Result | 线性保存一次节点执行或一次经重新验收的复用结果，使用上述六种执行状态。一次执行可包含多次 HTTP Attempt。 |
| Operation | 一次具体的业务意图。登记后为 `REGISTERED`，派发许可释放或核实 Sandbox 已接纳后为 `IN_FLIGHT`。结果缺失时进入 `UNKNOWN`。匹配的权威凭据支持 `COMMITTED` 或 `DEFINITELY_NOT_EXECUTED`。证据冲突时冻结受影响的写入，无法维持原判定时更正为 `UNKNOWN` 并保留此前事件。 |
| Attempt | 一次具体的派发，每个实际请求必须有独立 `attempt_id`，带派发时间、该次请求的响应超时、执行者及传输观察。发送前登记为 `PREPARED`，释放派发许可时进入 `DISPATCHING`。响应落账后为 `RESPONSE_RECEIVED`，超时或恢复时缺少持久响应则为 `UNOBSERVED`，记录具体原因。只有明确撤回未释放的派发许可或有等价证明时，才可标记 `NOT_SENT`。迟到响应作为新证据追加。 |

一个 Operation 可以有多次派发尝试，统一通过 `execution_events` 记录。Dispatcher 在发送前以 Outbox 租约和条件更新核验派发许可。`DISPATCHING` 可能包含已授权、尚未实际发送的崩溃窗口，恢复时按可能已发送处理。只读查询的尝试单独追踪。

**取消订单示例。** 节点 `cancel-42` 关联 Operation `op-42`。Gateway 登记 `operation_id`、`idempotency_key` 和 `payload_hash`，派发尝试 `a1` 在等待响应时超时。超时只证明截止前未观察到响应。Sandbox 可能尚未接收请求、正在处理，或已经提交但响应丢失。此时尝试为 `UNOBSERVED`，Operation 与取消节点为 `UNKNOWN`。查询若核验到提交凭据，Operation 变为 `COMMITTED`，节点按输出验收。确需且允许重发时创建 `a2`，沿用原操作标识、幂等键、指纹及接纳截止时间。指纹核验同一 key 是否对应同一业务参数。另一项业务意图须另行授权，并使用新的操作标识和幂等键。

### 版本与增量恢复

- **计划版本**标识任务的一份 DAG 快照。新版本保存本版节点和边。Runtime 在完整候选图上拓扑校验，再以当前计划版本为条件原子发布。有效的旧结果可经重新验收后在新版本保存为线性复用记录。
- **重规划**为同一业务意图保留 `intent_key`，复用已经登记的 Operation 和 Outbox。仍未知的旧写操作继续对账。编排层可以循环选择下一步，每个已发布计划仍通过 DAG 校验。

参见 [ADR-0001](adr/0001-evidence-aware-state-graph.md)。

## 4. Evidence & Investigation Ledger

Plan Graph 组织任务步骤和依赖，Result Store 记录步骤如何执行。Investigation Ledger 记录 Agent 正在查什么、证据支持哪些判断、还有哪些问题未解决。账本由 Runtime 持有，通过任务、案例、操作及证据引用关联执行记录。Agent 是调查内容的提出者。

### 记录类型与来源

| 记录 | 产生者 | 取消订单响应丢失示例 |
| --- | --- | --- |
| 工具调用记录 | Gateway / Runtime 产生，Runtime 持久化。 | 保存调用目标、Attempt、超时与响应接收事件。 |
| 原始观察（Observation） | Tool Adapter / Runtime 产生或捕获工具原始返回，Runtime 自动记录。 | Gateway 等待响应超时。随后的 Sandbox 查询返回 `COMMITTED` 和提交凭据。 |
| 证据（Evidence） | Tool Adapter 或 Runtime 为观察附加来源、时间和对象等元数据，形成可引用记录。 | 超时记录支持“截止前未收到响应”。匹配操作 ID 和参数指纹的 Sandbox 凭据支持“订单取消已提交”。 |
| 假设（Hypothesis） | Agent 提出可验证的解释。 | 请求可能已提交，响应在返回途中丢失。 |
| 推断（Inference） | Agent 根据证据及其限制推理，附引用和不确定性。 | 权威凭据证实提交，超时说明调用方未及时收到响应，现有信息仍无法定位响应丢失的具体环节。 |
| 结论建议（Conclusion） | Agent 提议假设验证结果和最终结论，Runtime 校验结构、权限和引用后记录。 | 匹配的凭据支持原取消操作已提交，Agent 建议复用结果并恢复后继节点。响应丢失原因继续保留未判定。 |

Runtime 将假设、推断与结论建议标记为 Agent 生成的判断，保留来源身份并与工具原始观察分别记录。每个调查条目可以引用使用的 Tool 或 Skill 版本、证据、剩余信息缺口及下一步建议。通过 Ledger API 校验的判断仍须依据证据使用。Runtime 按匹配的权威凭据和明确规则推进业务终态。

证据记录只追加，包含 `evidence_id`、来源系统和查询路径、操作者或工具版本、关联的任务及操作标识、源事件时间、观察时间、入库时间、查询的对象及范围、原始数据引用或最小化载荷和可选的完整性摘要。时间信息尽量包含源端版本或读取位置，以区分采集延迟和数据落后。

### Ledger API 与历史

- **读取。** Agent 可查询当前 Investigation Case、已有问题、未解决事项和允许访问的证据。
- **提交。** Agent 可提交新问题、假设、带证据引用的推断、假设验证结果或最终结论，也可请求重新评估证据。
- **校验与落账。** Runtime 从受信调用上下文取得提交者身份，校验格式、权限、Task / Case 归属以及证据和修订引用。Runtime 分配记录 ID 和时间戳，并追加内容、来源身份和关联。
- **修订。** 通过追加条目引用被修正的记录，写明新判断、修正原因和支持证据。Runtime 维护引用并由历史形成当前视图。Agent 无账本覆盖、删除或数据库访问权限。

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

v0.1 采用受约束的自主调查。LLM Agent Loop 读取当前任务和账本，依据证据提出假设并动态选择 Tool 和 Skill，经 Tool Calling 取得新观察。Agent 将分析和证据引用提交到 Ledger API，据此更新判断并选择继续、重规划、恢复或升级。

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

## 6. 有副作用工具的执行契约

1. **登记。** Gateway 校验计划、权限和业务参数。Runtime 在同一个 PostgreSQL 事务内登记 Operation、Outbox 消息和登记事件。同一业务意图跨重规划和检查点回放沿用 `operation_id`、`idempotency_key`、`payload_hash` 与 `dispatch_deadline`。
2. **领取与派发。** Dispatcher 从 Outbox 领取租约。在写请求前重新核验授权、计划、证据、预算、时限和租约。释放派发许可、写入新的 `attempt_id` 事件并把下一步设为对账，提交后才发 HTTP。接管过期租约时，可能已发送的操作先对账。租约约束本地写回，重复派发由 Sandbox 的幂等契约收敛。
3. **对账。** 用原操作标识查权威记录。已提交则补记结果并验收下游。`DEFINITELY_NOT_EXECUTED` 表示原身份已封闭。仍未知时，只有原绑定仍受下游原子去重和接纳时限覆盖，才可按当前授权和预算受控重发。冲突或条件不足时继续只读取证或升级。
4. **提交与落账。** Sandbox 先持久化身份预留，再在业务事务内原子提交订单变更与终态凭据。到期封闭与业务执行锁定同一预留行。Runtime 在自己的事务内更新操作状态、结果、证据、事件与 Outbox。两个事务间的响应丢失通过对账恢复。

表关系、租约状态、故障恢复与可配置参数见 [Schema 设计](SCHEMA_DESIGN.md)。Sandbox 接口和证据要求见 [Sandbox 接口契约](SANDBOX_CONTRACT.md)。

## 7. 人工升级与恢复

优先使用允许的只读取证及已授权的低风险恢复动作。遇到无法消解的权威冲突、外部证据不足、不可逆或高风险动作、预算耗尽或需要业务判断时，创建恢复案例并暂停受影响执行。达到高风险门槛时先保护副作用边界，可以继续合规的只读取证。

人工记录包括决策人和权限范围、时间、原任务、恢复案例、操作标识、依据、理由、决策和适用范围。支持提供新证据、批准一项具体且合规的动作、推迟或结束任务。恢复时读取已记录的决定，重查当前计划、证据、操作账本、权限和预算，再从有效的步骤继续。人工意见可改变业务处置，外部提交状态依旧由证据判定。ADR 中的恢复案例和人工决议在当前 Schema 草案中由调查案例和追加事件承载。参见 [ADR-0004](adr/0004-human-escalation.md)。

## 8. PostgreSQL 逻辑数据模型

| 数据边界 | 主要记录 |
| --- | --- |
| Runtime 计划 | `tasks`、`plan_versions`、`plan_nodes`、`plan_node_dependencies` 保存计划版本和 DAG。 |
| Runtime 执行 | `node_runs` 线性保存步骤结果。`execution_events` 追加执行、Attempt、预算与有效性事件。 |
| Runtime 调查 | `evidence_records` 保存原始证据，`investigation_cases` 与 `investigation_items` 保存推断和处置。升级及人工决议可通过案例和追加事件记录。 |
| Runtime 派发 | `operations` 保存业务意图及当前已知结果，`outbox_messages` 保存可恢复的派发进度。 |
| Sandbox | `orders` 和 `operation_bindings` 保存订单、幂等绑定与权威终态。 |

Runtime 和 Sandbox 使用各自的 PostgreSQL schema、数据库角色和事务。Skill 继续使用仓库中的版本化定义。参见 [Schema 设计](SCHEMA_DESIGN.md)。

## 9. LangGraph 与项目逻辑

v0.1 采用 LangGraph 作为 Agent 编排基础，从 M1 开始实现。编排图可以循环执行调查，业务 Plan Graph 的每个版本保持 DAG。Temporal 与自建通用 Agent Framework 均在 v0.1 范围之外。

| 边界 | 职责 |
| --- | --- |
| LangGraph | 承载 Agent 图、节点、条件路由、调查循环、Checkpoint 和 Interrupt / Resume。框架执行 Agent 选择后的路由。恢复时节点可能重跑，写操作仍经过 Gateway。 [LangGraph Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api) · [持久化](https://docs.langchain.com/oss/python/langgraph/persistence) · [Interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts) |
| 项目自有逻辑 | Agent 的假设、语义推理和调查决策，以及 Investigation Ledger、证据规则、Tool Contract、权限与预算、Operation、幂等、Outbox、`UNKNOWN` 对账和业务恢复规则。 |

Agent State 保存模型消息与工具交互、当前待解问题、调查上下文和任务、案例、计划版本、证据引用。运行时通过 API 获取最新业务状态和剩余预算。Checkpoint 保存编排状态与恢复位置。PostgreSQL 是业务执行状态、Operation 和调查记录的权威持久化来源，Sandbox 的事务凭据是外部业务结果的权威依据。恢复时从 Runtime 重读这些记录并核验引用，再继续编排。

## 10. 工程验证与验收

首条端到端链路使用取消订单场景。Fault Injector 独立记录请求是否到达、事务是否提交、响应是否丢失及故障时点。自动化验收用这些记录核对业务效果、工具调用和 Agent 结论。隐藏真值不进入 Agent 的模型上下文、可调用工具、状态 API 或 Ledger API。

| 验收项 | 通过条件 |
| --- | --- |
| 自主调查 | M1 使用真实 LLM Agent Loop 调用至少两个只读工具，按不同工具结果选择下一步。账本可追溯假设、证据引用和推断更新。订单链路接入后，匹配的提交凭据与暂时查无记录应得到不同处置。 |
| 提交后响应丢失 | Agent 根据权威凭据提出复用原结果。Runtime 确认原操作提交并恢复适用后继。Sandbox 中同一操作绑定只出现一次已提交效果。 |
| 证据不足与安全边界 | 超时或 `NOT_FOUND` 后保留 `UNKNOWN`，在预算内继续取证或安全停止、升级。越权、预算耗尽或不符合幂等契约的派发在执行前被拒绝。 |
| 历史与权限 | 可追溯原始工具观察、来源、Agent 的假设与修订以及支撑结论的证据。跨任务或案例的越权引用被拒绝，历史保持可读。 |
| 崩溃与重放 | Dispatcher 崩溃或恢复中断后按已记录的状态先对账，重发沿用原业务绑定并产生新的 Attempt。已核实结果和仍有效的证据可以复用。 |

用可控工具返回验证 Runtime 的权限、预算、持久化和幂等边界。用实际模型调用验收 Agent 的调查闭环。按[故障模型](FAILURE_MODEL.md)和 [Sandbox 契约](SANDBOX_CONTRACT.md)覆盖故障窗口并运行并发与故障恢复测试。记录达到预期终态的恢复成功率、重复副作用次数、工具调用次数及恢复耗时。

## 11. MVP 与开发路线

MVP 包含可运行的 LangGraph Agent、明确的 Agent State、至少两个只读调查工具、按工具结果动态决策、账本读取和追加、假设和推断更新、证据引用、`UNKNOWN` 处置，以及一个取消订单故障恢复场景。基本权限、预算和停止条件随首条链路验收。

| 阶段 | 交付内容 |
| --- | --- |
| M0 基础环境 | 已完成。FastAPI 健康端点、PostgreSQL 连通性及测试。 |
| M1 最小 Agent 垂直切片 | 定义 LangGraph Agent State，运行 LLM Agent Loop 和 Tool Calling。通过 Gateway 注册至少两个只读工具，例如查询已授权的执行事件和探测数据库健康。依据结果选择下一步，通过最小 Ledger API 读取和追加调查内容。 |
| M2 订单 Sandbox 和可靠执行 | 实现订单操作、Operation、Attempt、Gateway 写派发、Outbox 和幂等执行。 |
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
