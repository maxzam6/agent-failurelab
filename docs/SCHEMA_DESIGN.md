# PostgreSQL Schema 设计 v0.1

**状态**　目标逻辑模型，物理结构待单独评审。M0 目前只提供健康检查。[初始 Migration](../migrations/archive/0001_initial_schema.sql.txt)是已归档、不可用于当前架构执行的历史草案，本文的目标结构尚无对应 DDL。Sandbox 事务语义见 [Sandbox 接口契约](SANDBOX_CONTRACT.md)。

## 1. 数据归属与目标关系

- Runtime 在 PostgreSQL 持久化任务计划、ActionNode Ledger 与 Revision、Result Store、Operation、Outbox 和执行事件。Agent 通过 Runtime 读取记录和提交调查产物。Agent State 从所需计划、结果和历史组织工作上下文，LangGraph Checkpoint 保存编排进度。
- Sandbox 持久化订单和权威操作绑定。Gateway 经认证的 HTTP 接口取得业务结果。Runtime 与 Sandbox 可共用 PostgreSQL 实例，各自管理写入权限和事务。
- 迁移所有者与服务角色分离。Runtime / Sandbox 的独立登录角色、各自 schema 的 `USAGE` 与所需表级权限仍待配置和验证。历史 Artifact 的追加规则和授权范围须由 Runtime 接口与服务角色落实。M0 的 Compose 数据库账号用于本地引导。

```mermaid
flowchart LR
    T["Task"] -->|"多版本"| P["Plan Version · DAG 快照"]
    P -->|"包含"| N["ActionNode · 定义与状态快照"]
    N -->|"一对一，跨执行复用"| L["ActionLedger · snapshot / revision"]
    L -->|"一对多追加"| V["LedgerRevision · Diff"]
    L -.->|"调查结果引用"| A
    P --> D["同版本的节点依赖"]
    N -->|"多次执行直接关联"| R["ResultBlock · execution_id"]
    R -->|"验收后条件物化；保留来源 execution_id"| N
    R -->|"归集"| A["Artifact · 执行与调查产物"]
    A -.->|"证据或修订引用"| A
    O["Operation · 稳定业务意图"] -->|"同事务登记"| B["Outbox"]
    N -.->|"写节点按 intent_key 复用"| O
    R -.->|"execution_id"| H["执行事件 · attempt_id"]
    O -.->|"适用时关联 operation_id"| H
    B -->|"Dispatcher 经 HTTP"| S["Sandbox 操作绑定与凭据"]
    S -->|"业务事务"| Q["Sandbox 订单"]
```

Artifact 之间的引用用于追溯证据和修订。任务节点之间的依赖由 Plan Graph 表达。

## 2. Result Block、Artifact 与索引需求

Result 是一次 ActionNode 执行的结果记录，直接关联 `task_id`、`plan_version_id`、`action_node_id`。每轮执行以 `execution_id` 标识，Result 是包含该轮 Artifact 的 ResultBlock 的简称。一个 ActionNode 可以有多条 Result。ActionNode 保存计划定义、依赖、`required_state`、`preconditions` 和 `declared_effects`。完整执行历史与产物归入对应 ResultBlock，ActionNode 保存当前状态快照作为快速读取入口。Result 与 ResultBlock 指同一逻辑执行记录，不重复建立关联实体。

| Artifact 类型 | 逻辑内容 |
| --- | --- |
| `TOOL_INVOCATION` | 工具调用声明与记录，关联执行及适用的 Operation / Attempt。 |
| `OBSERVATION` | 工具调用的原始观察，例如超时、响应或日志。由 Gateway 或 Tool Adapter 提供，Runtime 持久化。 |
| `EVIDENCE` | 可引用的观察或凭据，带来源、时间、对象以及适用的 Operation 关联。 |
| `HYPOTHESIS` / `INFERENCE` / `CONCLUSION` | Agent 生成的假设、基于证据的推断与调查结论，各自带类型和来源标记。 |
| `DECISION` | Agent 的下一步行动选择及依据，Runtime 校验后记录。 |
| `OTHER` | 该轮执行产生的其他产物或引用。 |

Artifact 保留稳定引用、来源或产生者、时间和所属执行。Runtime 校验关联范围与证据引用。修订通过追加记录关联旧判断、修订理由及新依据。Agent 判断按其来源展示。外部 Operation 的终态须由匹配的权威凭据支持。逻辑归集允许 Artifact 使用结构化存储或引用原有证据记录，表、列、数据类型和载荷布局均待评审。

| 查询 | 关联与索引需求 |
| --- | --- |
| 节点全部执行、最近一次及执行历史 | 以任务、计划版本和节点定位 Result 集合，支持按明确的执行顺序查询。最近一次执行按轮次判断。索引的排序列和并发分配方式待评审。 |
| 本轮产物及调查过程 | 用 `execution_id` 查 Result 和所属 Artifact，按证据与修订引用追溯原始观察。 |
| 重规划后查可复用结果 | 按原计划和节点找到候选 Result，结合新前置条件与证据有效性核验。经确认后引用原结果与产物，原记录保留其计划归属。 |

### ActionNode 快照与执行块

ActionNode 包含 `action_node_id`、`action_type`、`goal` / `description`、`required_state`、`preconditions`、`declared_effects`、`dependencies` 以及 Task / PlanVersion 归属。快照字段为 `current_status_snapshot`、`latest_execution_id`、`latest_result_block_id`、`snapshot_updated_at`、`status_summary`。

ResultBlock 包含 `result_block_id`、`execution_id`、任务 / 版本 / 行动关联、执行状态、输入输出引用、时间、`observed_effects` 及多个 Artifact。`execution_id` 唯一标识执行轮次，与一个 ResultBlock 一一对应，具体主键与唯一约束待后续 DDL 评审。Artifact 保留类型、来源、产生者类别与身份、时间、内容、所属执行和证据 / 修订引用，可独立结构化存储，不要求嵌入单个 JSON。

快照是已验收执行记录的物化视图，记录来源 execution_id，可从历史重建。未生成时可为空。更新 ResultBlock 与快照须由后续 Runtime 实现在同一事务内完成，并核验归属、执行顺序与并发前提。迟到结果保留在历史中，不能仅因晚到而覆盖较新的状态。快照时间用于追踪更新，不作为执行排序的唯一依据。并发条件检查本身不替代执行新旧判断。

查询索引需覆盖 `(task_id, plan_version_id, action_node_id)` 的执行历史、执行排序和 `execution_id` 唯一定位；快照来源引用须保证同一行动归属。排序规则、索引列、快照一致性约束和重建算法均未实现，也未写入旧 Migration。

### Ledger 的目标存储与最小约束

每个 ActionNode 以 ledger_id 唯一关联 ActionLedger，创建时原子初始化 revision=0 的空工作表。ActionLedger 包含行动 / Task 归属、当前完整 LedgerItem 快照、revision、更新时间；LedgerItem 保存稳定 item_id、问题、状态、当前发现与 Artifact 引用。状态枚举随首个场景确认。优先 JSONB 保存 items 与 Diff，不单独拆 LedgerItem 表。

LedgerRevision 追加保存 ledger_id、base_revision、新 revision、关联 execution_id、Diff、可信修改者、证据引用与时间。目标约束包括一行动一账本、(ledger_id, revision) 唯一、版本连续、同 Task / ActionNode 引用有效；当前 Pydantic 只验证字段形状和严格整数版本范围，尚无数据库保证。OCC 成功更新必须将完整快照与 Revision 在同一事务提交，冲突不写入任何部分记录。完整候选快照与 Diff 必须一致，Diff 格式、删除项历史保留及重复请求识别待正式 Schema 评审。

行动初始化校验创建权限，执行开始与接管取得唯一写入权；同一 ActionNode 的执行中写接口须校验有效执行者，账本版本校验不能替代执行者互斥。主动让出结束原轮次，恢复建新 ResultBlock；崩溃接管保留原 execution_id。Artifact 按 Task、ActionNode、execution_id 查询，追加保存，Ledger 引用不复制原始证据。Checkpoint 只记录编排与所见版本，恢复重读 Runtime 的当前账本和历史。

M1 正式 Migration 的路径见 [迁移说明](../migrations/README.md)：先评审上述最小约束、执行者接管和 Result / Artifact 结构，再建立正式迁移及 PostgreSQL 测试。archive 内容不可作为待执行 Migration。M2 Operation / Outbox 与 Sandbox 写事务在下节保留契约，不要求 M1 实现。

## 3. 旧 Migration 与目标模型差异

下表的旧名称仅用于定位 [历史草案](../migrations/archive/0001_initial_schema.sql.txt)。后续单独评审 Migration 时按目标关系调整。

| 旧设计 | 目标与后续调整 |
| --- | --- |
| `tasks`、`plan_versions`、`plan_nodes`、`plan_node_dependencies` | 保留 Task 与版本化 DAG，目标节点及依赖命名为 `action_nodes`、`action_node_dependencies`，关联键为 `action_node_id`；新增目标快照语义。计划发布仍校验版本归属与无环性。旧名称不代表目标架构。 |
| `runtime.node_runs`、`node_run_id`、`run_no` | 旧表已经保存步骤执行结果。将这些字段映射到直接关联 ActionNode 的 Result，以 `execution_id` 标识执行，省去独立 NodeRun 概念。评审物理表名、键和排序索引。 |
| `runtime.investigation_cases`、`runtime.investigation_items`、`runtime.investigation_item_evidence` | 独立 Investigation Ledger 及其 Ledger API 属于旧设计。旧案例级存储不沿用；每个 ActionNode 的当前调查工作表归入 ActionLedger，Diff 归入 LedgerRevision，执行产物和证据归入 Artifact。保留现有人工升级语义，恢复上下文和人工决议如何落地另行评审。 |
| `runtime.evidence_records`、`runtime.node_run_evidence` | 归入 Result Store 的 Evidence Artifact 及其引用关系。评审证据的结构化布局与引用方式，保留来源和终态校验。 |
| `runtime.execution_events.node_run_id`、`case_id` 及相关外键、索引和派发检查 | 按目标 Result、`execution_id` 和 Artifact 关系调整旧关联。保留独立的 `attempt_id`，移除对旧调查表的依赖并评审恢复审计引用。 |
| `runtime.operations.terminal_evidence_id` | 保留同一任务和 Operation 内核验终态证据的约束意图。外键如何指向目标证据记录待评审。 |
| `runtime.operations`、`runtime.outbox_messages`、`sandbox.orders`、`sandbox.operation_bindings` | 保留业务意图、同事务登记、可靠派发、Sandbox 幂等和权威凭据语义。Result 可关联相关 Operation 和 Attempt，业务去重仍由稳定操作绑定保障。 |

## 4. Runtime Outbox 与 Dispatcher（M2 及后续）

| 边界 | 持久化及恢复语义 |
| --- | --- |
| T1 登记 | 在 Runtime 的同一事务中校验当前计划和业务授权，写入 `operations`、对应 `outbox_messages` 及登记事件。事件关联发起步骤的 `execution_id`、授权主体与授权依据引用，供 Dispatcher 重启后复核。登记事务结果不明时，按原 `(task_id, intent_key)` 查询。命中既有操作时核对作用域、key、指纹和截止时间，复用原记录。只有确认尚无绑定才可完成首次登记。 |
| T2 领取 | Dispatcher 用短事务领取 `READY` 且已到 `available_at` 的消息。候选查询可用 `FOR UPDATE SKIP LOCKED`，更新为 `LEASED` 并写入每次领取专属的 `lease_token` 和过期时间。过期租约也可通过对应部分索引接管。持有数据库锁的事务在网络调用前结束。 [PostgreSQL SELECT 锁定子句](https://www.postgresql.org/docs/17/sql-select.html) |
| T3 派发 | 发送前重新验证计划、证据、权限、预算、接纳时限和租约。锁定任务当前计划指针，防止计划发布与派发许可并发通过。以 `LEASED`、当前未过期令牌和 `next_action=DISPATCH` 为条件，将消息切为 `RECONCILE`，Operation 进入 `IN_FLIGHT`，并在同一事务追加含新 `attempt_id` 的 `ATTEMPT_DISPATCHING` 事件。确认事务提交后才发 HTTP。每次写派发从 Operation 读取原 ID、key、指纹、参数及截止时间，关闭 HTTP 隐式重试。 |
| T4 结果 | 在 Runtime 的同一事务内核验当前租约和权威凭据，记录证据、操作状态、Result、事件和消息处置。已核实终态设为 `DONE`。超时或无终态凭据时记录观察，按预算回到 `READY/RECONCILE`，需要人工或条件不足时置 `PAUSED`。失去租约的响应可作为证据追加，当前状态由现任执行者或恢复流程重新验收。后续查询超时不覆盖既有终态，已知终态被撤销后只恢复对账。 |

**崩溃与重复消费。** T2 后、T3 前崩溃时，新租约可以继续首次派发。T3 提交后、结果落账前崩溃时，消息的下一步已经是 `RECONCILE`，先查 Sandbox。有效终态直接落账。仍为 `IN_PROGRESS` 或 `UNKNOWN` 时优先继续只读核查，只有符合 Sandbox 去重窗口、预算、当前授权与前置条件时，才允许安排同一绑定的新派发。重规划或授权失效使写派发暂停，已可能派发的操作仍可按权限对账。

租约令牌防止旧 Dispatcher 更新本地队列和结果投影。崩溃或线程停顿仍可能发生在持久化许可与 HTTP 发送之间。已释放的许可应视为可能发出的请求，计划变更后继续对账。Sandbox 的幂等绑定与截止时间限制外部重复效果。每次发送具有独立 `attempt_id`，同一消息可被多次领取。消息状态表示派发工作进度，Operation 状态表示当前业务结论。运行中变更操作结论与消息处置须使用同一事务，防止已确认终态仍留有可发送消息。

目标模型中的派发事件关联 `attempt_id`、发起执行的 `execution_id` 及适用的 `operation_id`。一次 ActionNode 执行可包含多个工具调用及多个 Operation Attempt，一个 Operation 也可有多次 Attempt。execution_id 与 attempt_id 不混用。Outbox 承载业务意图的可靠派发，Attempt 通过执行事件追踪。结果写回由执行引用定位原 Result。跨版本恢复仍按 `intent_key` 核验既有 Operation，并可引用通过重新验收的结果。若结果落账的事务响应丢失，先重读消息状态、操作结论和已有事件，再决定是否补记。单个事件序列的 `event_id` 用于排序和追踪。跨事务恢复以持久状态及显式关联为准。

## 5. Sandbox 写事务和可配置参数（M2 及后续）

1. **接纳。** 从可信身份得到实例和账户，校验请求字段及 RFC 8785 指纹。事务内竞争唯一绑定，核对 ID、key、指纹及截止时间。相同绑定复用，冲突拒绝。新绑定在唯一性竞争结束后复查接纳窗，满足时持久化为 `RESERVED`。Sandbox 从已校验的当前请求获得执行参数。崩溃后由匹配的 Gateway 重发补齐参数，内部扫描只封闭过期预留。
2. **执行或封闭。** 业务事务与到期封闭都锁定同一预留行。获得锁后重读状态，用数据库当前时钟复查截止时间。业务事务以条件更新或订单行锁检查前提，在同一事务提交订单变更、`COMMITTED` 和终态凭据。到期封闭在锁内确认未有提交后写 `CLOSED_NO_EFFECT`。原绑定和精简凭据按实验实例生命周期保留。
3. **查询。** 从主库读取提交视图。匹配的提交凭据支持 `COMMITTED`，已封闭的无副作用终态支持 `DEFINITELY_NOT_EXECUTED`。查无记录返回 `UNKNOWN`，原因可为 `NOT_FOUND`。已过期且查不到记录时继续保留未知。清理完整载荷后，订单 ID、结果版本、终态时间或封闭原因仍可作为精简凭据。

配置由各服务启动时读取并校验。以下为拟议配置项，可独立于数据库迁移调整。

| 配置项 | 建议默认 | 使用位置 |
| --- | --- | --- |
| `SANDBOX_MAX_ADMISSION_SECONDS` | 900 | Sandbox 校验新请求的最大接纳窗口。Gateway 与 Sandbox 使用相容配置，首次登记后固定 `dispatch_deadline`。 |
| `SANDBOX_FULL_RECEIPT_RETENTION_DAYS` | 7 | 写终态时以终态时间和截止时间中较晚者为基准计算并持久化 `receipt_retain_until`。清理前核对保留条件，保留绑定与终态。MVP 可先关闭自动清理，避免在开放调查仍需完整凭据时删除。 |
| `SANDBOX_LOCK_TIMEOUT_MS` | 1000，待负载测试 | Sandbox 接纳、业务执行和封闭事务在获取锁前以事务局部 `lock_timeout` 应用。锁等待超时后回滚，按现有证据处理结果。 [PostgreSQL lock_timeout](https://www.postgresql.org/docs/17/runtime-config-client.html#GUC-LOCK-TIMEOUT) |
| `OUTBOX_LEASE_SECONDS` | 30，待负载测试 | Runtime 配置领取租约。结合 HTTP 响应超时和落账余量设定，恢复时始终以当前令牌核验。 |

## 6. 未决问题与 MVP 影响

| 问题 | 是否阻碍 MVP |
| --- | --- |
| ActionNode 快照事务与迟到结果规则、ResultBlock / Artifact 物理结构、执行轮次排序、跨版本复用及证据引用约束 | **待单独评审。** 在实现持久化前确定。 |
| Ledger Diff 编码与重复提交识别、执行者失效判定、Checkpoint 重放与持久记录对齐 | **待确认。** 保留所需关联与恢复语义，按实际恢复用例评审。 |
| 如何确认重规划中的节点仍代表同一业务意图 | **阻碍自动写入。** MVP 须实现稳定意图引用与复用校验。取消订单可先从已有绑定或人工确认的独立意图入手。 |
| 到期预留何时封闭 | **阻碍到期后自动收敛。** MVP 可先使用 Sandbox 内的周期扫描，复用预留行锁。未接纳的过期操作按契约可保留未知。 |
| Sandbox 订单业务状态与取消规则 | **需要最小约定。** 草案采用 `OPEN → CANCELED` 和版本比较，其余状态可随场景扩展。 |
| 服务账号、身份作用域和重置 | **阻碍接入写操作。** MVP 须绑定可信实例及账户并分配最小权限，实验重置须切换实例作用域。 |
| 锁等待、租约、接纳窗口与调查预算的具体值 | **不阻碍起步。** 使用可配置默认值，以故障和并发测试定标。 |
| 完整凭据清理、证据 TTL 与人工审批界面 | **不阻碍核心链路。** 先保留完整凭据，按场景定义证据有效性和升级记录。 |

M1 先验收 Ledger OCC、唯一执行者、真实只读查询与动态调查；后续写恢复链路的验收重点包括 Operation 与 Outbox 登记中断、领取后崩溃、派发许可提交后崩溃、提交后响应丢失、旧租约迟到写回、重规划时保留原意图、同 key 异参数冲突，以及过期封闭与业务执行争抢同一行锁。测试需同时断言业务效果数量、凭据及 Runtime 的结果记录。

旧 DDL 仍记录原有作用域、引用、唯一性、Operation 与 Outbox 成对提交及状态字段约束。目标模型须在后续 Schema 评审中明确对应约束。发布 DAG、稳定意图分配、追加写入、Dispatcher 事务、状态迁移与 Sandbox 锁协议仍需实现，并以并发及崩溃测试验证。
