# PostgreSQL Schema 设计 v0.1

**状态**　迁移草案，待评审。M0 使用 PostgreSQL 17，应用目前只提供健康检查。本文对应 [初始迁移草案](../migrations/0001_initial_schema.sql) 和 [Sandbox 接口契约](SANDBOX_CONTRACT.md)。

## 1. 数据归属与最小模型

- `runtime` 保存任务、计划、执行结果、证据、操作意图与 Outbox。Runtime 和 Gateway 使用该边界内的数据库连接执行本地事务。Dispatcher 可以作为同一应用中的后台工作单元。
- `sandbox` 保存订单和权威操作绑定。Sandbox 经自己的连接写入，Gateway 通过认证的 HTTP 接口取得业务结果。两个 schema 可共用一个 PostgreSQL 数据库，各自拥有事务、数据库角色和数据所有权。跨边界使用业务标识，双方无需跨 schema 外键或共享事务。
- 迁移由独立所有者执行。实现前须配置独立 Runtime 和 Sandbox 登录角色，只授予各自 schema 的 `USAGE` 和所需表权限。Runtime 的证据、事件、调查条目和关联表按追加路径授权。Sandbox 身份字段应限制为插入和读取，更新权限限于终态和完整凭据字段。服务角色不拥有表，也没有对方的读写权限。迁移撤销 `PUBLIC` 的 schema 权限，具体登录角色和部署授权由环境配置。M0 的 Compose 数据库用户只用于本地引导，不能替代上述服务角色。

```mermaid
flowchart LR
    T["tasks"] --> P["plan_versions"]
    P --> N["plan_nodes"]
    N --> D["plan_node_dependencies"]
    N --> R["node_runs"]
    T --> O["operations"]
    N -.->|"同一任务内的 intent_key"| O
    O --> B["outbox_messages"]
    R --> H["execution_events"]
    O --> H
    R -->|"证据关联表"| E["evidence_records"]
    T --> C["investigation_cases"]
    C --> I["investigation_items"]
    I -->|"证据关联表"| E
    B -->|"Dispatcher 经 HTTP"| S["sandbox.operation_bindings"]
    S -->|"业务事务"| Q["sandbox.orders"]
```

## 2. 表、约束和主要查询

表名按上节 schema 归属。PK 与 UNIQUE 自带索引。表内跨任务关联使用复合 FK，未填写的可选引用可以为空。DDL 中列出了其余索引和字段检查。

| 表 | 主键、外键与唯一约束 | 主要查询和索引 |
| --- | --- | --- |
| `runtime.tasks` | PK `task_id`。当前计划以 `(task_id, current_plan_version_id)` 指向同任务计划，可在建任务时为空。 | 按任务 ID 读取并锁定当前计划指针。 |
| `runtime.plan_versions` | PK `(task_id, plan_version_id)`，FK 至任务，同任务 `version_no` 唯一。 | 按主键取快照，按版本序号取历史。 |
| `runtime.plan_nodes` | PK `(task_id, plan_version_id, plan_node_id)`，FK 至计划版本。写节点持有 `intent_key`，同版唯一。操作可在调度时登记，节点与操作以同一任务下的 `intent_key` 关联。 | 按版本加载节点，按版本和意图定位重规划后的写节点。 |
| `runtime.plan_node_dependencies` | PK 为任务、版本、前置节点、后继节点。两端复合 FK 限制在同一计划版本，CHECK 禁止自依赖。 | 主键走下游，反向索引查前置。 |
| `runtime.node_runs` | PK `node_run_id`，复合 FK 至计划节点，同节点的 `run_no` 唯一。额外的同任务唯一键用于约束证据关联和事件。 | 唯一索引按节点和 `run_no` 读取结果历史或最近一条。 |
| `runtime.operations` | PK `operation_id`，FK 至任务。同任务 `intent_key` 唯一，Sandbox 实例与账户内 `idempotency_key` 唯一。终态证据 FK 要求同任务且属于该操作。延迟 FK 要求提交时已存在对应的 Outbox。 | 按业务 ID、稳定意图或作用域与 key 读取绑定。 |
| `runtime.outbox_messages` | PK 同时为 FK `operation_id`，一项操作一条可恢复的派发记录。只有 `LEASED` 可以持有租约。终态消息随操作保留。 | 部分索引分别查到期可领取消息与过期租约。 |
| `runtime.execution_events` | PK `event_id`，关联任务，可引用同任务的执行结果、操作、调查案例与证据。部分唯一索引限制每个 `attempt_id` 只能有一条派发许可事件。 | 索引支持任务轨迹、节点执行轨迹、操作轨迹、尝试追踪和证据评估。 |
| `runtime.evidence_records` | PK `evidence_id`，FK 至任务及可选的同任务操作。额外唯一键支持同任务关联和操作终态的证据约束。 | 按证据 ID 或按任务和操作查来源。 |
| `runtime.node_run_evidence` | PK 为任务、执行结果、证据，两个复合 FK 限制在同任务。 | 取一条结果的全部证据，反向定位使用某条证据的结果。 |
| `runtime.investigation_cases` | PK `case_id`，FK 至任务及可选的同任务操作。 | 按任务和状态找待处理案例，按操作查恢复上下文。 |
| `runtime.investigation_items` | PK `item_id`，复合 FK 至同任务调查案例。 | 按案例、时间和 ID 读取调查序列。 |
| `runtime.investigation_item_evidence` | PK 为任务、调查条目、证据，两个复合 FK 限制在同任务。 | 从条目取证据，也可反查引用。 |
| `sandbox.orders` | PK 为实例、账户、订单 ID。正整数版本支持业务前提核验。 | 按作用域及订单 ID 锁定或条件更新。 |
| `sandbox.operation_bindings` | PK 为实例、账户、操作 ID，另对实例、账户、幂等键加 UNIQUE。CHECK 约束三种状态对应的终态字段。目标保留为身份字段，允许记录目标缺失的无副作用终态。 | 按操作 ID 对账，按 key 检查冲突。部分索引定位过期预留及可清理的完整凭据。 |

状态、标识、版本、时间与作用域使用明确列类型。JSONB 用于计划契约、动态影响、来源载荷、调查策略和事件细节。数据库检查 JSON 的外层形状，领域校验由对应服务执行。Skill 以仓库版本化文件提供，调查条目记录实际版本引用。升级由调查案例和追加事件承载，人工处置可用事件记录决策者、授权依据与范围。实际写入仍要通过 Runtime 授权。

### 调查账本写入职责

`investigation_cases` 与 `investigation_items` 是 Runtime 维护的持久化调查状态。Agent 通过 Ledger API 提交问题、假设、推断、结论建议和证据引用。Runtime 校验格式、权限、Task / Case 归属及引用，生成 ID 和时间戳，并在同一事务保存条目、证据关联与审计事件。工具原始返回及调用事件由 Gateway 捕获，Runtime 自动写入 `evidence_records` 和 `execution_events`。条目的 `observation` 可作为引用原始观察的摘要。Agent 仅经 API 读写账本，修订时追加记录。详见[调查账本](ARCHITECTURE.md#4-evidence--investigation-ledger)。

现有草案提供存储位置。以下是待实现约束：

- `investigation_items` 没有专用的提交者、来源类别或修订引用字段。Runtime 从受信调用上下文取得提交者身份，在关联案例的 `execution_events.actor_ref` 记录身份，通过 `details` 保存条目 ID、Agent 来源标记，以及适用的旧条目 ID 与修订原因。条目和事件同事务写入，读取时据此标注 Agent 判断。条目及修订关联由 API 校验，DDL 未强制每个条目存在对应事件，也未对 `details` 中的条目 ID 建立外键。
- 条目与证据的复合外键保证同一 Task。具体 Case 是否有权使用该证据，仍由 Runtime 按案例及调用方授权校验。
- **追加写入。** DDL 允许获授权的写入者更新或删除历史。Ledger API 须仅提供历史读取和追加，Runtime 服务角色仅获得历史表及关联表所需的 `SELECT` / `INSERT` 权限。案例当前状态可由 Runtime 更新，状态变化追加事件。
- **角色隔离。** Migration 创建两个 schema 并撤销 `PUBLIC` 权限。独立的 Runtime / Sandbox 登录角色、表级授权及迁移所有者仍待配置和验证。M0 Compose 数据库账号是开发引导账号。Agent 访问隔离还依赖应用只暴露授权 API 和 Gateway 工具，模型调用面无法取得数据库连接或凭据。

## 3. Plan Graph 和线性 Result Store

Plan Graph 是任务唯一的组织结构。发布新版本时，在一个事务内锁住任务行、核对预期当前版本、写入节点和依赖、校验候选 DAG、更新当前计划指针。数据库约束边的归属和自依赖，Runtime 负责拓扑校验。发布后计划内容作为快照保留。

Plan Node 的 `required_state` 描述执行所需的资源状态或主张，`preconditions` 记录执行前要验证的条件，`declared_effects` 记录可能影响的资源或状态。取消订单节点可声明需要 `ORD-42` 的当前状态和版本，前置条件为账户有权操作且版本匹配，可能影响订单状态及版本。Result 的 `observed_effects` 仅记录观测到的变化，例如 Sandbox 提交凭据证明订单版本从 7 到 8。未知结果应保留未知。空影响列表只表示当前记录没有观测到影响。

`node_runs` 是唯一 Result Store。每条 Result 持有 `task_id`、`plan_version_id`、`plan_node_id`，记录状态、输入输出引用、时间、观察到的影响和证据引用。同一节点可有多条 Result，一条代表一次步骤执行或经过验收的复用记录。一次节点执行可覆盖多次 HTTP Attempt。Runtime 在调度事务内锁定对应的 Plan Node 并串行分配 `run_no`。对账可更新同一执行的当前状态与证据，同时追加事件保留更正历史。读取最近执行后仍须验收状态和证据，才可作为依赖输入。

```sql
SELECT node_run_id, execution_status, input_ref, output_ref, observed_effects, finished_at
FROM runtime.node_runs
WHERE task_id = $1 AND plan_version_id = $2 AND plan_node_id = $3
ORDER BY run_no DESC
LIMIT 1;
```

移除 `LIMIT` 可查看节点的执行历史。以 `task_id` 和 `node_run_id` 查询 `node_run_evidence` 可取得该结果的证据引用。

重规划把有效的旧结果作为新节点的验收输入。需要保存复用时，在新版本下追加线性结果，复用事件记录源结果标识，复制对应证据关联。证据过期、撤销或冲突时，从证据关联定位受影响的 Result，再检查其所在计划的相关依赖。使用声明范围和已观察到的影响筛选待复核资源。证据评估用独立事件记录主张、用途、有效区间与规则版本。有效性和执行状态各自判定。

Agent 在重规划时提出复用已有业务意图。Runtime 核对稳定引用、作用域和已绑定的请求参数，为新意图分配并持久化 `intent_key`。调度与重规划均读取旧绑定。在旧节点改名、替换或移除时，Runtime 仍须保留该意图及待对账操作的关联，直到权威结果明确。真正新增业务意图须有独立授权。数据库唯一约束保护相同标识的并发登记。无法确认意图归属时暂停写入并继续核查。

## 4. Runtime Outbox 与 Dispatcher

| 边界 | 持久化及恢复语义 |
| --- | --- |
| T1 登记 | 在 Runtime 的同一事务中校验当前计划和业务授权，写入 `operations`、对应 `outbox_messages` 及登记事件。事件关联发起步骤的 `node_run_id`、授权主体与授权依据引用，供 Dispatcher 重启后复核。登记事务结果不明时，按原 `(task_id, intent_key)` 查询。命中既有操作时核对作用域、key、指纹和截止时间，复用原记录。只有确认尚无绑定才可完成首次登记。 |
| T2 领取 | Dispatcher 用短事务领取 `READY` 且已到 `available_at` 的消息。候选查询可用 `FOR UPDATE SKIP LOCKED`，更新为 `LEASED` 并写入每次领取专属的 `lease_token` 和过期时间。过期租约也可通过对应部分索引接管。持有数据库锁的事务在网络调用前结束。 [PostgreSQL SELECT 锁定子句](https://www.postgresql.org/docs/17/sql-select.html) |
| T3 派发 | 发送前重新验证计划、证据、权限、预算、接纳时限和租约。锁定任务当前计划指针，防止计划发布与派发许可并发通过。以 `LEASED`、当前未过期令牌和 `next_action=DISPATCH` 为条件，将消息切为 `RECONCILE`，Operation 进入 `IN_FLIGHT`，并在同一事务追加含新 `attempt_id` 的 `ATTEMPT_DISPATCHING` 事件。确认事务提交后才发 HTTP。每次写派发从 Operation 读取原 ID、key、指纹、参数及截止时间，关闭 HTTP 隐式重试。 |
| T4 结果 | 在 Runtime 的同一事务内核验当前租约和权威凭据，记录证据、操作状态、Result、事件和消息处置。已核实终态设为 `DONE`。超时或无终态凭据时记录观察，按预算回到 `READY/RECONCILE`，需要人工或条件不足时置 `PAUSED`。失去租约的响应可作为证据追加，当前状态由现任执行者或恢复流程重新验收。后续查询超时不覆盖既有终态，已知终态被撤销后只恢复对账。 |

**崩溃与重复消费。** T2 后、T3 前崩溃时，新租约可以继续首次派发。T3 提交后、结果落账前崩溃时，消息的下一步已经是 `RECONCILE`，先查 Sandbox。有效终态直接落账。仍为 `IN_PROGRESS` 或 `UNKNOWN` 时优先继续只读核查，只有符合 Sandbox 去重窗口、预算、当前授权与前置条件时，才允许安排同一绑定的新派发。重规划或授权失效使写派发暂停，已可能派发的操作仍可按权限对账。

租约令牌防止旧 Dispatcher 更新本地队列和结果投影。崩溃或线程停顿仍可能发生在持久化许可与 HTTP 发送之间。已释放的许可应视为可能发出的请求，计划变更后继续对账。Sandbox 的幂等绑定与截止时间限制外部重复效果。每次发送具有独立 `attempt_id`，同一消息可被多次领取。消息状态表示派发工作进度，Operation 状态表示当前业务结论。运行中变更操作结论与消息处置须使用同一事务，防止已确认终态仍留有可发送消息。

派发事件同时关联本次执行的 `node_run_id` 和 `operation_id`。结果写回通过该事件定位原执行记录。跨版本恢复时，由当前计划按 `intent_key` 关联既有操作，经重新验收后为新节点记录复用结果。若结果落账的事务响应丢失，先重读消息状态、操作结论和已有事件，再决定是否补记。单个事件序列的 `event_id` 用于排序和追踪。跨事务恢复以持久状态及显式关联为准。

## 5. Sandbox 事务和可配置参数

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
| 如何确认重规划中的节点仍代表同一业务意图 | **阻碍自动写入。** MVP 须实现稳定意图引用与复用校验。取消订单可先从已有绑定或人工确认的独立意图入手。 |
| 到期预留何时封闭 | **阻碍到期后自动收敛。** MVP 可先使用 Sandbox 内的周期扫描，复用预留行锁。未接纳的过期操作按契约可保留未知。 |
| Sandbox 订单业务状态与取消规则 | **需要最小约定。** 草案采用 `OPEN → CANCELED` 和版本比较，其余状态可随场景扩展。 |
| 服务账号、身份作用域和重置 | **阻碍接入写操作。** MVP 须绑定可信实例及账户并分配最小权限，实验重置须切换实例作用域。 |
| 锁等待、租约、接纳窗口与调查预算的具体值 | **不阻碍起步。** 使用可配置默认值，以故障和并发测试定标。 |
| 完整凭据清理、证据 TTL 与人工审批界面 | **不阻碍核心链路。** 先保留完整凭据，按场景定义证据有效性和升级记录。 |

首条链路的验收重点包括 Operation 与 Outbox 登记中断、领取后崩溃、派发许可提交后崩溃、提交后响应丢失、旧租约迟到写回、重规划时保留原意图、同 key 异参数冲突，以及过期封闭与业务执行争抢同一行锁。测试需同时断言业务效果数量、凭据及 Runtime 的结果记录。

DDL 约束覆盖作用域、引用、唯一性、Operation 与 Outbox 成对提交及状态字段形状。发布 DAG、稳定意图分配、追加写入、Dispatcher 事务、状态迁移与 Sandbox 锁协议须由服务实现并以并发及崩溃测试验证。Schema 草案未执行。
