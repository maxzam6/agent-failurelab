# PostgreSQL Schema 设计 v0.1

**Task 009 实现基线。** Runtime 使用 PostgreSQL 17、SQLAlchemy 2.x、psycopg 3 和 Alembic。八张业务表位于 `runtime` schema；Alembic 自有版本表不属于业务实体。LangGraph Checkpoint 使用独立 Backend，本次未实现。Runtime 的 Operation、Outbox 和 Sandbox 运维写入留在 M2。

正式迁移：[0001_runtime.py](../migrations/versions/0001_runtime.py) 与固定 [SQL 快照](../migrations/versions/0001_runtime.sql)。[旧稿](../migrations/archive/0001_initial_schema.sql.txt)只作历史参考，未被迁移加载。DRAFT 依赖删除通过[前向迁移](../migrations/versions/0002_draft_dependency_delete.py)启用。

## 1. 实体关系

```mermaid
erDiagram
    tasks ||--o{ plan_versions : versions
    plan_versions ||--o{ action_nodes : defines
    plan_versions ||--o{ action_node_dependencies : edges
    action_nodes ||--o{ action_node_dependencies : endpoints
    action_nodes ||--|| action_ledgers : owns
    action_ledgers ||--o{ ledger_revisions : revisions
    action_nodes ||--o{ result_blocks : executions
    result_blocks ||--o{ artifacts : produces
    result_blocks ||--o{ ledger_revisions : updates
```

一个 ActionNode 只属于一个版本，跨版本不共享节点或 Ledger。任务归属由 PlanVersion 推导。ResultBlock 即一轮 Execution，不额外建 executions。Artifact 的任务与行动归属沿 ResultBlock → ActionNode → PlanVersion 查询。

## 2. 八张表与约束

| 表 | 主要字段与键 | 约束与索引 |
| --- | --- | --- |
| tasks | task_id PK，requested_by，objective，created_at | 不保存当前版本指针。Runtime 用可信 actor_id 校验任务归属。 |
| plan_versions | plan_version_id PK，task_id FK，version_no，status，created_at | (task_id, version_no) 唯一，version_no > 0；DRAFT / ACTIVE / SUPERSEDED；task_id 在 ACTIVE 条件下部分唯一。 |
| action_nodes | action_node_id PK，plan_version_id FK，行动定义；current_status_snapshot、latest_execution_id、snapshot_updated_at、status_summary；active_execution_id、writer_token、lease_expires_at、lease_generation | 不保存 task_id、ledger_id、latest_result_block_id；(plan_version_id, action_node_id) 复合唯一支持依赖外键；两个执行指针以 (action_node_id, execution_id) 复合 FK 保证同一行动；租约字段全空或全部有值，generation 非负。 |
| action_node_dependencies | (plan_version_id, action_node_id, depends_on_id) PK | 两个复合 FK 保证同版本端点；禁止自依赖；索引 (plan_version_id, depends_on_id) 支持反向查依赖。DRAFT 可新增、删除。ACTIVE 和 SUPERSEDED 的依赖边保持不可变。 |
| action_ledgers | action_node_id PK/FK，revision，items JSONB，updated_at | revision >= 0，items 为数组；行动初始化事务创建唯一空账本，revision=0。不额外建 LedgerItem 表。 |
| ledger_revisions | (action_node_id, revision) PK，update_id UNIQUE，execution_id，base_revision，request_payload、diff、items、artifact_refs JSONB，modified_by，created_at | revision=base_revision+1；复合 FK 确保执行属于本行动；历史禁止 UPDATE / DELETE。items 是当次成功快照，用于重试返回原结果。 |
| result_blocks | execution_id PK，action_node_id FK，execution_no，execution_status，input_refs、output_refs、observed_effects JSONB，started_at、completed_at、end_reason、status_summary | (action_node_id, execution_no) 唯一；每行动最多一个 completed_at 为空的执行；(action_node_id, execution_id) 唯一支持复合 FK。终结后禁止 UPDATE，所有执行禁止 DELETE。 |
| artifacts | artifact_id PK，execution_id FK，artifact_type、source、producer_id、producer_kind、created_at、content JSONB、references JSONB、supersedes_artifact_id FK | 八类产物与产生者 CHECK，references 数组 CHECK；(execution_id, created_at, artifact_id) 查询索引；禁止 UPDATE / DELETE。引用数组无中间表，由 Runtime 验证存在且同任务。 |

ActionStatus 为 READY、RUNNING、PAUSED、SUCCEEDED、FAILED、UNKNOWN、BLOCKED。ExecutionStatus 为 RUNNING、SUCCEEDED、FAILED、UNKNOWN，两者为独立类型；本轮主动让出由 end_reason=YIELDED 表示，行动投影为 PAUSED。一般终结用 COMPLETED；它表示本轮结束，不自动等于执行成功。

删除采用 RESTRICT / NO ACTION；不级联删除审计历史。发布计划的定义由触发器保护，发布前服务拓扑校验，数据库发布触发器另行检查环。行动定义变更与发布竞争同一 PlanVersion 行锁。状态快照及租约字段可独立更新。

## 3. 函数依赖、候选键与范式

| 表 | 主要函数依赖与候选键 | 分析 |
| --- | --- | --- |
| tasks | task_id → 其余字段 | 关系字段满足 BCNF。 |
| plan_versions | plan_version_id → 全行；(task_id, version_no) → 全行 | 两组候选键。ACTIVE 的 task_id 唯一只在部分集合成立，不是整表候选键。 |
| action_nodes | action_node_id → 定义、版本、快照与租约 | action_node_id 是候选键；复合唯一是超键。任务由版本关联推导，未冗余保存。 |
| action_node_dependencies | 三列复合 PK 唯一标识边 | 物理表包含端点 → plan_version_id 的冗余依赖，严格说不满足 BCNF；保留版本列用于两个复合 FK，在数据库强制同版本依赖。业务边的最小候选键是两个全局节点 ID。 |
| action_ledgers | action_node_id → revision、items、时间 | 行动即账本标识；items 是聚合文档，JSON 内部不声称具有关系范式。 |
| ledger_revisions | update_id → 全行；(action_node_id, revision) → 全行 | 两组候选键。base_revision 由 revision 减一得到，是用于 CHECK 的显式派生值；execution_id 可推导行动归属；保留行动列用于版本唯一与复合 FK，存在受约束冗余。request_payload、items 是不可变请求／结果凭据，不作为可独立更新的业务副本。 |
| result_blocks | execution_id → 全行；(action_node_id, execution_no) → 全行 | 两组候选键，关系字段满足 BCNF；不保存 task_id、plan_version_id。 |
| artifacts | artifact_id → 全行；execution_id 推导行动与任务 | 不保存派生归属；关系字段满足 BCNF，JSON 载荷按契约验证。 |

ActionNode 快照是有意保留的物化投影；权威执行历史在 ResultBlock。对所有表不笼统声称完全范式化：复合外键、JSON 聚合和幂等凭据分别有明确用途。

## 4. 事务与并发

所有服务调用在独立 Session / PostgreSQL 事务中完成，Repository 不 commit。异步接口通过工作线程调用同步 psycopg；锁内不做 HTTP / LLM 调用。数据库时间使用 clock_timestamp()。

- **创建版本与发布**：锁 Task 行协调 version_no 和 ACTIVE 交接；发布时锁目标版本、检查 DAG，在同事务将原 ACTIVE 变为 SUPERSEDED 并激活新版本。部分唯一索引作为最终防线。
- **删除草案依赖**：服务锁定 PlanVersion，校验任务归属及 DRAFT 状态后按复合键删除。存在返回 `True`，已不存在返回 `False`。直接 SQL 删除由触发器锁定同一 PlanVersion 并重新核验状态。
- **创建行动**：锁 DRAFT 版本，登记 ActionNode 和 revision=0 的空 Ledger，同事务返回。数据库外键和唯一键提供最多一份账本；必须有账本的初始化要求由此服务事务保证。
- **开始执行**：对计划版本取共享行锁确认 ACTIVE，再锁行动行确认没有未结束执行，分配下一 execution_no，创建 ResultBlock，登记执行者、随机 writer_token、递增 lease_generation 和数据库时间租约，投影为 RUNNING。
- **接管**：锁行动，确认原执行未结束且租约已过期，沿用 execution_id，换 token 并递增 generation。续租只允许尚有效的原令牌；过期不得复活旧令牌。
- **Ledger 更新**：按 update_id 取得事务级 advisory lock，再锁行动；校验任务身份、执行绑定和幂等请求。新请求另校验 token、generation、租约及 expected_revision，验证引用，原子更新 Ledger 和追加 Revision。最终写入边界再次检查租约。冲突抛出明确异常，事务整体回滚。
- **追加 Artifact**：校验执行者、归属、可信 producer_id / producer_kind 和引用，同事务追加。created_at 为数据库入库时间，来源事件时间放入 content。Agent 判断不因此成为外部权威事实。
- **结束／验收**：锁行动并校验有效令牌，结束本轮、保存执行结果、更新行动投影、释放写入权在一个事务完成。`accept_result()` 委托给 `finish_execution()`，只持久化调用方提供的结果，不验证证据是否充分、Agent 结论是否正确或外部业务目标是否达成。数据库提交成功只确认结果已落账。数据库时钟回拨时，结束时间以下限 started_at 记录。响应丢失后通过 execution_id 查询结果，不强行再次结束。
- **快照重建**：任务所有者通过维护接口锁行动，按最大 execution_no 重建状态、来源与摘要，保留现有租约；它不修改 Ledger 和历史。没有执行时为 READY。重建不接受调用者提供状态，因此旧结果不能覆盖新轮次。

## 5. OCC、Diff 与幂等结果

expected_revision 是严格非负整数。成功只增加一次。Runtime 按稳定 item_id 计算结构 Diff（added、removed、changed 的 before/after、order），不推断语义合并；当前 Runtime 接口接受候选完整 items。M1.3 的 LLM 提案将采用 Patch / Diff，再由可信编排层基于已核验 revision 构造候选 items。编排适配待实现，冲突后由 Agent 重读并重新决策。

update_id 在 Runtime 全局唯一。请求凭据包含行动、执行、expected_revision、完整 items 和额外引用，不含可续租／替换的 token。相同 update_id、相同内容且同一可信修改者，返回原成功 revision、items、updated_at，即使之后 Ledger 已继续推进。不同内容拒绝；请求成功但响应丢失不会再应用 Diff。成功凭据的只读确认可在原租约过期后返回，但不会恢复旧执行者写入权。未成功的请求重试仍须当前有效租约。

租约用于排除旧执行者，OCC 用于防止过期工作副本覆盖，两者独立。旧令牌不能写 Ledger、Artifact、结束结果或续租。数据库行锁序列化写入和接管；有效性以锁内数据库时间检查为准，不声称事务提交与墙钟到期恰好同时。数据库墙钟回拨可能推迟接管，接管后旧令牌仍会被拒绝。

## 6. 验证与边界

集成测试每次在显式指定的本地 *_test 数据库服务上创建独立空库，运行正式迁移两次，覆盖约束、并发、断连、幂等和接管。未使用 SQLite。[运行说明](../migrations/README.md)。迁移部署使用事务锁及 Alembic 版本表；不支持破坏性 downgrade，后续升级使用评审后的前向迁移。

Runtime 当前按 Task.requested_by 实施最小访问隔离；actor_id 与 producer_kind 必须由可信应用入口注入，尚无 HTTP 认证服务和数据库服务角色部署。Agent 不持有数据库凭据。直接数据库超级用户能绕过业务服务，不能将本次实现解读为对数据库管理员的隔离保证。引用数组的同任务校验和 Ledger／Revision 原子协议由 Runtime 执行，SQL 触发器不替代该入口。

Checkpoint Backend、真实 LLM、工具 HTTP 查询、完整权限预算策略、Task API、M2 Operation / Outbox 均未实现。启动和接管响应丢失的处理见[故障模型](FAILURE_MODEL.md#m1-租约响应丢失)。崩溃后恢复编排仍需后续 Checkpoint 集成。表结构已支持数据库层执行接管，不代表 Agent 恢复闭环已经完成。

Task Pause Snapshot 只定义不可变清单和引用，目前无 PauseSnapshot 表或 Checkpoint 数据库。跨 Agent 一致性、快照保存与 Event Cursor 的物理实现待评审。外部变化通知同样只定义逻辑契约。详见[架构文档](ARCHITECTURE.md#7-人工-task-pause-与-pause-snapshot)。

### Sandbox 数据边界

Exchange Infrastructure Sandbox 的业务数据使用独立的 `sandbox` schema、访问角色和事务。开发环境可共用 PostgreSQL 17 实例。Runtime 保存意图、派发与观察，Sandbox 持有外部环境状态及 M2 操作绑定和权威凭据。两个域可以分别有 `operations`，两域通过 HTTP 契约对账，禁止跨域外键、共享 ORM、读取对方表和联合事务。Runtime 八表与既有 Migration 不变。Sandbox 的逻辑实体和物理布局待后续实现评审。 [Sandbox 设计](SANDBOX_DESIGN.md)

## 7. Task 009 实测记录

在独立容器 PostgreSQL 17.11 上运行完整测试，41 passed，无跳过、无失败。覆盖首次建库迁移与重复升级、数据库约束、DAG、并发发布、OCC、幂等原结果回读、提交后丢失响应、Ledger UPDATE 后连接被终止的整体回滚、租约过期、接管 fencing、不同 ActionNode 独立锁、历史不可覆盖和快照重建。Ruff、格式、ty、锁文件检查及 alembic check 通过。测试不证明真实 LLM 或 Checkpoint 恢复已经实现。
