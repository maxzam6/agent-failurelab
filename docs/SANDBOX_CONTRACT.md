# Exchange Infrastructure Sandbox 接口契约 v0.1

默认应用提供六个只读观察接口。Stage 1 在单独的测试应用加入部署回切与权威查询。第 1–4 节保留后续 Gateway 与 Runtime 的接口设计。Stage 1 的实际请求和验收方式见本文末尾。领域模型见 [Sandbox 设计](SANDBOX_DESIGN.md)。

## M1.3 只读调查 API

六个 Tool 均由 Gateway 绑定至 Sandbox 的固定 HTTP 路径。Sandbox 校验调用身份及目标资源范围。分页游标与查询范围绑定，列表和时间区间设上限，具体默认值待实现时定标。

| Tool | HTTP 接口与参数 | 结果与证据边界 |
| --- | --- | --- |
| `list_active_alerts` | `GET /v1/alerts?status=ACTIVE`，可按 `service_id` 过滤及分页 | 告警 ID、服务、规则、严重度、触发时间及生命周期状态。仅覆盖当前读取范围的活动告警。 |
| `get_service_health` | `GET /v1/services/{service_id}/health` | 服务健康、状态更新时间、当前部署 ID、版本和服务 generation。对 Projection 服务还返回已应用进度、水位更新时间等可用指标。 |
| `query_service_logs` | `GET /v1/services/{service_id}/logs`，固定起止时间，可按级别及部署 ID 过滤，支持分页 | 日志 ID、部署、事件时间、级别、错误码及关联信息。明确时间覆盖范围、是否截断及下一页；空结果只说明所查范围内没有匹配日志。 |
| `get_deployment_history` | `GET /v1/services/{service_id}/deployments`，支持分页 | 部署历史、版本、状态和生效时间。返回同次读取的当前部署 ID 与服务 generation，不能以列表最新一行推断活跃版本。 |
| `get_consumer_group_metrics` | `GET /v1/consumer-groups/{group_id}/metrics`，可按 topic 和 partition 过滤，支持分页 | Topic、分区、High Watermark、Committed Offset、计算出的 Lag 和各自源版本或时间。两种位置须来自同一次一致读取，缺一时标明不可计算，不以零填补。 |
| `get_service_dependencies` | `GET /v1/services/{service_id}/dependencies`，支持分页 | 带方向的直接依赖、关系类型和版本或更新时间。明确返回范围，不将直接依赖冒充完整拓扑。 |

每个响应提供 `source`、相关资源标识、`observed_at`，以及适用的源记录版本或 `data_as_of`。列表明确范围、完整性和分页信息，跨请求或分页的结果不声明共享同一快照。HTTP `200` 表示查询成功，证据能否支持某个判断还取决于来源、时间和覆盖范围。未知资源、权限不足、无效参数与基础设施不可用区分处理；服务不可用不能伪装为正常空结果。错误不暴露未授权资源。

## 1. 提交操作

`POST /v1/operations` 接收一个运维意图。M2 首个操作为 `ROLLBACK_DEPLOYMENT`。

| 请求字段 | 语义 |
| --- | --- |
| `operation_id` | Gateway 在首次派发前通过 Runtime 登记的业务意图标识。暂定使用 UUID。同一意图跨尝试、检查点回放和重规划复用此标识。 |
| `idempotency_key` | 同一 Sandbox 实例及已认证运维作用域内唯一的幂等键。作用域由 Sandbox 从可信身份上下文取得，幂等约束覆盖其全部资源和操作类型。 |
| `payload_hash` | 业务请求的指纹。暂定对包含 `operation_type`、`target_resource` 和 `parameters` 的 JSON 对象应用 RFC 8785，再对 UTF-8 字节计算 SHA-256，编码为小写十六进制。Sandbox 按接口版本和字段契约校验并重算，拒绝指纹不符或有歧义的载荷。 [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785) |
| `target_resource` | 资源类型及标识，例如 `{"type":"service","id":"order-event-consumer"}`。Sandbox 核验资源归属。 |
| `operation_type` | 操作类型，M2 支持 `ROLLBACK_DEPLOYMENT`。 |
| `parameters` | 回滚参数至少包括 `expected_current_deployment_id`、`target_deployment_id` 和 `expected_generation`。部署 ID 均属于目标服务。 |
| `dispatch_deadline` | UTC 绝对时间，限制 Sandbox 最迟何时可以进入业务执行阶段。Gateway 首次登记时固定该字段，所有重发沿用。Sandbox 校验允许的最大时间窗，使用数据库当前时钟判定。暂定最大窗口为 15 分钟，具体值待定标。 |

回滚业务事务先锁定操作预留，再锁定目标服务。取得业务锁后校验当前部署 ID、服务 generation、当前部署的可回滚状态、目标部署归属及可回滚资格。所有会影响这些前提的更新须与同一服务锁协调。当前部署和目标部署须不同。目标版本以目标部署记录为准，按确定性策略校验。条件成立时切换当前部署、递增 generation 并记录部署状态变化。整个变更与终态凭据原子提交。读接口曾返回的状态和 generation 不替代上述事务内检查。

每次实际发送在 Gateway 侧对应独立的 `attempt_id`，暂定通过 `X-Attempt-Id` 传递用于追踪。Attempt 由 Runtime / Gateway 管理，Sandbox 只保存权威操作绑定和结果。`attempt_id` 不参与业务指纹和去重。业务身份绑定包含作用域、`operation_id`、`idempotency_key`、`payload_hash` 和 `dispatch_deadline`，其中截止时间单独比较。Gateway 应关闭会隐式重发写请求的 HTTP 客户端行为，每次重发都经过 Runtime 策略并登记新尝试。

| 场景 | Sandbox 行为 | Gateway 行为 |
| --- | --- | --- |
| 第一次提交 | 校验授权、指纹和接纳时限。持久化预留后，在业务事务中执行并记录终态。首次成功可返回 HTTP `201` 和 `COMMITTED` 凭据。 | 只在回执与已登记身份匹配且证明提交时确认成功。 |
| 相同请求重复提交 | 命中完全相同的身份绑定。已提交则返回 HTTP `200` 和原凭据。已有终态拒绝则返回原结果。已预留且仍可执行时，可在串行化边界内完成同一操作。 | 复用原业务结果。每次实际重发沿用原业务身份，登记新的 `attempt_id`。 |
| 相同请求并发提交 | 预留阶段以唯一性裁定同一绑定，执行阶段锁定同一预留记录。调用者可短暂等待已提交结果，或在确认已接纳后返回 HTTP `202` 和 `IN_PROGRESS`。 | 查询原操作。无新证据时避免在处理中反复提交。 |
| 相同幂等键但参数不同 | 对通过载荷校验的请求，如果 key 已绑定到不同指纹，返回 HTTP `409` 和 `CONFLICT`，记录冲突，保留原绑定及其结果。同一 ID 绑定到不同 key、同一 key 绑定到不同 ID，或同一绑定变更截止时间，按同一规则处理。 | 核验原登记，暂停有争议的写入。原操作已确认的结果可继续按其有效凭据判定。 |
| 服务提交成功但响应丢失 | 部署变更、终态和提交凭据已同时提交。原结果可按操作标识查询。 | 记录当前尝试缺少响应，保留操作 `UNKNOWN`，通过查询恢复。 |

输入无效、未授权、超过接纳时限和服务不可用分别使用相应 HTTP 错误响应，暂定包括 `422`、`401/403`、`410` 和 `503`。HTTP 状态描述本次请求处理。一个拒绝响应若只证明当前请求被拒绝，旧尝试的业务结果仍需对账。已存在终态时，匹配请求可读取原凭据，即使执行时限已过。

## 2. 查询操作

`GET /v1/operations/{operation_id}` 按已认证作用域从 PostgreSQL 主库读取一次一致的已提交视图。查询只读。成功完成查询时以 HTTP `200` 返回结构化判定，包含 `status`、`operation_id`、`observed_at`，以及可得的绑定、原因和证据。终态凭据至少带操作标识、目标、操作类型、key、指纹、截止时间和终态时间。Gateway 与本地意图核对这些字段。HTTP `200` 本身只表明查询有响应。 [HTTP 语义](https://www.rfc-editor.org/rfc/rfc9110.html)

| 查询结果 | 成立所需证据 | Gateway 处置 |
| --- | --- | --- |
| `COMMITTED` | 权威视图可读到与绑定匹配的提交凭据，该凭据与部署变更在同一事务提交。凭据包含服务 ID、变更前后的部署 ID、新 generation 和终态记录时间或可核验的结果引用。 | 补记原 Operation 为 `COMMITTED`。凭据证明回滚曾提交。通过只读接口复查当前部署、健康、消费进度、Lag 趋势和下游投影后，再判断是否恢复。 |
| `IN_PROGRESS` | 已读取匹配的持久预留，仍在接纳时限内，尚未看到终态。表示 Sandbox 已接纳，可能在执行、等待执行权或等待恢复。 | 在预算内继续查询。确认需要接管且满足重发条件时，允许同一意图重发。 |
| `DEFINITELY_NOT_EXECUTED` | 权威记录含已提交的无副作用终态 `CLOSED_NO_EFFECT` 和封闭原因。封闭与业务执行串行化，之后该身份的旧请求均无法提交。 | 终结原 Operation。相同身份的后续提交只读回终态。任何后续业务动作需要独立授权与新操作标识。 |
| `UNKNOWN` | 缺少足以证明其他状态的持久记录。例如查询无匹配记录（`reason=NOT_FOUND`），预留过期但尚未封闭，或结果存储暂不可用。查询失败时由 Gateway 归入未知。 | 保留未知，继续只读核查。仅在有效的 Sandbox 去重契约和 Runtime 授权覆盖时考虑同一意图重发。 |
| `CONFLICT` | Sandbox 发现同一操作的权威绑定或终态凭据互不一致。Gateway 发现查询凭据与其持久化意图不匹配时，也记录冲突证据。 | 暂停受影响的写入，保留冲突双方。权威冲突无法解消时升级。一次冲突提交本身只说明本次请求与已有绑定不一致。 |

`NOT_FOUND` 只证明该查询视图中没有匹配记录。旧请求可能仍在传输，或接纳事务尚未提交。即使过了截止时间，缺少封闭记录时查询仍可返回 `UNKNOWN`。一次数据库事务回滚只能说明对应事务未提交，还须排除其他已派发请求之后提交，才能对整个 Operation 给出确定否定。

## 3. 幂等性、事务与重启

### 接纳与执行

1. **接纳事务。** 同一作用域内分别约束 `operation_id` 和 `idempotency_key` 唯一。并发竞争先收敛到唯一绑定，再核对身份字段。新请求在实际接纳时校验截止时间，提交不可变的身份绑定及 `RESERVED` 状态。持久预留表示已接纳，业务效果仍待确认。
2. **业务事务。** 暂定在 PostgreSQL 默认的 `READ COMMITTED` 隔离级别下锁住已提交的预留记录，取得锁后重新读取绑定和状态。若已存在匹配终态，直接返回原结果。对仍为 `RESERVED` 的操作，先检查执行窗口，随后取得所有业务锁并完成前置条件校验后，在首次部署变更前再次读取数据库当前时钟。只有当前时间严格早于 `dispatch_deadline` 才能开始部署变更。等待任何相关锁或校验前置条件耗尽窗口时，按到期封闭规则处理。满足条件时，同事务提交部署变更并记录 `COMMITTED`、原业务结果和去重凭据。若前提确定不成立，则在同一把预留行锁下记录 `CLOSED_NO_EFFECT`，此身份此后封闭。若事务回滚，部署变更和终态一起回滚，已提交的预留可供恢复。响应只在终态提交得到确认后宣告终态。 [PostgreSQL 事务隔离](https://www.postgresql.org/docs/17/transaction-iso.html) · [行级锁](https://www.postgresql.org/docs/17/explicit-locking.html) · [数据库时间函数](https://www.postgresql.org/docs/17/functions-datetime.html)
3. **到期封闭。** 已通过最终时间检查并进入业务阶段的事务可能跨过截止时间提交。截止时间约束变更的开始，查询仍以已提交终态为准。Sandbox 内部处理到期预留时必须锁定与业务执行相同的预留行，重新读取终态和时钟。若先前事务提交，则保留其 `COMMITTED`。若仍为预留且已过期，则提交 `CLOSED_NO_EFFECT`。排队的旧请求获得锁后必须重查状态和截止时间。过期且无预留的请求不能新建预留。

### 恢复与保留

- **Sandbox 进程重启。** 从数据库读取预留和终态。同一绑定仍在执行窗口内时，匹配的重发可在行锁下接续未完成的预留。到期预留按封闭规则处理。
- **PostgreSQL 重启。** 恢复读写后以已提交记录为准。Gateway 若在提交确认前断连，先通过 Runtime 核查持久化的操作账本，再查询 Sandbox。数据库不可用或已知存在数据丢失、从旧备份恢复时，暂停新写入，待身份绑定和权威结果能重新核验后再放行。
- **完整凭据保留期。** 暂定从终态落账与截止时间两者中较晚的一刻起，至少保留完整结果 7 天。未封闭的预留和未解决的恢复案例继续保留所需记录。
- **过期与迟到请求。** v0.1 在同一实验实例生命周期内保留精简的唯一身份绑定和终态凭据，包括指纹、截止时间和结果摘要或封闭原因。超过截止时间才进入执行校验的请求可读取已有结果，无法进入业务执行阶段。完整结果清理后，若凭据仍足以证明提交，可返回 `COMMITTED` 并标明完整结果不可用。旧 key 不能重新绑定。重置实验时应轮换经认证的实例作用域，使旧实例的请求无法进入新作用域。

在可靠持久化、统一写入入口和上述保留条件成立时，Sandbox 可约束一个操作绑定最多产生一次已提交业务效果，并提供可核验的终态凭据。截止时间判定依赖可信的数据库时钟。发现时钟异常时暂停新的业务执行。能否完成取决于可用性、预算和接纳时限。外部系统的原子去重、并发行为、保留期和权威查询能力需逐个验证。

## 4. 七个故障注入位置

以下围绕 `ROLLBACK_DEPLOYMENT` 注入七个故障窗口。表中 Operation 状态以 Gateway 在故障后通过 Runtime 的持久记录及 Sandbox 的权威凭据能够核实的信息为准。注入器掌握的真值只进入评估。未形成外部派发许可时，Runtime 持久化的未派发边界可作为证据。许可一旦发出，恢复时应视为可能已发送。

| 位置 | 系统已知 | 仍未知 | Operation 状态 | 可查询的证据 | 安全恢复 | 是否允许重新发送 |
| --- | --- | --- | --- | --- | --- | --- |
| 1. Runtime 持久化操作意图之前 | 节点已提出回滚意图，派发须等 Runtime 同事务登记 Operation 和 Outbox。 | 崩溃边界附近本地提交是否成功，须在恢复后检查。 | 确认无登记时尚无 Operation。查到登记则按实际记录处理。 | 节点与意图的稳定关联、Runtime 操作账本和派发事件。 | 查询原绑定，无记录且确认无派发许可时可登记。 | 此时无请求可重发。完成登记和授权后可首次发送。 |
| 2. 意图已持久化，尚未发送 | 操作绑定已保存。若查到尝试仍为 `PREPARED` 且未释放派发许可，可证实未派发。 | 若派发许可已持久化，恢复端可能无法知道网络发送是否开始。 | 可证明未派发时为 `REGISTERED`。已进入不确定派发窗口时为 `UNKNOWN`。 | 尝试事件、派发许可及其归属版本、本地事务记录。 | 核对并接管未发送尝试。许可已释放时走对账路径。 | 可证明未发时允许首次发送。否则仅按未知状态的重发规则。 |
| 3. 请求已发送，Sandbox 尚未收到 | Gateway 有派发记录，可能超时。注入器知道尚未到达。 | 请求会否晚到，是否已有另一次同意图请求被接纳。 | 等待时 `IN_FLIGHT`，超时或重启后证据不足时 `UNKNOWN`。 | Gateway 派发事件、链路观察、权威查询。查无记录仍为未知。 | 查询原 ID，等待结果或记录无法判定。 | 只在同一绑定仍处于安全重发窗口且获授权时允许。 |
| 4. Sandbox 已收到，数据库事务尚未提交 | 注入器知道已到达。Gateway 可能只看到超时，或通过查询看到已提交预留。 | 业务事务是否会提交、回滚，或由后续尝试接续。 | 匹配 `IN_PROGRESS` 证据有效时为 `IN_FLIGHT`。否则在结果缺失时为 `UNKNOWN`。 | Sandbox 预留及终态、数据库提交记录、关联日志。 | 优先查询并等待原事务。回滚后可核查预留是否可接续。 | 通常等待。符合去重契约及执行窗口时可受控重发，由行锁串行化。 |
| 5. 回滚事务已提交，HTTP 响应丢失 | 注入器知道业务已提交。Gateway 只有派发记录，响应可能丢失。 | Gateway 尚不知指定回滚是否已经提交。 | 对账前为 `IN_FLIGHT` 或超时后的 `UNKNOWN`，匹配凭据后为 `COMMITTED`。 | 主库中匹配的提交凭据与部署切换结果。 | 查询原 ID，补记原结果，另查当前部署和恢复指标。 | 确认提交后直接复用。证据暂不可得时，仅在契约覆盖的窗口内允许同一绑定重发。 |
| 6. Gateway 已收响应，尚未持久化结果 | Sandbox 可能已记录终态。Gateway 进程活着时可看到响应，恢复端只能依赖持久记录。 | 响应和结果是否在崩溃前成功落账，原响应证明了什么。 | 已核验并落账的终态优先。缺少持久证据时为 `UNKNOWN`。 | Gateway 事件与回执、Sandbox 按 ID 查询的凭据。 | 检查本地落账。验证仍可取得的回执或重新查询，并幂等补记。 | 核验出终态后直接使用。其余按未知状态规则，不凭收到过响应而重发。 |
| 7. 恢复和结果核实再次故障 | 可读到此前持久化的操作状态、已用预算及恢复动作。 | 最近查询或受控重发的结果是否落账，原权威证据是否仍适用。 | 保留已证实的终态。最新派发未查清时保持 `UNKNOWN`，有有效接纳证据时可为 `IN_FLIGHT`。 | 检查点、账本、证据版本、恢复尝试与 Sandbox 终态。 | 从持久点继续，对账已派发恢复动作，复用有效证据和剩余预算。 | 只读查询可按预算重试。写入按原操作的绑定、时限与当前授权重新裁定。 |

## 5. 待确认项

- 15 分钟最大接纳窗口、7 天完整凭据保留期，以及精简终态与实验重置的保留策略。
- 到期预留的封闭触发方式、事务和锁等待上限、时钟异常的暂停条件。
- 回滚资格的具体状态及授权策略、证据留存方式。
- 凭据完整性、权限作用域与实验身份轮换的具体实现。

节点、操作与尝试的关系见[执行状态图](ARCHITECTURE.md#3-执行状态图)。九类故障及验收原则见[故障模型](FAILURE_MODEL.md)。

## Stage 1 实际接口

`tests/sandbox_write_fixture.py` 中的 `create_test_app` 接收显式 test DB URL、环境 ID 和两份不同的凭据。数据库必须是 loopback 上独立创建的 `af_test_<uuid hex>`。启动及操作路径校验数据库中的 fixture 环境 ID。运行测试时 HTTP 服务绑定 loopback 随机端口。Bearer 写凭据只用于这个测试适配器。调查应用仍由 `sandbox.main:app` 提供。

- `POST /v1/operations` 接收 JSON。业务字段为 `environment_id`、`resource_id`、`action`、`expected_current_version`、`expected_generation`、`target_version`。唯一允许的动作是 `ROLLBACK_DEPLOYMENT`，目标为当前环境的 `order-event-consumer`，由 `consumer-v2` 回切 `consumer-v1`。
- 请求还包含调用方生成的 `operation_id`、`attempt_id`（均为 UUID）、`idempotency_key`、`payload_hash` 和带时区的 `deadline`。Stage 1 用固定、受限的六个业务字段计算指纹。键按字典序排列、JSON 分隔符为逗号和冒号、无空白，字段仅含受限制的 ASCII 字符串和安全范围内的非负整数，再取 SHA-256 小写十六进制。该编码覆盖 Stage 1 的全部输入类型。Sandbox 重算并核对。截止时间作为独立绑定字段比较，Attempt 只标识物理发送。
- `GET /v1/operations/{operation_id}` 用写身份从数据库主库读取，返回操作绑定、已接纳时间、观察时间、状态和可得的凭据。成功凭据记录实际提交的 Attempt、效果及部署前后的 ID、版本、generation 和数据库终态时间。现有健康、部署历史及消费组指标 GET 使用只读身份。

| 结果 | HTTP 和持久含义 |
| --- | --- |
| `COMMITTED` | 首次提交可返回 201。回放或查询返回 200 和原凭据。 |
| `IN_PROGRESS` | 200。仍在期限内的持久预留。业务事务可能在执行、等待或上一次已回滚。 |
| `DEFINITELY_NOT_EXECUTED` | 200。持久 `CLOSED_NO_EFFECT`，条件不满足或已过期限。重复请求只回读封闭结果。 |
| `UNKNOWN` | 200。缺记录时为 `NOT_FOUND`，预留过期但还未封闭时为 `RESERVATION_EXPIRED`。HTTP 503、断连或超时由调用方判为待核验，原凭据仍可通过原 ID 查询。 |
| 请求拒绝 | 401 身份无效，403 超出环境、资源或版本白名单，409 绑定冲突，410 已过期且没有可回放的绑定，422 字段、指纹或执行窗口无效。拒绝本次请求不能证明早先请求的结果。 |

迁移 `0004_sandbox_operations` 在 Sandbox schema 加入 fixture 身份及操作表。以隔离数据库作为幂等域，Operation ID 和幂等键分别唯一。接纳事务固定身份。业务事务锁同一预留、目标服务和候选部署，使用数据库时钟在取得锁后检查 deadline，再校验当前版本、generation 和目标部署资格。同一事务更新两个部署的状态、服务指针、generation 和权威凭据。数据库触发器保护原绑定和终态，F1 回滚时只留下预留。匹配的 POST 可接续预留或在过期后封闭，GET 保持只读。当前实验库存续期内保留全部凭据。

### 业务推进与故障验收

`seed_stage1` 扩展现有 seed，在 p0 offset 120 对同一捕获字节执行 v1/v2 解析并记录结果。每个显式 tick 推进模拟业务时钟 10 秒，Consumer 最多尝试 128 个事件，遇到首个不可解析事件立即停住。Projection 只推进到 Consumer 已提交的位置，并受独立写入故障约束。回切事务只变更部署和权威凭据。模拟时间用于衡量业务窗口，数据库时钟用于授权范围内的执行期限和提交时间。

F1、F2 和 F6 使用测试进程内按 Operation ID 触发的一次性故障。F2 在事务提交后终止未完成的 HTTP 响应，调用方收到传输异常。F3 和 F4 发送真实重复请求和冲突请求，F5 用同步事件让两个请求争用同一代服务。F7 使用独立 Projection 故障；另一个负例使用上游不可解析事件。故障控制及 tick 由测试直接调用，没有 HTTP 路由。

在仓库根目录配置本地隔离 PostgreSQL 的 `RUNTIME_TEST_DATABASE_URL` 后运行。

```powershell
$env:SANDBOX_STAGE1_REPORT_DIR = ".agent-traces/stage1-$([guid]::NewGuid().ToString('N'))"
uv run --locked pytest -q tests/test_sandbox_stage1.py --basetemp "$($env:SANDBOX_STAGE1_REPORT_DIR)-tmp"
```

每个案例保存 `raw.json`、`evidence.json` 和 `assessment.json`。独立数据库快照验证部署和凭据，HTTP 原始记录精确计量请求，恢复窗口来自现有只读指标。实验直接调用 Sandbox。Authority、Permit、Gateway 写派发、Runtime Journal 和自动接管在 Stage 0 报告中保留未埋点。Stage 2 可沿用既有 Operation、Attempt、请求指纹和权威查询作为授权后派发与对账边界。

## Stage 5B 授权交接

`sandbox.main:app` 只注册健康、资源观测、变更事件和 Broker 读取路由。Stage 5B 的 HTTP 业务写路由仅由 Stage 1 测试适配器提供。数据库初始化、模拟 tick、发布和故障注入由受控实验代码调用，未进入 Agent 工具目录。

宿主将 Stage 5A 的可信执行服务绑定到 `AuthorizedWriteGateway`。Gateway 按 Permit 的精确 Action、资源、参数和 Effect Contract 校验请求，并交给原 Permission Runtime 复核审批和当前证据。相同执行标识、相同请求只回读原交接。

Runtime 在同一事务内消费 Permit 并追加 `GATEWAY_EXECUTION_ACCEPTED` 记录。记录以 `PENDING_DISPATCH` 交给后续阶段，包含 Permit、Grant、Proposal 版本、规范请求摘要、接收时间和现有 Operation 绑定。Stage 5B 不注册生产 Sandbox 写路由，也不创建 Sandbox Operation 或物理 Attempt。部署宿主应为 Agent 和只读 Sandbox 单独配置数据库读取权限，保留测试与管理员凭据的隔离。

## Stage 6A 隔离执行

宿主用 Stage 5A 配置的执行服务身份构造 `SandboxDispatcher`。宿主按 Task ID 和 Execution ID 请求派发或查询，Dispatcher 从 Permission 日志回读真实 Gateway 交接。执行适配器要求 Runtime 和 Sandbox 位于同一个 loopback PostgreSQL 测试克隆 `af_test_<uuid hex>`，同时核对数据库中的 fixture 环境。生产 Sandbox HTTP 应用和 Agent 工具目录沿用只读入口。部署真实内部执行服务需要宿主另行接入服务认证和数据库角色隔离。

Dispatcher 持有 Task 行锁时记录唯一派发 Attempt，状态进入 `DISPATCHING`。Sandbox 开始写入前，在同一 Task 锁下独立核对交接、消费记录、人工审批、Grant、Permit、当前证据、参数摘要、目标和 Effect Contract。部署变更、Operation、Receipt、部署 Change Event 和 Runtime 终态在同一个数据库事务提交。Operation ID 等于 Execution ID，沿用现有 Operation 主键与幂等键。重复派发回读当前状态或原终态，Receipt 引用绑定 Operation ID 与内容摘要。

Gateway 接受交接时消耗单次 Grant，状态为 `EXHAUSTED`，原 Grant 撤销入口仅处理 `ACTIVE`。已被接受的交接可以由经宿主认证、拥有该环境权限的人类调用 `cancel_pending`。取消和 Sandbox 写入竞争同一 Task 行锁，先提交取消则禁止写入，先提交业务事务则返回不可取消。执行前发现授权失效或明确无效果时记录 `FAILED`，无法确认事务结果时回读持久化终态，仍无法确认时报告 `UNKNOWN`。进程在认领后退出会留下 `DISPATCHING` 供后续对账，派发重试只返回已有状态。

## Stage 6B 对账与崩溃恢复

Dispatcher 认领和业务事务分开提交。初始认领在 Runtime 日志持久化 Attempt ID 和 5 秒认领期限。执行入口与取消、对账共用 Task 行锁，必须仍匹配当前 Attempt。旧的 6A 认领以记录的开始时间计算期限。持锁的执行事务先提交或回滚，Recovery Worker 获取锁后才检查证据。恢复检查、状态入账和可能的安全重试共用同一个数据库事务。Recovery Worker 自身的认领由 PostgreSQL 事务锁承载，进程退出或连接断开即释放。

宿主可以调用 `SandboxRecoveryWorker.run_once` 对账指定 Task 的有界批次，也可以按 Execution ID 调用 `reconcile`。对账在 Consumer 行锁下核对隔离环境、Operation 身份及请求摘要、Attempt、Receipt、Change Event 和实际部署代次。权威证据允许恢复 `SUCCEEDED` 或确认无副作用的失败。证据缺失或矛盾保留 `UNKNOWN` 和审计细节。重复且相同的对账结果复用已写入的日志。数据库整体不可用时返回不确定结果，待恢复连接后重新对账。

`safe_retry` 是独立的宿主入口。原认领已失效，持锁检查确认不存在 Operation、相关部署事件或状态变化，且历史无冲突证据时，才可用原 Execution ID 和新 Attempt 进入现有执行前授权复核。旧 Worker 的 Attempt 无法通过当前认领检查。未查明的 `UNKNOWN` 不可重试。人工取消仍参与同一 Task 锁顺序，已证实无效果但尚未重试的交接也可取消。恢复日志沿用 Permission 审计，Sandbox 业务变更仍与 Runtime 终态、Operation、Receipt 和 Change Event 一次性提交。

## Stage 7 独立恢复验证

宿主用独立的验证入口重读 Task、审批、Permit、Gateway 交接，以及批准时绑定的 Capture。必需检查来自受信任的 Action Registry 和 Effect Contract，模型的验证建议不改变必需条件。Consumer 回切验证同时检查部署及代次、Consumer 健康、消费 offset 和 lag，以及 Projection 健康和进度。执行成功后，健康恢复需要隔离 Sandbox 的正常工作负载继续推进。

验证器使用 PostgreSQL `REPEATABLE READ READ ONLY` 重新读取 Sandbox。它从 Capture 游标追踪完整的事件窗口，核对 Operation、Attempt、Receipt、部署事件和实际状态，再用受覆盖的变更事件重建下游状态。观察期间变化、过期、存在不可归因事件或覆盖不完整时，保持 `INCONCLUSIVE`。有权威证据显示后置条件失败或存在禁止副作用时返回 `NOT_VERIFIED`。无授权且无交接时返回 `NOT_EXECUTED`。

Runtime 在 Task 行锁下复核独立快照并追加验证记录。记录以证据摘要去重，保留版本、游标、时间、检查明细与历史判定。Sandbox 检查限定于受观测的写路径和覆盖范围。隔离 Sandbox 的直接 SQL 或未建模资源变化超出这项保证。

## Change Observation V1

部署切换和业务推进仍使用原来的 Sandbox 业务事务。现在两条路径都调用 `append_changes()`，将资源变化追加到 `sandbox.change_events`。受控模拟发布同样使用该入口，处理 Broker 水位和受影响消费组的 lag。初始化 seed 定义起始状态。事件从初始化完成后的业务动作开始记录。

事件包含 `event_id`、`sequence`、`event_type`、`resource_type`、`resource_id`、可空的 `operation_id`、`attempt_id`、`causation_id`、`source`、`before_state`、`after_state`、`changed_fields`、数据库时钟生成的 `occurred_at` 和 `schema_version=1`。前后状态只含受观察字段。时间戳刷新、拒绝、重放和无变化的 tick 不生成事件。部署事件关联实际提交的 Attempt。Operation 预留和无效果终态由原查询接口报告。

| 资源 | 受支持的变化路径和字段 | 覆盖 |
| --- | --- | --- |
| Consumer 部署 | 回切中的部署 ID、版本、generation | COMPLETE_WITHIN_CONTRACT |
| Consumer 运行状态 | tick 中的健康变化 | COMPLETE_WITHIN_CONTRACT |
| 消费组的 order-events 分区 0 | offset、watermark 和 lag，由消费或受控发布更新 | COMPLETE_WITHIN_CONTRACT |
| Projection | tick 的健康和 PostgreSQL 中持久化的 projection offset | COMPLETE_WITHIN_CONTRACT |
| Broker 的 order-events 分区 0 | 受控发布的 watermark。由此改变的 lag 事件引用直接上游事件 | COMPLETE_WITHIN_CONTRACT |
| Pod | 当前模型没有单 Pod 生命周期 | NOT_INSTRUMENTED |
| Sandbox 数据库整体 | Projection 的持久位置通过 Projection 类型记录。其余表和基础设施状态超出覆盖 | PARTIAL |

### 读取与并发

两个应用均提供带现有只读身份的 `GET /v1/events?after=<cursor>&limit=<limit>` 和 `GET /v1/observation-coverage`；事件读取不进入 Investigation Agent 的工具目录。Coverage 返回资源 ID、类型、事件类型、观察来源、覆盖状态和最近序号。

迁移 `0005_sandbox_change_events` 增加全局计数器。写入事件批次时，事务更新并持有计数器行锁直到提交或回滚。之后的写者才能分配更大的序号。计数器增量、事件和业务状态一起提交或回滚。因此读者看到序号 N 的提交水位时，先前序号已提交，回滚也不会留下空号。提交凭据与部署事件使用相同业务事务。事件表触发器拒绝普通更新和删除。

事件接口按序号独占地向后读。初始 `after=0`，`limit` 为 1–200。返回 `events`、`next_cursor`、`high_watermark`、`has_more`。分页期间使用返回的 `位置:水位` 游标，固定查询上界。用原 `位置:水位` 和相同 limit 重放可得到相同页，即使其后发生新写入。最后一页返回单独的位置游标，用于下一轮轮询。单独位置是实时轮询起点，水位可向前移动。超出已提交水位、倒序或格式错误的游标返回 422。游标属于单个 Sandbox 实例。

Change Event 证明已观测路径中的资源变化。直接 SQL、自行导入、初始化，以及未建模的 Pod、基础设施和数据库状态超出覆盖。缺事件不足以证明没有其他变化。部署事件的 Operation 与 Attempt 可用凭据校验。tick 事件一般没有已知 Operation 因果链。观察时间是事务内采样时间，当前未计量提交到可读的延迟。
