# Exchange Infrastructure Sandbox 领域设计 v0.1

**状态**　目标设计，待评审。Task 013 已提供 PostgreSQL 持久化样本和 M1.3 只读查询。模拟时钟推进和写操作仍属后续设计。本文描述的组件是同一个独立 HTTP Sandbox 内的逻辑角色，模拟数字资产交易所的后端基础设施。演示不使用真实资金、不提供下单接口，也不代表任何真实交易所的内部架构。

## 1. 首个场景：Consumer Deployment Regression

Order API 持续产生模拟订单事件。Message Broker Simulator 提供分区水位；Order Event Consumer 按分区消费；Order Projection Service 应用已处理的事件进度。

```mermaid
flowchart LR
    API["Order API · 模拟事件生产"] --> B["Message Broker Simulator · PostgreSQL"]
    B --> C["Order Event Consumer"]
    C --> P["Order Projection Service"]
    C --> O["Sandbox 可观测 API"]
    P --> O
    B --> O
    G["Gateway"] -->|"HTTP"| O
```

1. 稳态时 Consumer 运行 v1，提交 Offset 持续推进，下游投影按处理进度更新。
2. 部署 v2 后，Consumer 遇到存在解析缺陷的事件，记录结构化错误并停在该 Offset。生产继续推进 High Watermark，Lag 持续增加。
3. Projection 应用进度停滞或落后。Sandbox 根据场景定义生成告警，并在可见接口公开告警、服务健康和观测记录。
4. M1.3 由 Agent 自主选用只读工具，交叉核验部署时间、解析错误、Lag 趋势及投影依赖。诊断结论引用观测证据，可提出回滚建议。证据不足时继续调查或让出执行权。
5. M2 才允许经治理派发 `ROLLBACK_DEPLOYMENT`。提交后分别复查当前部署、Consumer 健康和消费进度、Lag 趋势、下游 Projection 更新。

告警是调查入口，故障真值由实验驱动和评估侧保管。API 返回可观察的日志与状态，隐藏的缺陷配置、注入位置及预期结果不进入 Agent 上下文。

## 2. 逻辑实体与数据关系

以下为拟议逻辑实体。字段代表来源和查询所需信息，物理表数量可在实现中按生命周期调整。

| 实体 | 键与关系 | 查询与版本 |
| --- | --- | --- |
| `services` | PK `service_id`。当前部署可为空，指向本服务的部署。 | 保存健康状态、状态更新时间和单调递增的部署 generation。下游服务可保存各分区已应用进度及更新时间。 |
| `deployments` | PK `deployment_id`，FK `service_id`。提供唯一 `(service_id, deployment_id)` 供当前部署及日志复合引用。 | 保存版本、部署状态、生效时间及适用的回滚资格。按 `(service_id, deployed_at, deployment_id)` 查询确定顺序。可重复部署同一版本。 |
| `service_dependencies` | PK `(service_id, depends_on_service_id)`，两端均 FK 至 services，禁止自依赖。 | 边方向为服务指向其直接依赖。按目标服务建反查索引，可追溯受影响的下游。 |
| `alerts` | PK `alert_id`，FK `service_id`。 | 保存规则、严重级别、状态、触发和解除时间。按状态、服务和触发时间索引活动告警。 |
| `service_logs` | PK `log_id`，FK `service_id`，可选同服务的部署引用。 | 保存事件时间、级别、错误码及结构化细节。按 `(service_id, occurred_at, log_id)` 查询有界时间范围。 |
| `queue_partitions` | PK `(topic, partition)`，分区编号与 High Watermark 非负。 | 保存 High Watermark、源记录版本和更新时间。 |
| `consumer_offsets` | PK `(consumer_group_id, topic, partition)`，FK 至 queue_partitions，归属的 Consumer 用 `service_id` 引用。 | 保存 Committed Offset、源记录版本和更新时间，支持按组读取分区及按服务定位消费者。 |
| `operations`（M2） | 使用已认证作用域和 `operation_id` 定位，同作用域内 `idempotency_key` 唯一。回滚目标引用服务，保存部署引用或可核验凭据。 | 保存不可变请求绑定、截止时间、预留或终态和权威凭据。待封闭预留按状态与截止时间查询。 |

版本、时间、状态、标识使用明确字段。结构化日志细节和提交结果等变化较大的内容可以用 JSONB。运行状态涉及多分区投影时，物理存法以查询边界与生命周期为依据。保持主外键、唯一约束与必要索引。Sandbox `operations` 与 Runtime `operations` 分属两个权威域，详见 [Schema 设计](SCHEMA_DESIGN.md)和[接口契约](SANDBOX_CONTRACT.md)。

## 3. Message Broker Simulator 与推进机制

首版在 PostgreSQL 模拟 Topic、Partition、Consumer Group 及水位。对同一分区，High Watermark 表示生产端下一可写位置，Committed Offset 表示该组下一待读位置。有效数据下 `Lag = high_watermark - committed_offset`，查询时计算，不持久化推导值。两者从同一一致视图读取。未初始化 Offset 则标为不可计算；超出水位或来源不一致时作为异常观测处理。消费和生产在同一模拟实例中保持各自位置单调。

拟采用由可信实验驱动触发的确定性推进步。驱动可以单独推进生产、消费和投影，复现消费停滞与投影滞后。该驱动独立于面向 Agent 的 Gateway API。

1. **生产推进**按场景配置递增 High Watermark。拟用固定输入或种子生成可复现事件位置及解析缺陷，无需实际消息队列。
2. **消费推进**在持久化当前部署和 generation 的约束下读取下一批可消费位置。v2 遇到缺陷事件时保持对应已提交 Offset，记录错误。M2 回滚切换版本后，后续推进使用当前版本从原 Offset 继续。消费写入与部署切换须通过同一服务锁或等价 generation 条件协调，旧版本的迟到进度不得覆盖新版本状态。
3. **投影推进**从已提交进度更新已应用水位与更新时间，水位不超过对应分区的消费进度。消费和投影可以分步推进，便于验证下游是否真的恢复。
4. **恢复验证**使用初始有积压的可控窗口，暂停或放慢生产以使恢复后的消费速率高于生产速率。比较至少两次分区观测，验证 Offset 前进、Lag 下降和投影恢复更新。告警解除按场景的恢复条件验证。

M1.3 可预置健康、故障与恢复样本以验收诊断，但 Agent 入口只有读取权限。推进速率、告警阈值、刷新周期、物理投影表示及实验驱动接口留待实现。首版使用 Message Broker Simulator，真实 Kafka 或 RabbitMQ 不在当前里程碑范围。 [只读 API 与 M2 运维契约](SANDBOX_CONTRACT.md)
