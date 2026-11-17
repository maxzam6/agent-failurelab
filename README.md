# Agent FailureLab

**Autonomous Investigation & Recovery Agent**

Agent FailureLab 是一个能够自主调查执行故障、分析证据并在安全约束下提出恢复方案的 AI Agent 工程项目。外部工具执行有副作用的操作后，网络超时、响应丢失或进程崩溃都可能让结果变成 `UNKNOWN`。例如，取消订单的请求超时后，订单可能已经取消。

核心交付物是基于 LangGraph 的 Agent。它通过真实的 LLM Agent Loop 和 Tool Calling 读取状态和证据、识别信息缺口、提出并修正假设、自主选择 Tool 和 Skill，并根据证据调整调查计划。它可以提出恢复方案，也可以在证据不足时保留 `UNKNOWN` 并停止或升级。Runtime 是 Agent 内部的可靠执行基础设施，提供持久化、权限、预算及执行保障。

## v0.1 架构

```mermaid
flowchart LR
    A["LangGraph Agent · 调查与恢复决策"] -->|"读取 Ledger 与结果，提交调查更新"| R["Runtime · PlanGraph / Ledger / Result Store"]
    A -->|"Tool Calling"| G["Gateway · 统一工具入口"]
    G -->|"执行策略与记录"| R
    G -->|"M1 只读查询"| S["Trading Sandbox · 权威业务结果"]
    R --> P["PostgreSQL 17"]
    S --> P
```

Plan Graph 保存版本化任务计划。每次 ActionNode 执行以 `execution_id` 唯一标识，直接关联一个 ResultBlock。每个 ActionNode 初始化唯一 Ledger，跨执行复用，Agent 管理内容，Runtime 通过 expected_revision 校验并保存完整快照与追加 Diff / Revision。ActionNode 保存行动定义与从已验收记录生成的当前状态快照；快照记录来源执行，可由完整历史重建。迟到结果不能无条件覆盖更新状态，执行结束与快照更新已在同一事务实现。Result Block 可包含多个 Artifact，例如工具观察、证据和 Agent 的调查判断。Runtime 通过 Result Store 统一持久化这些记录。Agent State 只保存执行范围、引用、已观察版本和有界消息窗口。Context Service 按需通过 Runtime 组装临时 ContextBundle。外部调用经 Gateway，Trading Sandbox 提供权威业务结果和提交凭据。详见[架构文档](docs/ARCHITECTURE.md)。

## 技术栈与进度

当前使用 Python 3.11+、uv、FastAPI、Pydantic、SQLAlchemy 2.0、psycopg 3 和 Docker Compose 中的 PostgreSQL 17。测试使用 pytest 和 HTTPX，静态检查使用 Ruff 和 ty。已添加 LangGraph 与显式 langchain-core 依赖；M1 已实现 Runtime PostgreSQL 数据库层；Agent / Gateway 仍为脚手架，尚无可运行 Agent Loop。M0 健康检查保持可用。旧 Migration 已归档且不可用于当前架构，正式迁移使用新 Alembic 版本，正式八表迁移和实现见 Schema 设计。详见 [Schema 设计](docs/SCHEMA_DESIGN.md)。

| 阶段 | 交付内容 | 进度 |
| --- | --- | --- |
| M0 基础环境 | FastAPI 健康端点、PostgreSQL 连通性和测试。 | 已完成 |
| M1 最小 Agent 垂直切片 | 定义 LangGraph Agent State，跑通 LLM Agent Loop、至少两个只读调查工具、动态决策、Ledger OCC、执行与证据持久化及 API 查询。 | 数据库和进程内上下文查询已实现并集成测试，Agent 闭环待实现 |
| M2 订单 Sandbox 和可靠执行 | 扩展订单写操作与权威提交凭据、Operation、Attempt、Gateway 派发、Outbox 与幂等执行。 | 接口有草案，待实现 |
| M3 故障恢复 | 实现 `UNKNOWN` 的权威对账、Checkpoint 恢复、进程崩溃接管和受约束恢复。 | 待实现 |
| M4 故障注入和工程验证 | 增加自动化、并发与故障恢复测试，记录恢复成功率、重复副作用、工具调用次数和耗时。 | 待实现 |
| M5 可选扩展 | Bug Investigation & Repair Skill 和其他领域适配器。 | 后续 |

架构评审通过后，M1 先跑通真实模型的只读调查闭环、ActionNode Ledger 和 Result Store。至少两个 Sandbox 查询工具须读取 PostgreSQL 业务数据；M1 禁止副作用工具。完整 MVP 覆盖假设、证据及推断更新、权限与预算、`UNKNOWN` 处置和一个取消订单恢复场景。复杂 DAG 失效传播、多 Agent、通用 Runtime 扩展、复杂证据有效性和多业务适配列为后续能力。Bug 调查与修复是第二个实践场景，后续通过独立代码工作区、Git 和测试工具接入。详见 [MVP 与开发路线](docs/ARCHITECTURE.md#11-mvp-与开发路线)。

## 本地运行

安装 Python 3.11+、uv 和 Docker Compose。启动 Docker 后在项目根目录运行以下命令。macOS 或 Linux 使用 `cp .env.example .env` 代替 `Copy-Item`。

```powershell
Copy-Item .env.example .env
uv sync --locked
docker compose up -d --wait db
uv run --env-file .env uvicorn sandbox.main:app --reload
```

Compose 将 PostgreSQL 绑定到 `127.0.0.1:5432`，使用命名卷保存数据。可用 `docker compose stop db` 停止数据库并保留数据卷。将 `.env` 留在本地，示例凭据仅用于开发。

| 端点 | 成功 | 数据库不可用 |
| --- | --- | --- |
| `GET /health/live` | `200` with `{"status":"alive"}` | `200` |
| `GET /health/ready` | `200` with `{"status":"ready"}` | `503` with `{"detail":"Database unavailable"}` |

API 监听 `http://127.0.0.1:8000`，通过 `DATABASE_URL` 配置 PostgreSQL 连接。Readiness 在请求会话中执行 `SELECT 1`。Liveness 独立于数据库连接。

## 检查与测试

```powershell
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run pytest
```

Runtime 集成测试读取 `RUNTIME_TEST_DATABASE_URL`。请使用独立的本地 PostgreSQL 17 测试实例，地址为 `localhost` 或 `127.0.0.1`，入口库名以 `_test` 结尾，账号具有 `CREATEDB` 权限。启动命令见[迁移运行说明](migrations/README.md)。未配置该变量时，Runtime 集成测试会跳过。

每次测试创建一个独立的 `af_test_<随机ID>` 数据库，执行两次 `alembic upgrade head` 和一次 `alembic check`，并保留该数据库供复查。`TEST_DATABASE_URL` 单独供 M0 健康检查集成用例使用，可设为同一独立测试实例的入口库。

```powershell
$env:RUNTIME_TEST_DATABASE_URL = 'postgresql+psycopg://agentlab:dev_only_password@127.0.0.1:55439/agent_failurelab_test'
$env:TEST_DATABASE_URL = $env:RUNTIME_TEST_DATABASE_URL
uv run pytest
Remove-Item Env:RUNTIME_TEST_DATABASE_URL, Env:TEST_DATABASE_URL
```

## M1 脚手架边界

```text
agent/
  state.py                  # 引用式 Agent State
  context_models.py         # 查询、范围、结果和错误契约
  context_service.py        # 只读查询与重试
  graph.py                  # LangGraph 构建签名，尚未组装图
  nodes/__init__.py
  nodes/investigate.py       # 调查节点占位
  nodes/router.py            # 条件路由占位
  prompts/investigator.md    # 提示词 TODO
gateway/
  contracts.py              # 工具与 Operation 绑定类型
  registry.py               # 注册协议
  executor.py               # 派发协议
runtime/
  __init__.py
  result_store.py            # 领域类型与 Runtime 协议
  database.py                # 集中配置与连接池
  models.py                  # SQLAlchemy 八表
  repositories.py            # 不提交事务的数据访问
  service.py                 # Runtime 事务与并发控制
tests/
  test_agent_state.py
  test_agent_graph.py
  test_gateway.py
  test_context_service.py
  test_runtime_contracts.py
  test_postgres_runtime.py
```

PlanGraph → ActionNode → ResultBlock → Artifacts；一个行动可多轮执行，一个结果块可含多个产物。Artifact 类型为 `TOOL_INVOCATION`、`OBSERVATION`、`EVIDENCE`、`HYPOTHESIS`、`INFERENCE`、`DECISION`、`CONCLUSION`、`OTHER`。`execution_id` 与外部 Operation 派发的 `attempt_id` 独立。

本次未选择 LLM Provider，基础导入测试不需要 API Key、网络服务或数据库。图构建、调查和路由明确抛出 `NotImplementedError`；Registry、Executor 仍为 Protocol，ResultStore 由 PostgresRuntime 实现。真实推理、Tool Calling、调查策略与 Checkpoint 恢复仍待实现。LangGraph 的状态与图接口依据[官方 Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api)，图组装仍待实现。

Task 008 补充 ActionLedger、LedgerItem、LedgerRevision、OCC 更新提案及执行生命周期接口。旧 SQL 已原样归档为非迁移文件，见[迁移说明](migrations/README.md)。M0 健康检查保持可用；Task 009 已实现正式 Migration、Ledger 事务与执行者数据库接管。真实业务工具、模型和编排恢复尚未实现。

后续 M1 按“持久化基础 → Runtime 接口 → 两个真实只读工具 → LLM 调查闭环 → 恢复与 API 验收”逐项交付，验收细则见[架构文档](docs/ARCHITECTURE.md#11-mvp-与开发路线)。采用环境变量配置、Pydantic 验证、结构化日志、超时与预算限制，补齐数据库集成和端到端测试。主动让出后恢复开启新执行，崩溃恢复沿用原执行；两者均重读最新 Ledger，校验 Revision 和必要环境。Checkpoint 不替代业务记录。


## Runtime 数据库层（Task 009）

八表模型采用规范化标识：Ledger PK 为 action_node_id，ResultBlock PK 为 execution_id，Artifact 通过执行关联行动及任务。ActionStatus 与 ExecutionStatus 独立。PostgresRuntime 提供计划发布、行动初始化、执行租约／接管／续租、Ledger OCC 与 update_id 幂等、Artifact 追加、结果验收及快照重建。每个接口独立事务，Repository 不提交；模型调用和 HTTP 不在数据库锁内。

本地迁移与真实 PostgreSQL 测试命令见[迁移运行说明](migrations/README.md)，表、范式及事务说明见[Schema Design](docs/SCHEMA_DESIGN.md)。运行服务前通过 `DatabaseSettings.from_env()` 读取 DATABASE_URL 和 RUNTIME_LEASE_SECONDS（默认 30），使用 `create_database()` 建立连接池，再构造 `PostgresRuntime(sessions, actor_id=可信身份, lease_seconds=settings.lease_seconds)`。构造器不会提供 HTTP 认证；不得从 LLM 内容取得 actor_id、producer_kind 或 writer_token。

测试使用独立 PostgreSQL 17 容器，每次创建新空库并运行正式迁移，不修改 M0 数据库。没有测试连接时集成测试明确跳过。后续仍需真实只读 Sandbox 工具、LLM Agent Loop、查询 API、完整权限预算策略和独立 Checkpoint Backend。

## M1.2 上下文查询

可信编排层构造 `ContextScope`；调用方通过 `validate_request()` 校验一项 `ContextRequest`。再执行 `await ContextService(runtime).build_context(scope, request)`，也可传入最多八项需求。四类需求是行动状态、当前 Ledger、执行历史和指定 Artifact。结果是临时 `ContextBundle`，每项有查询状态、来源引用、观察时间及独立的新鲜度评估。恢复 Checkpoint 后按当前授权重新读取 Runtime，已观察 Ledger 版本只用于比较。

请求校验反馈支持初次生成加两次修正，M1.2 不调用 LLM。基础设施重试只处理可明确分类的临时读取错误，最多三次尝试，带退避、抖动和每次查询时限。尝试超时须先确认 Runtime Worker 已退出事务并清理连接。清理未确认或重试耗尽时返回 `CONTEXT_UNAVAILABLE`，依赖该上下文的步骤由后续编排层暂停或改道。详细接口与范围见[架构文档](docs/ARCHITECTURE.md#m12-context-service)。


`ContextRequest.freshness_requirement` 支持 `CURRENT`、`RECENT`、`HISTORICAL` 和 `LATEST_AVAILABLE`（默认）。模型只选择需求，可信 Python 调用层可以为每次调用传入策略，由数据类型、来源和操作决定实际要求。陈旧或未核实的数据保留原始内容与出处，并标记为 `STALE` 或 `UNVERIFIED`。高风险写操作的前置条件仍需在执行时向权威系统复核。详见 [Dynamic Freshness Policy](docs/ARCHITECTURE.md#dynamic-freshness-policy)。
