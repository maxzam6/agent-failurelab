# Agent FailureLab

**Autonomous Investigation & Recovery Agent**

Agent FailureLab 是一个 AI Agent 工程项目，目标是自主调查执行故障、分析证据，并在安全约束下提出恢复方案。外部工具执行有副作用的操作后，网络超时、响应丢失或进程崩溃都可能让结果变成 `UNKNOWN`。例如，取消订单的请求超时后，订单可能已经取消。

目标是实现基于 LangGraph 的自主调查 Agent。每轮由 LLM 根据当前 ActionNode 的 Ledger 和相关证据决定下一步，Python Orchestrator 负责循环与路由，Runtime 负责权限、预算、状态和执行约束。Skill Registry 提供可调整的调查方法，具体 Tool 由 Gateway 统一派发。

## v0.1 架构

```mermaid
flowchart LR
    A["Ledger 驱动的 Agent Loop · M1.3 待实现"] -->|"信息需求"| C["Context Service"]
    C -->|"按 Scope 读取"| R["Runtime · PlanGraph / Ledger / Result Store"]
    C -->|"临时 ContextBundle"| A
    A -->|"提交更新"| R
    A -->|"选用调查方法"| S["Skill Registry · 待实现"]
    A -->|"具体工具调用"| G["Gateway · 工具执行待实现"]
    G -->|"治理和执行记录"| R
    G -->|"M1 只读查询"| T["Trading Sandbox · 业务接口待实现"]
```

PlanGraph 保存版本化 DAG。每个 ActionNode 有唯一 Ledger，一次 Execution 对应一个 ResultBlock，可归集多轮模型决策及工具产生的 Artifact。Agent State 保存标识、引用、观察版本与有界消息，Checkpoint 保存编排进度。恢复时重新核验 Runtime 和外部权威记录，再回到同一个 Agent Loop。目标已满足与指定操作已成功是两种判定。在暂停设计中，人工 Task PAUSE 用不可变引用清单记录任务级边界，Agent YIELD 只让出当前 Execution。

## 技术栈与进度

Python 3.11+、LangGraph、FastAPI、Pydantic、SQLAlchemy、psycopg 和 PostgreSQL 17。使用 uv、pytest、Ruff 与 ty。

| 阶段 | 当前分支状态与交付目标 |
| --- | --- |
| M0 | 健康端点与 PostgreSQL 连通性已实现。 |
| M1 | Runtime 数据库及进程内 Context Service（含 Task 011.1）已实现并测试。M1.3 Ledger 驱动循环、AgentDecision、Skill Registry、至少两个真实只读工具与完整治理尚待实现。 |
| M2 | 订单写操作、Operation、Attempt、Outbox 和权威提交凭据待实现。 |
| M3 | 在同一个 Agent Loop 内验收 Checkpoint 续跑、崩溃接管和权威对账，编排集成待实现。 |
| M4 / M5 | 故障注入与工程验证待实现，Bug Investigation & Repair 与其他适配器为可选扩展。 |

Task PAUSE、Pause Snapshot 和定向外部变化通知已有逻辑设计，尚无运行实现。详细契约和阶段边界见[架构文档](docs/ARCHITECTURE.md)、[故障模型](docs/FAILURE_MODEL.md)与[ADR](docs/adr)。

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

## Runtime 与 Context Service

本地数据库迁移及 PostgreSQL 测试步骤见[迁移说明](migrations/README.md)，物理结构见 [Schema 设计](docs/SCHEMA_DESIGN.md)。进程内 `ContextService.build_context(scope, request)` 按可信 Scope 读取行动状态、Ledger、执行历史及 Artifact。临时结果保留来源、观察时间和新鲜度评估。调用契约、Freshness 与重试边界见 [M1.2 Context Service](docs/ARCHITECTURE.md#m12-context-service)。
