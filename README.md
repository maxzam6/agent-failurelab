# Agent FailureLab

**Reliable Autonomous Agent for Exchange Infrastructure**

Agent FailureLab 面向数字资产交易所基础设施，目标是让 Agent 感知状态（Observe）、诊断故障（Diagnose）、制定恢复方案（Plan）、受控执行运维操作（Act）、核验结果（Verify），并从超时、响应丢失和崩溃中安全恢复（Recover）。项目仅使用模拟基础设施，不涉及交易策略、自动买卖或真实资金操作。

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
    G -->|"M1 只读查询"| T["Exchange Infrastructure Sandbox · 业务接口待实现"]
```

PlanGraph 保存版本化 DAG。每个 ActionNode 有唯一 Ledger，一次 Execution 对应一个 ResultBlock，可归集多轮模型决策及工具产生的 Artifact。Agent State 保存标识、引用、观察版本与有界消息，Checkpoint 保存编排进度。恢复时重新核验 Runtime 和外部权威记录，再回到同一个 Agent Loop。目标已满足与指定操作已成功是两种判定。在暂停设计中，人工 Task PAUSE 用不可变引用清单记录任务级边界，Agent YIELD 只让出当前 Execution。

首个场景 **Consumer Deployment Regression** 模拟订单事件 Consumer 发布 v2 后因解析错误停止推进 Offset，引发消息积压和下游投影滞后。PostgreSQL 承载 Message Broker Simulator。M1.3 只读诊断，M2 才可受控回滚。回滚已提交与服务已恢复分别核验。 [Sandbox 领域设计](docs/SANDBOX_DESIGN.md) · [HTTP 接口契约](docs/SANDBOX_CONTRACT.md)

## 技术栈与进度

Python 3.11+、LangGraph、FastAPI、Pydantic、SQLAlchemy、psycopg 和 PostgreSQL 17。使用 uv、pytest、Ruff 与 ty。

| 阶段 | 当前分支状态与交付目标 |
| --- | --- |
| M0 | 健康端点与 PostgreSQL 连通性已实现。 |
| M1.2 基线 | Runtime 数据库及进程内 Context Service（含 Task 011.1）已实现并测试。 |
| M1.3 — Agent Decision Loop & Read-only Diagnosis | 真实 LLM、Ledger 驱动循环和六类 HTTP 只读工具待实现。验收诊断和有证据支持的恢复建议。 |
| M2 — Reliable Operations | 受控 `ROLLBACK_DEPLOYMENT`、Operation、Attempt、Outbox、幂等派发、事务内前置条件复核和提交对账待实现。 |
| M3 — Recovery & Fault Injection | 在同一个 Agent Loop 内实现 Checkpoint 续跑、崩溃接管、故障注入与恢复评估。 |
| 后续扩展 | 真实 Kafka 适配、更多基础设施服务及运维操作、多 Agent 协作。 |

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
