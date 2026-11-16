# Agent FailureLab

**Autonomous Investigation & Recovery Agent**

Agent FailureLab 是一个能够自主调查执行故障、分析证据并在安全约束下提出恢复方案的 AI Agent 工程项目。外部工具执行有副作用的操作后，网络超时、响应丢失或进程崩溃都可能让结果变成 `UNKNOWN`。例如，取消订单的请求超时后，订单可能已经取消。

核心交付物是基于 LangGraph 的 Agent。它通过真实的 LLM Agent Loop 和 Tool Calling 读取状态和证据、识别信息缺口、提出并修正假设、自主选择 Tool 和 Skill，并根据证据调整调查计划。它可以提出恢复方案，也可以在证据不足时保留 `UNKNOWN` 并停止或升级。Runtime 是 Agent 内部的可靠执行基础设施，提供持久化、权限、预算及执行保障。

## v0.1 架构

```mermaid
flowchart LR
    A["LangGraph Agent · 调查与恢复决策"] -->|"读取计划与结果，提交调查产物"| R["Runtime · Plan Graph / Result Store"]
    A -->|"Tool Calling"| G["Gateway · 统一工具入口"]
    G -->|"执行策略与记录"| R
    G -->|"业务操作与查询"| S["Trading Sandbox · 权威业务结果"]
    R --> P["PostgreSQL 17"]
    S --> P
```

Plan Graph 保存版本化任务计划。每次 ActionNode 执行以 `execution_id` 唯一标识，直接关联一个 ResultBlock。ActionNode 保存行动定义与从已验收记录生成的当前状态快照；快照记录来源执行，可由完整历史重建。迟到结果不能无条件覆盖更新状态，事务一致性待实现。Result Block 可包含多个 Artifact，例如工具观察、证据和 Agent 的调查判断。Runtime 通过 Result Store 统一持久化这些记录。Agent State 从 PlanGraph、ActionNode 快照、ResultBlock 和必要历史组织工作上下文，LangGraph Checkpoint 保存编排进度。外部调用经 Gateway，Trading Sandbox 提供权威业务结果和提交凭据。详见[架构文档](docs/ARCHITECTURE.md)。

## 技术栈与进度

当前使用 Python 3.11+、uv、FastAPI、Pydantic、SQLAlchemy 2.0、psycopg 3 和 Docker Compose 中的 PostgreSQL 17。测试使用 pytest 和 HTTPX，静态检查使用 Ruff 和 ty。已添加 LangGraph 与显式 langchain-core 依赖；M1 当前仅有类型、协议和函数签名脚手架，尚无可运行 Agent Loop。当前可运行的是 M0 健康检查。现有 Migration 是尚未执行的旧设计草案，目标逻辑模型待单独评审。详见 [Schema 设计](docs/SCHEMA_DESIGN.md)。

| 阶段 | 交付内容 | 进度 |
| --- | --- | --- |
| M0 基础环境 | FastAPI 健康端点、PostgreSQL 连通性和测试。 | 已完成 |
| M1 最小 Agent 垂直切片 | 定义 LangGraph Agent State，跑通 LLM Agent Loop、至少两个只读调查工具、动态决策及经 Runtime 读取和追加 Result Artifact。 | 脚手架完成，核心实现待编写 |
| M2 订单 Sandbox 和可靠执行 | 实现订单操作与权威查询、Operation、Attempt、Gateway 派发、Outbox 与幂等执行。 | 接口有草案，待实现 |
| M3 故障恢复 | 实现 `UNKNOWN` 的权威对账、Checkpoint 恢复、进程崩溃接管和受约束恢复。 | 待实现 |
| M4 故障注入和工程验证 | 增加自动化、并发与故障恢复测试，记录恢复成功率、重复副作用、工具调用次数和耗时。 | 待实现 |
| M5 可选扩展 | Bug Investigation & Repair Skill 和其他领域适配器。 | 后续 |

架构评审通过后，M1 先跑通真实模型的只读调查闭环与 Result Store。完整 MVP 覆盖假设、证据及推断更新、权限与预算、`UNKNOWN` 处置和一个取消订单恢复场景。复杂 DAG 失效传播、多 Agent、通用 Runtime 扩展、复杂证据有效性和多业务适配列为后续能力。Bug 调查与修复是第二个实践场景，后续通过独立代码工作区、Git 和测试工具接入。详见 [MVP 与开发路线](docs/ARCHITECTURE.md#11-mvp-与开发路线)。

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

默认测试使用模拟数据库会话。要包含 PostgreSQL 集成测试，先启动 Compose 数据库，再将 `TEST_DATABASE_URL` 设为开发数据库连接。集成测试只执行 `SELECT 1`。

```powershell
$env:TEST_DATABASE_URL = 'postgresql+psycopg://agentlab:dev_only_password@127.0.0.1:5432/agent_failurelab'
uv run pytest
Remove-Item Env:TEST_DATABASE_URL
```

## M1 脚手架边界

```text
agent/
  state.py                  # Agent State 工作上下文类型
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
  result_store.py            # ActionNode / ResultBlock / Artifact 与存储协议
tests/
  test_agent_state.py
  test_agent_graph.py
  test_gateway.py
```

PlanGraph → ActionNode → ResultBlock → Artifacts；一个行动可多轮执行，一个结果块可含多个产物。Artifact 类型为 `TOOL_INVOCATION`、`OBSERVATION`、`EVIDENCE`、`HYPOTHESIS`、`INFERENCE`、`DECISION`、`CONCLUSION`、`OTHER`。`execution_id` 与外部 Operation 派发的 `attempt_id` 独立。

本次未选择 LLM Provider，基础导入测试不需要 API Key、网络服务或数据库。图构建、调查和路由明确抛出 `NotImplementedError`；Registry、Executor、ResultStore 是未实现的 Protocol。类型不提供权限、引用完整性或事务保证。真实推理、Tool Calling、调查策略、Result Store 数据库操作、快照并发与重建、Checkpoint 恢复由项目负责人后续实现。LangGraph 的状态与图接口依据[官方 Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api)，本次仅引用类型，不组装可运行流程。
