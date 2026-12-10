# Agent FailureLab

**Reliable Autonomous Agent for Exchange Infrastructure**

Agent FailureLab 面向数字资产交易所基础设施，目标是让 Agent 感知状态（Observe）、诊断故障（Diagnose）、制定恢复方案（Plan）、受控执行运维操作（Act）、核验结果（Verify），并从超时、响应丢失和崩溃中安全恢复（Recover）。项目仅使用模拟基础设施，不涉及交易策略、自动买卖或真实资金操作。

目标是实现基于 LangGraph 的自主调查 Agent。每轮由 LLM 根据当前 ActionNode 的 Ledger 和相关证据决定下一步，Python Orchestrator 负责循环与路由，Runtime 负责权限、预算、状态和执行约束。Skill Registry 提供可调整的调查方法，具体 Tool 由 Gateway 统一派发。

## v0.1 架构

```mermaid
flowchart LR
    A["Ledger 驱动的 Agent Loop · M1.3"] -->|"信息需求"| C["Context Service"]
    C -->|"按 Scope 读取"| R["Runtime · PlanGraph / Ledger / Result Store"]
    C -->|"临时 ContextBundle"| A
    A -->|"提交更新"| R
    A -->|"选用调查方法"| S["Skill Registry · 已实现"]
    A -->|"具体工具调用"| G["Gateway · 只读工具"]
    G -->|"治理和执行记录"| R
    G -->|"M1 只读查询"| T["Exchange Infrastructure Sandbox · 只读 API"]
```

PlanGraph 保存版本化 DAG。每个 ActionNode 有唯一 Ledger，一次 Execution 对应一个 ResultBlock，可归集多轮模型决策及工具产生的 Artifact。Agent State 保存标识、引用、观察版本与有界消息，Checkpoint 保存编排进度。恢复时重新核验 Runtime 和外部权威记录，再回到同一个 Agent Loop。目标已满足与指定操作已成功是两种判定。在暂停设计中，人工 Task PAUSE 用不可变引用清单记录任务级边界，Agent YIELD 只让出当前 Execution。

首个场景 **Consumer Deployment Regression** 模拟订单事件 Consumer 发布 v2 后因解析错误停止推进 Offset，引发消息积压和下游投影滞后。PostgreSQL 承载 Message Broker Simulator。M1.3 只读诊断，M2 才可受控回滚。回滚已提交与服务已恢复分别核验。 [Sandbox 领域设计](docs/SANDBOX_DESIGN.md) · [HTTP 接口契约](docs/SANDBOX_CONTRACT.md)

## 技术栈与进度

Python 3.11+、LangGraph、FastAPI、Pydantic、SQLAlchemy、psycopg 和 PostgreSQL 17。使用 uv、pytest、Ruff 与 ty。

| 阶段 | 当前分支状态与交付目标 |
| --- | --- |
| M0 | 健康端点与 PostgreSQL 连通性已实现。 |
| M1.2 基线 | Runtime 数据库及进程内 Context Service（含 Task 011.1）已实现并测试。 |
| M1.3 — Agent Decision Loop & Read-only Diagnosis | Ledger 驱动循环、六类 HTTP 只读工具和真实模型入口已实现。配置模型后可运行诊断演示。 |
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

完成下方 M1.3 的迁移和 Sandbox 只读角色配置后，readiness 和观察接口才能就绪。Compose 将 PostgreSQL 绑定到 `127.0.0.1:5432`，使用命名卷保存数据。可用 `docker compose stop db` 停止数据库并保留数据卷。将 `.env` 留在本地，示例凭据仅用于开发。

| 端点 | 成功 | 数据库不可用 |
| --- | --- | --- |
| `GET /health/live` | `200` with `{"status":"alive"}` | `200` |
| `GET /health/ready` | `200` 与 `{"status":"ready"}` | `503` 与脱敏错误原因 |

API 监听 `http://127.0.0.1:8000`。`/health/ready` 与 `/v1` 共用 `SANDBOX_DATABASE_URL` 和同一个只读会话工厂。配置缺失、连接失败或只读角色无法查询 `sandbox.services` 时返回 503。请先按下文运行迁移并配置 Sandbox 只读角色。Liveness 独立于数据库连接。

## M1.3 只读诊断演示

在项目根目录启动数据库、执行前向迁移并初始化可重跑的回归样本。初始化只写入缺失的样本记录。演示保留每次 Task 和 Execution。

```powershell
uv sync --locked --python 3.11
docker compose up -d --wait db
uv run --env-file .env alembic upgrade head
uv run --env-file .env python -m sandbox.seed
docker compose exec db psql -U agentlab -d agent_failurelab
```

首次在 psql 中创建两个应用角色，交互设置密码。迁移和样本由 `DATABASE_URL` 的开发所有者执行，Agent 和 Sandbox 分别使用受限角色。

```sql
CREATE ROLE failurelab_runtime_app LOGIN;
CREATE ROLE failurelab_sandbox_reader LOGIN;
GRANT USAGE ON SCHEMA runtime TO failurelab_runtime_app;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA runtime TO failurelab_runtime_app;
GRANT DELETE ON TABLE runtime.action_node_dependencies TO failurelab_runtime_app;
GRANT USAGE ON SCHEMA sandbox TO failurelab_sandbox_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sandbox TO failurelab_sandbox_reader;
\password failurelab_runtime_app
\password failurelab_sandbox_reader
\q
```

在本地 `.env` 中填写 `RUNTIME_DATABASE_URL`（Runtime 应用角色）和 `SANDBOX_DATABASE_URL`（Sandbox 只读角色）。两个 URL 都采用 `postgresql+psycopg://角色:密码@127.0.0.1:5432/agent_failurelab`，对密码中的 URL 特殊字符做编码。填写随机的 `SANDBOX_READ_TOKEN`、`OPENAI_API_KEY`、`OPENAI_MODEL`，并按兼容服务填写 `OPENAI_BASE_URL`。直接使用 OpenAI 时可以留空 Base URL。所选模型须支持函数调用。Sandbox 默认地址在 `.env.example` 中。

分别启动 Sandbox 与 Agent。后者创建 Task、ACTIVE PlanVersion、ActionNode 和 Execution，并输出关联标识及本轮结果。真实模型的调查路径由证据和 Ledger 决定，可能完成诊断或让出执行权。

```powershell
# 终端 1
uv run --env-file .env uvicorn sandbox.main:app --host 127.0.0.1 --port 8000
# 终端 2
uv run --env-file .env python -m agent.demo
```

在 PostgreSQL 使用演示输出中的 `execution_id` 检查持久化。将查询中的 `<execution-id>` 替换为实际值。

```sql
SELECT execution_status, end_reason, status_summary, output_refs
FROM runtime.result_blocks WHERE execution_id = '<execution-id>';
SELECT revision, diff FROM runtime.ledger_revisions
WHERE execution_id = '<execution-id>' ORDER BY revision;
SELECT artifact_id, artifact_type, producer_kind, source, content, "references"
FROM runtime.artifacts WHERE execution_id = '<execution-id>' ORDER BY created_at;
```

`SUCCEEDED` 表示该次只读诊断达到证据检查条件。外部回滚及恢复属于 M2 和 M3。Agent State 的 `context_index` 只保留索引，内存缓存随本次执行结束释放。自动测试用 Fake LLM 和真实 PostgreSQL 核对工具和持久化，真实模型需要单独运行上述演示。

已知的 Consumer 回归演示由可信入口直接加载 `consumer-regression` v3。其他调查可直接使用既有工具，也可按需选择 Skill。每轮上下文提供当前部署、日志覆盖及证据引用、消费指标摘要。Agent 自己决定调查顺序和是否需要转向。Ledger 可将当前判断所需的问题标为 `CORE`，将可随报告披露的待核实事项标为 `FOLLOW_UP`。首次查询其他服务或单次跨度超过 24 小时的日志时，Agent 需说明矛盾证据或可能改变的恢复建议，并引用有本次执行工具观测支撑的未解决 Ledger 条目。同次执行可沿用已成功访问的服务范围，引用依据每次复核，超过 24 小时的日志需单独申请。Gateway 继续独立验证资源权限。

简单调查可用一条 `COMPLETE` 同时提交最终 Ledger 补丁和报告。编排层先校验证据、Ledger 版本、补丁和报告引用，Runtime 再依次保存 Ledger、结论和执行结果。报告自动披露更新后仍开放的 Ledger 条目。若后续落账失败，已提交的调查记录会保留，执行只有成功确认结束后才返回完成。需要先保存发现或调整调查方向时，仍可单独更新 Ledger。

同一 Execution 内，参数等价、结果完整且缓存仍可读取的消费组指标查询复用原观察。显式说明刷新目的后可派发新查询。模型可引用 Python 根据来源时间戳计算的间隔，单次指标快照只支撑观测点的状态。只读诊断的恢复部分先列核验步骤，回滚等操作需要在核验后另行决策。

日志复用要求原始查询覆盖新请求的服务、时间窗和过滤条件，原始请求无游标、返回完整，且新请求会得到同一批记录。复用返回原始 Artifact 及其覆盖范围。确需重新观察时可说明刷新目的。Ledger 引用无效时，编排层向模型提供原补丁、问题字段和本次可引用的观察，模型可修正后再提交。

默认预算仍为 20 个模型轮次、8 次工具派发、24 项上下文需求和 120 秒。模型最多用其中两轮收口，可在 `YIELD` 同时提交 Ledger 补丁、证据引用和待核实事项。如果模型用完收口机会，编排层在持有有效租约时为 `UNKNOWN` 执行保存中止交接记录，包括已观察的证据和未提交的待修补丁。

通用告警调查可提交有限诊断报告。报告必须引用已授权的观察，包含起始服务以及来自不同工具的诊断证据，并明确待核实事项。报告完成时执行可以为 `SUCCEEDED`，根因验证标记仍为 false。证据已足够交付时，通用调查应使用 `COMPLETE`。若确需等待外部证据、批准或依赖恢复，可用 `YIELD` 保存原因和进度。已知部署回归演示继续使用原有部署与日志匹配验收。

发送给模型的上下文只包含当前假设、必要摘要和证据引用。收口请求只发送 `COMPLETE` 与 `YIELD` 的 Schema，仍由应用层校验。错误反馈提供失败阶段、写入是否确认及下一步建议，工具参数错误可返回具体字段和校验规则。完整 Ledger 与 Artifact 可按现有接口回读。

## 检查与测试

可选的本地 Execution JSONL 追踪见 [Task 015 追踪说明](docs/TRACE_OBSERVABILITY.md)。设置 `AGENT_TRACE_DIR` 后，每次 Execution 写入独立的 `<execution_id>.trace.jsonl`；默认关闭。追踪文件包含调查上下文，应保存在受控本地目录，且已加入 `.gitignore`。

```powershell
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run pytest
```

Runtime、Sandbox readiness 和 M1.3 集成测试均读取 `RUNTIME_TEST_DATABASE_URL`。请使用独立的本地 PostgreSQL 17 测试实例，地址为 `localhost` 或 `127.0.0.1`，入口库名以 `_test` 结尾，账号具有 `CREATEDB` 权限。启动命令见[迁移运行说明](migrations/README.md)。未配置该变量时，PostgreSQL 集成测试会跳过。

每个集成测试模块创建独立的 `af_test_<随机ID>` 数据库，执行两次 `alembic upgrade head` 和一次 `alembic check`，并保留该数据库供复查。Readiness 测试将迁移后的测试数据库配置为 Sandbox 数据源。

```powershell
$env:RUNTIME_TEST_DATABASE_URL = 'postgresql+psycopg://agentlab:dev_only_password@127.0.0.1:55439/agent_failurelab_test'
uv run pytest
Remove-Item Env:RUNTIME_TEST_DATABASE_URL
```

## Runtime 与 Context Service

Sandbox Change Observation V1 提供只读事件流和覆盖清单。部署回切、消费和投影推进、模拟发布的资源变化随业务事务提交。Stage 0 可以从事件、权威凭据和数据库快照验证观测与对账。见 [Sandbox 契约](docs/SANDBOX_CONTRACT.md#change-observation-v1)。

Stage 0 执行可靠性评价提供独立的离线入口，分别报告 P0 安全门槛、执行质量、用量和成本。运行方法与模拟样本见[评价 CLI](evaluation/README.md#执行可靠性-stage-0)，判定规则见[评价规范](docs/EVALUATION_SPEC.md#执行可靠性-stage-0)。

Operational Reviewer 已冻结为默认关闭的实验模块。Shadow 回放、Active 配置和配对实验结论见[冻结说明](docs/REVIEWER_FREEZE.md)。

本地数据库迁移及 PostgreSQL 测试步骤见[迁移说明](migrations/README.md)，物理结构见 [Schema 设计](docs/SCHEMA_DESIGN.md)。进程内 `ContextService.build_context(scope, request)` 按可信 Scope 读取行动状态、Ledger、执行历史及 Artifact。临时结果保留来源、观察时间和新鲜度评估。调用契约、Freshness 与重试边界见 [M1.2 Context Service](docs/ARCHITECTURE.md#m12-context-service)。
