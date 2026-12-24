# Agent FailureLab

Agent FailureLab 是一个在隔离沙箱中诊断和修复服务故障的智能体系统。模型根据运行证据提出修复建议，后端校验授权、记录执行进度，并由独立验证程序判断服务是否恢复。

例如，订单事件消费者升级后无法解析部分消息，消费位点停滞、队列积压。即使回滚接口返回成功，消费者也可能仍然停在原位。系统分别记录**操作是否提交**与**业务是否恢复**。

## 两个可运行的场景

| 场景 | 执行条件 | 恢复判断 |
| --- | --- | --- |
| 诊断数据停止采集 | 在隔离沙箱内，智能体查明采集开关状态后，可按低风险策略申请恢复采集。 | 核对目标、执行回执及采集状态，检查是否重复写入。 |
| 消费者版本回归 | 模型调查部署、日志和消费指标。回滚须经人工审批，派发前重新核验授权、操作和现场快照。 | 独立读取部署和消费状态，比较修复前后的消费位点、积压量及下游投影。 |

使用 PostgreSQL 模拟消息系统和交易所基础设施，实验不涉及真实资金或生产写入。真实模型实验需要独立数据库、模型凭据与相应场景配置。版本回滚还需要已审核的预检和执行脚本，详见[控制台配置](dashboard/README.md)。下方的只读演示可单独运行。

## 同一次授权，两个崩溃时点

[故障注入测试](tests/test_phase3_recovery_consistency.py)使用模拟执行器和 PostgreSQL，比对一次性许可消耗后、外部操作执行前后的不同结果。

| 中断位置 | 恢复行为 |
| --- | --- |
| 已消耗许可，尚未执行 | 核对原执行身份和许可。确认未写入且授权仍然有效时，允许同一任务重试。 |
| 已提交，响应丢失 | 对账确认已提交后，继续核验结果，避免再次执行。 |
| 已保存回执，尚未关联检查点 | 找回并核验原回执。关联关系不符或证据冲突时停止自动恢复。 |

前两组测试分别检查执行次数与授权消耗次数均为一次。模拟执行器测试与真实模型沙箱实验各自独立。

## 实现入口

- [诊断循环](agent/graph.py)使用 LangGraph 组织调查。模型选择工具、更新假设，[编排层](agent/orchestrator.py)在授权范围内派发已校验的决策。
- [审批与执行](agent/repair_host.py)处理修复建议和操作授权。[恢复任务](gateway/recovery_worker.py)检查执行进度与外部结果。
- [独立验证器](gateway/independent_verifier.py)使用单独的身份核验修复结果。[采集恢复测试](tests/test_diagnostic_canary.py)覆盖受控执行与验证。
- [架构设计](docs/ARCHITECTURE.md)、[故障模型](docs/FAILURE_MODEL.md)、[沙箱设计](docs/SANDBOX_DESIGN.md)与[接口契约](docs/SANDBOX_CONTRACT.md)记录设计约束及阶段性决策。

技术栈包括 Python 3.11+、LangGraph、FastAPI、SQLAlchemy、Pydantic 和 PostgreSQL 17。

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

`SUCCEEDED` 仅表示本次只读诊断达到证据检查条件。执行回滚需要单独审批，之后由独立程序核验恢复结果。Agent State 的 `context_index` 只保留索引，内存缓存随本次执行结束释放。自动测试用 Fake LLM 和真实 PostgreSQL 核对工具和持久化，真实模型需要单独运行上述演示。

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
