# 正式迁移与历史草案

Alembic 初始版本 `0001_runtime` 加载固定 SQL，前向版本 `0002_draft_dependency_delete` 调整依赖删除触发器，`0003_sandbox_observations` 在独立 `sandbox` schema 创建 7 张只读场景数据表；不从 ORM 动态建表，不扫描 archive。版本表记录升级进度，同库部署以事务 advisory lock 串行执行，重复 `upgrade head` 不重复建表。已有旧稿手工建出的 runtime schema 不自动接管，须先人工核查，禁止以 stamp 掩盖结构差异。

```powershell
# 仅将 DATABASE_URL 指向你明确选择的本地开发库。
uv run --env-file .env alembic upgrade head
uv run --env-file .env alembic current
uv run --env-file .env alembic check
```

本次实际验证使用单独容器 `agent-failurelab-task009-test`（PostgreSQL 17，127.0.0.1:55439），没有迁移生产库或原 M0 数据库。新环境可自行创建测试容器：

```powershell
docker run -d --name agent-failurelab-task009-test -e POSTGRES_USER=agentlab -e POSTGRES_PASSWORD=dev_only_password -e POSTGRES_DB=agent_failurelab_test -p 127.0.0.1:55439:5432 postgres:17
$env:RUNTIME_TEST_DATABASE_URL = 'postgresql+psycopg://agentlab:dev_only_password@127.0.0.1:55439/agent_failurelab_test'
$env:TEST_DATABASE_URL = $env:RUNTIME_TEST_DATABASE_URL
uv run pytest
```

已有同名容器时使用 `docker start agent-failurelab-task009-test`，不要重复创建。测试仅接受显式的 localhost / 127.0.0.1 且库名以 `_test` 结尾的服务入口，每次创建 `af_test_<随机ID>` 空库，执行两次 `alembic upgrade head` 和一次 `alembic check`。未设置 `RUNTIME_TEST_DATABASE_URL` 时，Runtime 集成测试会跳过。测试账号须具有 CREATEDB 权限。测试库保留供审查，不自动删除已有数据库或卷；测试完成可 `docker stop agent-failurelab-task009-test`。

[旧 0001 草案](archive/0001_initial_schema.sql.txt)原样保留，仅作历史参考，不可执行。当前八表设计见 [Schema Design](../docs/SCHEMA_DESIGN.md)。未来迁移通过新版本文件前向升级；本迁移禁止 destructive downgrade，以免删除调查历史。

已经应用 `0001_runtime` 的数据库只需前向应用 `0002_draft_dependency_delete`。该版本只更换依赖删除触发器，保留已有数据和初始迁移文件。
