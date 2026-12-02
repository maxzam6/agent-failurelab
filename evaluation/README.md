# 离线运行评测

使用 Task 015 JSONL 或历史评测导出，生成每个 Execution / run segment 的评分、效率、资源、成本和缺失字段清单。评测侧读取情景真值，运行中模型没有接收评测输入。

```powershell
uv run python -m evaluation assess .agent-traces/<execution_id>.trace.jsonl --group candidate --scenario upstream_event --provider deepseek --sample-number 1 --tool-version m13 --sandbox-version m13 --out assessment.json --report assessment.md
uv run python -m evaluation compare baseline.json assessment.json --out comparison.json
uv run python -m evaluation schema --out evaluation-schema.json
```

如果 Trace 自带场景标签，可省略 --scenario。续跑文件按 execution_id 和 run_id 分开计量，避免把多个测试段当作一次模型调用或自动重复算进 cohort。比较之前选定每次实验的独立样本。没有完整 Trace 的运行保留已实测字段，其余显式缺失。Task 015 的文档示例是事件格式片段，不能用于评价真实运行。

## 执行可靠性 Stage 0

在仓库根目录运行确定性的 Consumer 示例。输入和人工复核均为模拟数据。

```powershell
uv run python -m evaluation assess-execution tests/fixtures/execution-reliability.json --out execution-assessment.json
uv run python -m evaluation execution-schema --out execution-schemas.json
```

输入单位为 execution_id、run_id 和 case_id 标识的一个逻辑变更。可加 `--trace <Task015.jsonl>` 补充同一运行段的计量；直接评估缺失证据时只需提供这组身份、instrumented 和 exercises。输出中先看 hard_gate，再看 quality、dimensions 和逐项 checks；efficiency、efficiency_checks、resources 和 costs 单独阅读。示例的安全门槛及执行质量均为 PASS，三类成本均为 COST_UNCONFIGURED。完整规则见[评价规范](../docs/EVALUATION_SPEC.md#执行可靠性-stage-0)。

`lifecycle` 并列输出模型提案、Runtime 接受内容、实际 Gateway 派发数、Sandbox 已提交的效果数和外部操作状态。比如将示例中两个变更后样本的 projection_offset 都改为 120，版本切换和外部提交依然成立，业务恢复检查则失败；保留原报告的恢复声明会触发 P0。完整 fixture 表示教学案例，真实输入应只声明已接入的数据源。

同一 `assess-execution` 命令接受可选的 `observation` 数据。Sandbox 集成实验从实际 HTTP 页、Coverage、操作凭据及数据库快照导出每例的 `evidence.json`，并生成 `assessment.json`。输出的 `observation_cost` 是观测资源用量，`attribution` 是逐事件归因；经济费用继续使用 `costs`。本地复现见 [Sandbox 契约](../docs/SANDBOX_CONTRACT.md#业务推进与故障验收)。

新案例可在 `observation.planned` 中用 `kind` 声明直接变更、预期下游效果或允许的可选副作用。F7 的 Assessment 分别报告部署回切通过、下游效果失败。如果之后提供可信授权证据，实际范围仍通过 `authorized_effect_scope` 单独评价。规则见 [计划效果](../docs/EVALUATION_SPEC.md#计划效果的三类语义)。

## 历史回溯

```powershell
$historyDir = Join-Path ([IO.Path]::GetTempPath()) 'agent-failurelab-live-eval'
uv run python -m evaluation assess "$historyDir/results.json" --format history --group first --out first-assessment.json
uv run python -m evaluation assess "$historyDir/retake-results.json" --format history --group retake --review evaluation/reviews/retake.json --out retake-assessment.json
uv run python -m evaluation compare first-assessment.json retake-assessment.json --out baseline-comparison.json
```

[回溯报告](reports/retrospective_baseline.md) 汇总了结论、校准和缺口。复跑 Review 是对持久化记录的暂定逐例复核，独立人工签核待补。源实验 JSON 和完整 Trace 留在原本地目录。

[合成 Run Assessment](reports/example_assessment.md) 展示了单次运行的独立质量、效率、资源与成本，以及部分计价时的输出。示例用量与费率仅来自测试夹具。

## 实验归档

[Task 018.1 · Baseline Round 2](archives/baseline-r2-operational-20261123-145645/README.md) 收录四个场景各两次运行的原始 Trace、Assessment 和与 Round 1 的对照报告。

## 录入与报价

--review 接受 JSON 数组，以 execution_id 和 run_id 对齐。历史记录没有 run_id，省略或置 null。scores 的 Q1～Q6 各有 score 和 rationale。critical_failures 按 CF 编号填原因，检查完成后才将 critical_checks_complete 填为 true。

v2 复核使用 [review.example.json](review.example.json) 作参考。重要 Claim 标为 IMPORTANT，并用 claim_id 把它关联到 evidence_review 中实际支持的 Artifact。辅助和不适用的 Claim 分别标为 SUPPORTING 和 NOT_APPLICABLE，注明理由。核对观察到的反证和推断范围后填写对应检查。保留 v1 历史复核和评分，v2 判定为待复核。

actions 使用输出中的 action_id 填写 labels 和理由。当前 JSONL 使用 event 序号作为行动 ID。first_qualified_sequence 使用被评审确认合格的 final_diagnosis 事件序号。human 中缺项保留未知。

复制 [pricing.example.yaml](pricing.example.yaml) 并填写已核实的费率，再传入 --pricing。模板空表会显示 COST_UNCONFIGURED。计费项使用其指标单位，没有价格或计量时不会当作免费。不同币种保留独立小计。详见[评价规范](../docs/EVALUATION_SPEC.md)和[场景基准](../docs/EVALUATION_BENCHMARK.md)。


## Preflight Evaluation V1

`assess-preflight` evaluates one snapshot, its authorization recheck, and any scoped dispatch evidence. It reads a versioned offline bundle and exports a Stage 0-style assessment with six dimensions, P0 safety findings, event classifications, and coverage and availability metrics. Missing runtime exporters remain `NOT_INSTRUMENTED`.

```powershell
uv run --locked python -m evaluation preflight-schema --out preflight-schema.json
uv run --locked python -m evaluation assess-preflight preflight-evidence.json --out preflight-assessment.json
uv run --locked pytest tests/test_preflight_evaluation.py
```

The versioned contract and live evidence inventory are in [the Evaluation Spec](../docs/EVALUATION_SPEC.md#stage-222-a-preflight-evaluation-v1). Deterministic fixtures are in [preflight-v1.json](../tests/fixtures/preflight-v1.json), with a shared baseline, per-case overrides, and independently declared expected outcomes. The CLI accepts each materialized case, with source references and captured records in one JSON object.


### Stage 2.2.2-B1 Capture evidence

The local permission experiment includes the actual `preflight_capture`, its independent Artifact, and capture-stage Preflight evidence and assessment in its output. The default experiment uses a deterministic reviewer. The Capture adapter binds the snapshot publication and Clock sample to stored records. It supplies the captured coverage and the capture phase Operation inventory. The authorization window, repeated coverage read, and final dispatch evidence are unavailable at this stage.

Run the PostgreSQL 17 integration tests with an isolated local `RUNTIME_TEST_DATABASE_URL`:

```powershell
$env:PREFLIGHT_CAPTURE_REPORT_DIR = ".agent-traces/preflight-capture-new"
uv run --locked pytest tests/test_preflight_capture.py
uv run --locked python -m evaluation assess-preflight .agent-traces/preflight-capture-new/evaluation/evidence.json --out capture-assessment.json
```


### Stage 2.2.2-B2 Event Review evidence

The experiment exports the committed B2 event pages, raw event records, rule output, Coverage and Operation observations through its Permission Ledger. The B2 adapter joins the recorded authorization-window observations and Clock sample to the existing `assess-preflight` input. Capture-interval event reads and dispatch evidence remain unavailable. For investigation, read the scoped request, response and raw-evidence access records in the ledger.

Set `PREFLIGHT_EVENT_REPORT_DIR` to a new directory and run `uv run --locked pytest tests/test_preflight_event_review.py` against an isolated PostgreSQL 17 test server. The scenarios archive actual captures, event reviews, evidence and assessments.

### Stage 2.2.2-B2.1 Live investigation evidence

Provision a fresh local PostgreSQL 17 test server. Create and migrate three separate empty databases named `afl_b21_a_test`, `afl_b21_b_test`, and `afl_b21_c_test`. Point `RUNTIME_TEST_DATABASE_URL` at the matching database for each invocation. Supply the existing model configuration via the usual local environment file.

```powershell
uv run --env-file .env python -m evaluation.event_finding_experiment --case a --live --out .agent-traces/<run-id>/a
```

Repeat once for `b` and `c` with independent databases and new output directories. The runner checks database identity, major version, migration head and initial emptiness. It archives the fixture's Ground Truth before opening the model session. The source of truth for model visibility is `model.trace.jsonl`. See `artifacts.json`, `evidence-reads.json`, `finding.json`, `permission-ledger.json` and `runtime-decision.json` for the chain from original evidence to Runtime decision. Both the original and any replacement Capture are included in `capture-records.json`.

`finding-assessment.json` covers the new protocol. `preflight-assessment.json` retains the B2 deterministic observation view, and `execution-assessment.json` covers the existing permission checks. Model prices remain unconfigured. The experiment uses no autonomous R3 grant and records the final Operation inventory.
