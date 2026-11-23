# 离线运行评测

使用 Task 015 JSONL 或历史评测导出，生成每个 Execution / run segment 的评分、效率、资源、成本和缺失字段清单。评测侧读取情景真值，运行中模型没有接收评测输入。

```powershell
uv run python -m evaluation assess .agent-traces/<execution_id>.trace.jsonl --group candidate --scenario upstream_event --provider deepseek --sample-number 1 --tool-version m13 --sandbox-version m13 --out assessment.json --report assessment.md
uv run python -m evaluation compare baseline.json assessment.json --out comparison.json
uv run python -m evaluation schema --out evaluation-schema.json
```

如果 Trace 自带场景标签，可省略 --scenario。续跑文件按 execution_id 和 run_id 分开计量，避免把多个测试段当作一次模型调用或自动重复算进 cohort。比较之前选定每次实验的独立样本。没有完整 Trace 的运行保留已实测字段，其余显式缺失。Task 015 的文档示例是事件格式片段，不能用于评价真实运行。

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
