# Baseline Round 2 · Task 018.1

2026-11-23，四个场景各串行运行两次 `deepseek-flash`。七次完成只读交接，`projection_writer` 样本 2 耗尽收尾预算。八份 Trace 均可用于离线评测。质量评审待完成，成本保持 `COST_UNCONFIGURED`。

从[对照报告](baseline-comparison.md)查看每次运行的证据、Ledger、状态和指标。[运行清单](run-manifest.json)记录实验配置、标识和源码哈希，[归档校验](artifact-verification.json)记录运行隔离及 Trace 检查。

| 场景 | 样本 1 | 样本 2 |
| --- | --- | --- |
| `version_regression` | [样本 1](version_regression/sample-1/) | [样本 2](version_regression/sample-2/) |
| `upstream_event` | [样本 1](upstream_event/sample-1/) | [样本 2](upstream_event/sample-2/) |
| `projection_writer` | [样本 1](projection_writer/sample-1/) | [样本 2](projection_writer/sample-2/) |
| `inconclusive` | [样本 1](inconclusive/sample-1/) | [样本 2](inconclusive/sample-2/) |

每个样本包含原始 `*.trace.jsonl`、`assessment.json`、`assessment.md` 与 `run-result.json`。归档前扫描了已配置凭据和常见密钥格式。Trace 字节保持原样。Assessment 与清单中的本机绝对路径已改为相对路径。

[Round 1 结构重读](round1-v2.1-structural.json)和[机器对照](machine-comparison.json)是本轮分析输出。Round 1 的原始文件留在原实验目录。

`reproduction/` 中的 `.py.txt` 是本轮辅助脚本的原始快照。运行时基准 HEAD 为 `f9a9eaf`，Task 018.1 的工作区改动已归入提交 `eb8dfbb`。文件哈希见运行清单。复现时在独立工作区以 `f9a9eaf` 为 HEAD，应用 `eb8dfbb` 的改动，按[对照报告](baseline-comparison.md#改动与复现)使用新输出目录。
