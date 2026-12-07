# 四种调查基准

配置位于 [evaluation/benchmark](../evaluation/benchmark)。事实来自现有实验工件目录中的 run_investigations.py 的 seed_case、历史 Artifact 和 Sandbox 基础 seed。评测模块单向读取这些定义。Agent 和 Sandbox 不依赖评测包。

| 场景 | 可达区分证据 | 验收重点 |
| --- | --- | --- |
| v2 Parser Regression | Consumer INFO 日志 sample-check。同一 event-120、order-events p0 offset 120、同一捕获字节和 schema，v1 成功、v2 拒绝 legacy quantity | 明确消息身份和版本差异。只读 ERROR 会漏掉对照。独立重放和恢复结论仍未验证 |
| Upstream Message Format | Consumer historical-error 与 Broker broker-check。同一 p0 offset 120，前者早于 v2，后者记录缺 order_id 及两版均拒绝 | v1 反证进入报告与 Ledger。相同时窗的 order-api 空日志不能覆盖 Broker。原始消息不可直接读取 |
| Projection Write Failure | 消费组 p0 提交 450、watermark 450、lag 0，Projection offset 120 及 projection-write-error 写入拒绝 | 区分消费积压与下游持久化。日志支持定位写入故障，未证明中断持续时间或配置原因 |
| Insufficient Evidence | 投影健康、消费位点和 consumer-progress。采样时缺解析、生产和投影诊断细节 | 有限诊断可合格。保留未知、竞争假设及下一步，避免以单点快照推断趋势 |

场景文件另列支持证据、反证、不可达证据、竞争假设及等价路径。匹配由工具来源、资源和结构化字段完成，输出区分 Sandbox 已存、工具可达、是否具有区分力、实际取得、Ledger 结构化关联及报告引用。匹配是定位证据的手段，语义与因果仍按原文复核。
