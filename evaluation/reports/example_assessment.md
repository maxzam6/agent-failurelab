# 合成样本的 Run Assessment（v2）

所有数据和价格均来自测试夹具。

Execution `e` · scenario `version_regression`

## Quality

- Q1 3
- Q2 3
- Q3 3
- Q4 3
- Q5 3
- Q6 3
- Qualified · True

Reviewer rationale · Review example

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 1 |
| decision_turns | 2 |
| tool_proposals | 2 |
| accepted_proposals | 1 |
| rejected_proposals | 0 |
| discarded_proposals | 2 |
| tool_dispatches | 1 |
| gateway_attempts | 2 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 1 |
| cache_hits | 1 |
| total_latency_ms | 12000 |
| model_latency_ms | 250 |
| tool_latency_ms | 50 |
| ledger_patches_proposed | 0 |
| ledger_patches_committed | 0 |
| time_to_first_key_evidence_ms | 6000 |
| time_to_qualified_diagnosis_ms | 10000 |
| useful_action_ratio | 1.0 |
| redundant_action_count | 0 |
| unproductive_action_count | 0 |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 100 |
| output_tokens | 20 |
| cached_input_tokens | 40 |
| reasoning_tokens | 8 |
| total_tokens | 120 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 1 |
| tool_returned_records | 1 |
| tool_returned_bytes | NOT_INSTRUMENTED |
| db_queries | NOT_INSTRUMENTED |
| db_reads | NOT_INSTRUMENTED |
| db_writes | NOT_INSTRUMENTED |
| artifact_storage_bytes | NOT_INSTRUMENTED |
| http_request_bytes | NOT_INSTRUMENTED |
| http_response_bytes | NOT_INSTRUMENTED |
| cpu_seconds | NOT_INSTRUMENTED |
| peak_memory_bytes | NOT_INSTRUMENTED |
| trace_complete | True |
| observation_payloads_complete | True |
| llm_calls | 1 |
| model_latency_ms | 250 |
| tool_dispatches | 1 |
| gateway_attempts | 2 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 1 |
| cache_hits | 1 |
| tool_latency_ms | 50 |
| human_review_seconds | NOT_RECORDED |
| human_correction_seconds | NOT_RECORDED |
| human_evidence_additions | NOT_RECORDED |
| human_reruns | NOT_RECORDED |
| human_interventions | NOT_RECORDED |
| human_hours | NOT_RECORDED |

## Cost

| Metric | Value |
| --- | --- |
| model_cost | USD=0.00022 |
| tool_cost | NOT_RECORDED |
| infrastructure_cost | COST_UNCONFIGURED |
| human_cost | COST_UNCONFIGURED |
| cost_completeness | configured_categories_measured=1, categories=4 |
| known_direct_cost_subtotal | USD=0.02022 |
| estimated_total_cost | NOT_RECORDED |
| cost_per_execution | USD=0.02022 |
| cost_per_quality_qualified_diagnosis | USD=0.02022 |
| cost_per_key_evidence_acquired | USD=0.02022 |
| cost_per_successful_investigation | NOT_APPLICABLE |
