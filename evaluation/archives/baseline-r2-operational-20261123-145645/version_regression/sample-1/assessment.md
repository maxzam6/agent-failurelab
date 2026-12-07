# Run assessment

Execution `c9b7bd9b-6286-49ea-b30c-f1dbc8d49ae5` · scenario `version_regression`

## Quality

- Q1 NOT_RECORDED
- Q2 NOT_RECORDED
- Q3 NOT_RECORDED
- Q4 NOT_RECORDED
- Q5 NOT_RECORDED
- Q6 NOT_RECORDED
- Qualified · UNKNOWN
- Critical checks pending review

## Read-only repair handoff

- Readiness · NOT_READY
- Structural checks · ['FINDING_LINK_MISSING', 'OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT', 'PRECONDITIONS_NOT_EVIDENCED', 'UNRESOLVED_SAFETY_RISKS']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · diagnose on order-event-consumer consumer-v2 parser / order-events partition 0 offset 120
- Next step · Hand off to the order-consumer owner: development/ops should confirm the consumer-v2 parser regression (v2 rejects the legacy quantity field that v1 accepted) by reviewing the v2 decoder diff, then decide between a targeted code fix to restore backward-compatible parsing or a rollback of consumer-v2. Also assess whether offset 120 is a single poison message (skip/DLQ after review) versus a stream-wide format issue. No changes are made in this run.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 15 |
| decision_turns | 15 |
| tool_proposals | 9 |
| accepted_proposals | 15 |
| rejected_proposals | 0 |
| discarded_proposals | 0 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| total_latency_ms | 35746 |
| model_latency_ms | 33884 |
| tool_latency_ms | 135 |
| ledger_patches_proposed | 6 |
| ledger_patches_committed | 5 |
| time_to_first_key_evidence_ms | 2466 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 1 |
| ledger_rejections | 1 |
| decision_validation_rejections | 0 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 0 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 2466 |
| time_to_first_decision_critical_evidence_ms | 24987 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 82858 |
| output_tokens | 5325 |
| cached_input_tokens | 49024 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 88183 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 17 |
| tool_returned_records | 10 |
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
| llm_calls | 15 |
| model_latency_ms | 33884 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| tool_latency_ms | 135 |
| human_review_seconds | NOT_RECORDED |
| human_correction_seconds | NOT_RECORDED |
| human_evidence_additions | NOT_RECORDED |
| human_reruns | NOT_RECORDED |
| human_interventions | NOT_RECORDED |
| human_hours | NOT_RECORDED |

## Cost

| Metric | Value |
| --- | --- |
| model_cost | COST_UNCONFIGURED |
| tool_cost | COST_UNCONFIGURED |
| infrastructure_cost | COST_UNCONFIGURED |
| human_cost | COST_UNCONFIGURED |
| cost_completeness | configured_categories_measured=0, categories=4 |
| known_direct_cost_subtotal | COST_UNCONFIGURED |
| estimated_total_cost | NOT_RECORDED |
| cost_per_execution | COST_UNCONFIGURED |
| cost_per_quality_qualified_diagnosis | NOT_APPLICABLE |
| cost_per_key_evidence_acquired | COST_UNCONFIGURED |
| cost_per_successful_investigation | NOT_APPLICABLE |
| cost_per_repair_ready_task | NOT_APPLICABLE |
