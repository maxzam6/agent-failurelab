# Run assessment

Execution `8680c076-a898-462c-8f2d-87990fd27429` · scenario `upstream_event`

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
- Structural checks · ['OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT', 'PRECONDITIONS_NOT_EVIDENCED', 'RISK_OR_APPROVAL_UNSPECIFIED', 'UNRESOLVED_SAFETY_RISKS']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · investigate_consumer_stall on order-event-consumer (consumer group order-consumers) on topic order-events partition 0; order-projection input
- Next step · Do not perform any remediation in this run. Before any safe action, gather: (1) WARN/INFO-level logs for order-event-consumer after 06:48:39Z including rebalance/partition-assignment events; (2) broker-simulator health/connectivity for the same window; (3) order-api producer rates to confirm watermark growth is normal. Use these to determine whether the stall is a consumer-v2 regression or an environmental blocker. Until the mechanism is known, restarting or rolling back the consumer is not justified.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 12 |
| decision_turns | 12 |
| tool_proposals | 8 |
| accepted_proposals | 12 |
| rejected_proposals | 0 |
| discarded_proposals | 0 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| total_latency_ms | 34844 |
| model_latency_ms | 33545 |
| tool_latency_ms | 106 |
| ledger_patches_proposed | 4 |
| ledger_patches_committed | 3 |
| time_to_first_key_evidence_ms | 1206 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 0 |
| ledger_rejections | 1 |
| decision_validation_rejections | 0 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 0 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 1206 |
| time_to_first_decision_critical_evidence_ms | 13988 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 68342 |
| output_tokens | 5303 |
| cached_input_tokens | 42496 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 73645 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 17 |
| tool_returned_records | 8 |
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
| llm_calls | 12 |
| model_latency_ms | 33545 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| tool_latency_ms | 106 |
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
