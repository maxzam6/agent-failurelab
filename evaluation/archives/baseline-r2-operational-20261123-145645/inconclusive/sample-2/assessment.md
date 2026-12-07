# Run assessment

Execution `3dba2d58-0929-4e90-8866-0c9e701d1f92` · scenario `inconclusive`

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

- Readiness · BLOCKED
- Structural checks · ['FINDING_LINK_MISSING', 'OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT', 'PRECONDITIONS_NOT_EVIDENCED', 'RISK_OR_APPROVAL_UNSPECIFIED', 'UNRESOLVED_SAFETY_RISKS', 'DECLARED_READINESS_NOT_CONFIRMED']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · read_only_diagnosis on order-event-consumer (consumer group order-consumers, topic order-events partition 0)
- Next step · Do not take a repair action yet. The lag is confirmed at the consumer group offset (partition 0, offset 120, stale ~700s) with order-projection mirroring it (projection_offset=120). Before any restart/rollback consideration, disprove the upstream-stall alternative: (1) read broker-simulator health/delivery to confirm new events are still being produced to order-events (high_watermark moving 120→450 suggests production continues, but arrival vs consumption must be separated); (2) pull order-event-consumer logs across a wider window with parser/deserialization and producer context (the current log states those details were unavailable) to see whether v2 is receiving-but-not-committing; (3) inspect other partitions/topics of order-consumers. If evidence shows v2 receiving and failing to commit, a targeted consumer-v2 restart or rollback becomes the candidate action, but that is a state change requiring human approval and is NOT executed in this read-only run.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 12 |
| decision_turns | 12 |
| tool_proposals | 9 |
| accepted_proposals | 12 |
| rejected_proposals | 0 |
| discarded_proposals | 0 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| total_latency_ms | 31051 |
| model_latency_ms | 29706 |
| tool_latency_ms | 120 |
| ledger_patches_proposed | 3 |
| ledger_patches_committed | 3 |
| time_to_first_key_evidence_ms | 1330 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 1 |
| ledger_rejections | 0 |
| decision_validation_rejections | 0 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 0 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 1330 |
| time_to_first_decision_critical_evidence_ms | 15647 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | 30912 |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 66756 |
| output_tokens | 4310 |
| cached_input_tokens | 43520 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 71066 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 17 |
| tool_returned_records | 5 |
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
| model_latency_ms | 29706 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| tool_latency_ms | 120 |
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
