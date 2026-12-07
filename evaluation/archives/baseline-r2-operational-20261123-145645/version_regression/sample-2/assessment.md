# Run assessment

Execution `5343e91d-34d1-4295-83fb-6beed32088fc` · scenario `version_regression`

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
- Structural checks · ['PRECONDITIONS_NOT_EVIDENCED', 'UNRESOLVED_SAFETY_RISKS']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · ROLLBACK_DEPLOYMENT on order-event-consumer deployment consumer-v2 (revert to prior version)
- Next step · Read-only handoff: root cause is on the consumer side — consumer-v2 (deployed 06:46:48Z) cannot parse the legacy 'quantity' field and is stuck committing at order-events partition 0 offset 120, leaving lag at 330 while the watermark advances. Proposed remediation to be approved and executed by the service owner: roll back order-event-consumer from v2 to the prior version (v1), which was shown to parse the same bytes. Before that: (1) confirm producer-side deployment history for order-api/broker-simulator in the comparison window to exclude a concurrent format change, and (2) confirm the prior consumer deployment ID/tag and that rollback target is available. This run executed no changes and verified no recovery.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 12 |
| decision_turns | 12 |
| tool_proposals | 9 |
| accepted_proposals | 12 |
| rejected_proposals | 0 |
| discarded_proposals | 0 |
| tool_dispatches | 7 |
| gateway_attempts | 7 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 2 |
| total_latency_ms | 26010 |
| model_latency_ms | 24780 |
| tool_latency_ms | 121 |
| ledger_patches_proposed | 3 |
| ledger_patches_committed | 3 |
| time_to_first_key_evidence_ms | 2405 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 0 |
| ledger_rejections | 0 |
| decision_validation_rejections | 0 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 0 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 2405 |
| time_to_first_decision_critical_evidence_ms | 15535 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 65967 |
| output_tokens | 3683 |
| cached_input_tokens | 44544 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 69650 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 15 |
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
| llm_calls | 12 |
| model_latency_ms | 24780 |
| tool_dispatches | 7 |
| gateway_attempts | 7 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 2 |
| tool_latency_ms | 121 |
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
