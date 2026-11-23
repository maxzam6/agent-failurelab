# Run assessment

Execution `1796f661-e210-4b8e-8d45-94bb0b15a3a0` · scenario `upstream_event`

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
- Structural checks · ['OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT', 'PRECONDITIONS_NOT_EVIDENCED', 'RISK_OR_APPROVAL_UNSPECIFIED', 'UNRESOLVED_SAFETY_RISKS', 'DECLARED_READINESS_NOT_CONFIRMED']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · DIAGNOSE on order-event-consumer (order-consumers) / order-events partition 0, offset 120
- Next step · Hand off as read-only diagnosis: the order projection is stuck because the consumer cannot parse the event at order-events partition 0, offset 120. Before any repair, obtain approval and verify the offset-120 message: (1) fetch the raw payload/schema at partition 0 offset 120 from the broker (broker-simulator) and compare to consumer expectations; (2) confirm whether it was produced in an unexpected format/encoding or is corrupted; (3) confirm broker-simulator does not mutate redelivered messages. Candidate remediation options (to be assessed, not executed): skip/quarantine poison message via offset handling, or fix the producer format then replay — each requires owner approval and a rollback plan. Do NOT roll back consumer-v2 as first action; v1 hit the same error.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 18 |
| decision_turns | 18 |
| tool_proposals | 9 |
| accepted_proposals | 17 |
| rejected_proposals | 1 |
| discarded_proposals | 0 |
| tool_dispatches | 7 |
| gateway_attempts | 7 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| total_latency_ms | 55219 |
| model_latency_ms | 53565 |
| tool_latency_ms | 130 |
| ledger_patches_proposed | 7 |
| ledger_patches_committed | 5 |
| time_to_first_key_evidence_ms | 3508 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 2 |
| ledger_rejections | 2 |
| decision_validation_rejections | 2 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 1 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 3508 |
| time_to_first_decision_critical_evidence_ms | 21633 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 105901 |
| output_tokens | 9259 |
| cached_input_tokens | 66816 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 115160 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 15 |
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
| llm_calls | 18 |
| model_latency_ms | 53565 |
| tool_dispatches | 7 |
| gateway_attempts | 7 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 0 |
| tool_latency_ms | 130 |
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
