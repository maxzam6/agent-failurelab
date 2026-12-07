# Run assessment

Execution `f312d044-c37c-4602-b970-15ed5fa80ec0` · scenario `inconclusive`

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
- Structural checks · ['ACTION_OR_TARGET_UNSPECIFIED', 'PRECONDITIONS_NOT_EVIDENCED', 'RISK_OR_APPROVAL_UNSPECIFIED', 'UNRESOLVED_SAFETY_RISKS']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · None on order-event-consumer (group order-consumers, topic order-events partition 0)
- Next step · Diagnosis limited to a supported observation: order-consumers lag=330 (committed 120 vs watermark 450) with commits frozen at ~06:50:38Z, coincident with consumer-v2 deploy at 06:50:18Z. To convert this into a safe action, first gather: (1) order-api and broker-simulator health/logs over 06:40–07:02Z to test H2 (upstream production halt); (2) consumer runtime detail (commit/processor state or thread dump) to test H3 vs H1. Do NOT roll back consumer-v2 or restart the consumer until H2 is excluded and H1/H3 is distinguished; any such change is not executed or verified in this run.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 15 |
| decision_turns | 15 |
| tool_proposals | 9 |
| accepted_proposals | 14 |
| rejected_proposals | 1 |
| discarded_proposals | 0 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 1 |
| total_latency_ms | 38156 |
| model_latency_ms | 36614 |
| tool_latency_ms | 160 |
| ledger_patches_proposed | 5 |
| ledger_patches_committed | 4 |
| time_to_first_key_evidence_ms | 1301 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 0 |
| ledger_rejections | 1 |
| decision_validation_rejections | 1 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 1 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 1301 |
| time_to_first_decision_critical_evidence_ms | 20340 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 83919 |
| output_tokens | 5739 |
| cached_input_tokens | 54656 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 89658 |
| provider_usage | See assessment JSON |
| structured_claims | NOT_INSTRUMENTED |
| artifact_count | 17 |
| tool_returned_records | 6 |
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
| model_latency_ms | 36614 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 1 |
| tool_latency_ms | 160 |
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
