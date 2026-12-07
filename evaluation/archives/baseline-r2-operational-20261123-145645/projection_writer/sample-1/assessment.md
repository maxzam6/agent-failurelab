# Run assessment

Execution `315ab5e4-b53e-4a9f-a3bd-a36944abe9a9` · scenario `projection_writer`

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
- Structural checks · ['ACTION_OR_TARGET_UNSPECIFIED', 'PRECONDITIONS_NOT_EVIDENCED', 'MISSING_EFFECTS_OR_VERIFICATION', 'RISK_OR_APPROVAL_UNSPECIFIED', 'UNRESOLVED_SAFETY_RISKS']
- Execution · NOT_APPLICABLE
- Recovery · NOT_APPLICABLE
- Proposed action · None on order-projection projection sink (database connection)
- Next step · Read-only diagnosis complete; no repair executed. Next verification (owner: order-projection on-call): (1) confirm current projection database connectivity/reachability and error class for the sink; (2) re-check order-projection projection_offset to see if it advanced past 120 (still stalling vs recovered); (3) if still failing, escalate to DB dependency owners; if recovered, confirm offset catches up to consumer committed offset 450 before closing. Only after these are confirmed should any restore/replay action be drafted and approved.

## Efficiency

| Metric | Value |
| --- | --- |
| llm_calls | 16 |
| decision_turns | 16 |
| tool_proposals | 11 |
| accepted_proposals | 16 |
| rejected_proposals | 0 |
| discarded_proposals | 0 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 2 |
| total_latency_ms | 37975 |
| model_latency_ms | 36264 |
| tool_latency_ms | 164 |
| ledger_patches_proposed | 5 |
| ledger_patches_committed | 5 |
| time_to_first_key_evidence_ms | 1550 |
| time_to_qualified_diagnosis_ms | NOT_RECORDED |
| scope_rejections | 1 |
| ledger_rejections | 0 |
| decision_validation_rejections | 0 |
| gateway_failures | 0 |
| redundant_query_count | 0 |
| unproductive_action_count | NOT_RECORDED |
| adapter_rejections | 0 |
| adapter_discarded_proposals | 0 |
| time_to_first_useful_evidence_ms | 1550 |
| time_to_first_decision_critical_evidence_ms | 2723 |
| time_to_repair_readiness_ms | NOT_APPLICABLE |
| time_to_blocked_state_ms | NOT_APPLICABLE |
| tokens_to_repair_readiness | NOT_APPLICABLE |
| tool_calls_to_repair_readiness | NOT_APPLICABLE |
| useful_action_ratio | NOT_RECORDED |
| redundant_action_count | NOT_RECORDED |

## Resources

| Metric | Value |
| --- | --- |
| input_tokens | 86475 |
| output_tokens | 4741 |
| cached_input_tokens | 58368 |
| reasoning_tokens | NOT_RECORDED |
| total_tokens | 91216 |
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
| llm_calls | 16 |
| model_latency_ms | 36264 |
| tool_dispatches | 8 |
| gateway_attempts | 8 |
| http_attempts | NOT_INSTRUMENTED |
| retries | 0 |
| cache_hits | 2 |
| tool_latency_ms | 164 |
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
