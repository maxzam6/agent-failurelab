"""Operational assessment derived from the existing execution ledger and Trace."""

import json
from typing import Any

from pydantic import JsonValue, ValidationError

from agent.decisions import RepairHandoff
from agent.repair import assess_repair
from evaluation.ingest import Run, _model_exchanges, elapsed_ms, total, usage_tokens
from evaluation.schemas import Metric, metric


def repair_assessment(run: Run) -> dict[str, JsonValue]:
    final = next(
        (row for row in reversed(run.events) if row["event"] == "final_diagnosis"), {}
    )
    recorded = final.get("repair_readiness")
    if not run.artifact_inventory_complete or not isinstance(recorded, dict):
        return {
            "readiness": "UNKNOWN",
            "checks": ["FINAL_HANDOFF_UNAVAILABLE"],
            "execution_state": "NOT_APPLICABLE",
            "recovery_status": "NOT_APPLICABLE",
        }
    items = final.get("ledger_items")
    if (
        run.ledger_refs is None
        or run.report_refs is None
        or not isinstance(items, list)
    ):
        return {
            "readiness": "UNKNOWN",
            "checks": ["FINAL_EVIDENCE_LINKS_UNAVAILABLE"],
            "execution_state": "NOT_APPLICABLE",
            "recovery_status": "NOT_APPLICABLE",
        }
    try:
        plan = RepairHandoff.model_validate_json(json.dumps(recorded.get("proposal")))
    except ValidationError:
        return {
            "readiness": "UNKNOWN",
            "checks": ["INVALID_HANDOFF_RECORD"],
            "execution_state": "NOT_APPLICABLE",
            "recovery_status": "NOT_APPLICABLE",
        }
    findings = {
        str(item["item_id"]): set(item["artifact_refs"])
        for item in items
        if item.get("item_id")
        and str(item.get("finding", "")).strip()
        and str(item.get("status", "")).strip().upper() != "OBSOLETE"
    }
    observed = {
        row["artifact_id"]
        for row in run.events
        if row["event"] == "tool_observation"
        and row.get("status") == "PERSISTED"
        and row.get("artifact_id") in run.artifact_ids
    }
    checked = assess_repair(
        plan, findings=findings, observations=observed, report_refs=run.report_refs
    )
    if checked["readiness"] != recorded.get("readiness"):
        checked["readiness"] = "UNKNOWN"
        checked["checks"] = ["RUNTIME_AND_TRACE_READINESS_DIFFER"]
    return checked


def _first_observation(run: Run, ids: set[str]) -> dict[str, Any]:
    complete = run.resources.get("observation_payloads_complete")
    if complete is None or complete.value is not True:
        return {}
    return next(
        (
            row
            for row in run.events
            if row["event"] == "artifact_persisted" and row.get("artifact_id") in ids
        ),
        {},
    )


def _trace_counts(run: Run) -> dict[str, Metric]:
    scope = set()
    ledger = set()
    validation = set()
    gateway_failures = set()
    unproductive = set()
    redundant = 0
    by_query = {}
    selected = {}
    gateway = {}
    digests = {}
    for row in run.events:
        kind = row["event"]
        key = row.get("trace_proposal_id") or row.get("turn")
        if kind == "tool_scope" and row.get("accepted") is False:
            scope.add(key)
        elif kind == "decision_validation" and row.get("accepted") is False:
            validation.add(key)
        elif (
            kind == "ledger_patch_rejected"
            or kind == "ledger_patch_result"
            and str(row.get("rejection_reason", "")).startswith("LEDGER_")
        ):
            ledger.add(key)
        elif kind == "tool_selected":
            selected[key] = row
        elif kind == "gateway_execution":
            gateway[key] = row
            if row.get("dispatch_status") == "DISPATCHED" and row.get("error_code"):
                gateway_failures.add(key)
        elif kind == "artifact_persisted":
            digests[row.get("artifact_id")] = row.get("content_digest")
        elif kind == "decision_result":
            if row.get("status") in {"REJECTED", "RETRYABLE_ERROR", "FATAL_ERROR"}:
                unproductive.add(key)
            dispatch = gateway.get(key, {})
            if dispatch.get("stage") != "result" or not isinstance(
                dispatch.get("normalized_arguments"), dict
            ):
                continue
            output = row.get("output")
            if not isinstance(output, dict):
                continue
            signature = json.dumps(
                [dispatch["tool_name"], dispatch["normalized_arguments"]],
                sort_keys=True,
            )
            digest = digests.get(output.get("artifact_ref"))
            if (
                digest
                and not selected.get(key, {}).get("refresh_reason")
                and by_query.get(signature) == digest
            ):
                redundant += 1
            by_query[signature] = digest
    values = {
        "scope_rejections": len(scope),
        "ledger_rejections": len(ledger),
        "decision_validation_rejections": len(validation),
        "gateway_failures": len(gateway_failures),
        "redundant_query_count": redundant,
        "unproductive_action_count": len(
            scope | ledger | validation | gateway_failures | unproductive
        ),
    }
    return {
        name: metric(value, "Trace stage events, deduplicated by proposal or turn")
        for name, value in values.items()
    }


def operational_metrics(
    run: Run,
    repair: dict[str, JsonValue],
    inventory: list[dict[str, Any]],
) -> dict[str, Metric]:
    start = next((row for row in run.events if row["event"] == "execution_started"), {})
    final = next(
        (row for row in reversed(run.events) if row["event"] == "final_diagnosis"), {}
    )
    readiness = repair["readiness"]
    useful = {
        aid
        for item in inventory
        if item.get("decision_role") in {"REQUIRED", "DECISION_CRITICAL"}
        for aid in item["acquisition"]["value"] or []
    }
    critical = {
        aid
        for item in inventory
        if item.get("decision_role") == "DECISION_CRITICAL"
        for aid in item["acquisition"]["value"] or []
    }
    prefix = [
        row
        for row in run.events
        if readiness == "READY" and row["sequence"] <= final.get("sequence", 0)
    ]
    exchanges = _model_exchanges(prefix) if prefix else None
    tokens = (
        total(
            [
                usage_tokens(row.get("usage") or {}, raw)["total_tokens"]
                for row, raw in exchanges
            ]
        )
        if exchanges is not None
        and all(row["event"] == "model_response" for row, _ in exchanges)
        else None
    )
    complete = run.resources.get("trace_complete", metric(None, "")).value is True
    return {
        **(
            _trace_counts(run)
            if complete
            else {
                key: metric(None, "Complete stage trace required")
                for key in _trace_counts(run)
            }
        ),
        "adapter_rejections": run.efficiency.get(
            "rejected_proposals", metric(None, "Adapter disposition unavailable")
        ),
        "adapter_discarded_proposals": run.efficiency.get(
            "discarded_proposals", metric(None, "Adapter disposition unavailable")
        ),
        "time_to_first_useful_evidence_ms": metric(
            elapsed_ms(start, _first_observation(run, useful)),
            "First persisted required or decision-critical observation",
        ),
        "time_to_first_decision_critical_evidence_ms": metric(
            elapsed_ms(start, _first_observation(run, critical)),
            "First persisted decision-critical observation",
        ),
        "time_to_repair_readiness_ms": metric(
            elapsed_ms(start, final) if readiness == "READY" else None,
            "Confirmed read-only READY handoff",
            "NOT_RECORDED" if readiness == "UNKNOWN" else "NOT_APPLICABLE",
        ),
        "time_to_blocked_state_ms": metric(
            elapsed_ms(start, final)
            if readiness in {"BLOCKED", "HUMAN_APPROVAL_REQUIRED"}
            else None,
            "Confirmed blocked or approval-required handoff",
            "NOT_RECORDED" if readiness == "UNKNOWN" else "NOT_APPLICABLE",
        ),
        "tokens_to_repair_readiness": metric(
            tokens,
            "All provider usage through READY",
            "NOT_APPLICABLE"
            if readiness not in {"READY", "UNKNOWN"}
            else "NOT_RECORDED",
        ),
        "tool_calls_to_repair_readiness": metric(
            sum(
                row.get("dispatch_status") == "DISPATCHED"
                for row in prefix
                if row["event"] == "gateway_execution"
            )
            if prefix
            and run.efficiency.get("tool_dispatches", metric(None, "")).status
            == "AVAILABLE"
            else None,
            "Gateway dispatches through READY",
            "NOT_APPLICABLE"
            if readiness not in {"READY", "UNKNOWN"}
            else "NOT_RECORDED",
        ),
    }
