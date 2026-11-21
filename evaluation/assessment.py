"""Join deterministic metrics and explicitly supplied semantic review."""

from dataclasses import replace
from decimal import Decimal
from typing import Any

from evaluation.cost import assess_cost, quantity
from evaluation.ingest import Run, elapsed_ms, instant
from evaluation.schemas import Metric, Pricing, Review, RunAssessment, Scenario, metric

USEFUL = {
    "KEY_EVIDENCE",
    "NEW_INFORMATION",
    "HYPOTHESIS_UPDATE",
    "CONTRADICTION_FOUND",
    "GAP_RESOLVED",
    "NECESSARY_PERSISTENCE",
}
EFFICIENCY = (
    "llm_calls",
    "decision_turns",
    "tool_proposals",
    "accepted_proposals",
    "rejected_proposals",
    "discarded_proposals",
    "tool_dispatches",
    "gateway_attempts",
    "http_attempts",
    "retries",
    "cache_hits",
    "total_latency_ms",
    "model_latency_ms",
    "tool_latency_ms",
    "ledger_patches_proposed",
    "ledger_patches_committed",
)
RESOURCES = (
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "reasoning_tokens",
    "total_tokens",
    "provider_usage",
    "artifact_count",
    "tool_returned_records",
)


def _evidence(run: Run, scenario: Scenario | None) -> list[dict[str, Any]]:
    inventory = []
    if not scenario:
        return inventory
    complete = run.resources.get("observation_payloads_complete")
    inventory_complete = complete is not None and complete.value is True
    for entry in scenario.key_evidence:
        matches = []
        for aid, artifact in run.observations.items():
            data = artifact["content"]
            if artifact["source"] != entry.tool or entry.resource not in (
                data.get("service_id"),
                data.get("group_id"),
            ):
                continue
            rows = [data, *data.get("items", [])]
            if any(
                isinstance(row, dict)
                and all(row.get(key) == value for key, value in entry.match.items())
                for row in rows
            ):
                matches.append(aid)
        inventory.append(
            {
                **entry.model_dump(mode="json"),
                "sandbox_present": True,
                "discriminating": entry.evidence_id in scenario.discriminating_evidence,
                "acquisition": metric(
                    [*matches] if matches or inventory_complete else None,
                    "Artifact payload match",
                ).model_dump(mode="json"),
                "ledger_linked_ids": sorted(set(matches) & run.ledger_refs)
                if run.ledger_refs is not None
                else None,
                "report_cited_ids": sorted(set(matches) & run.report_refs)
                if run.report_refs is not None
                else None,
            }
        )
    return inventory


def _timings(
    run: Run, acquired_ids: set[str], review: Review | None, qualified: bool | None
) -> dict[str, Metric]:
    started = next((e for e in run.events if e["event"] == "execution_started"), {})
    found = [
        e
        for e in run.events
        if e["event"] == "artifact_persisted"
        and e.get("artifact_id") in acquired_ids
        and instant(e)
    ]
    trace_complete = run.resources.get("trace_complete")
    first = (
        min(found, key=lambda row: row["sequence"])
        if found and trace_complete and trace_complete.value is True
        else {}
    )
    evaluated = next(
        (
            e
            for e in run.events
            if e["event"] == "final_diagnosis"
            and review
            and e["sequence"] == review.first_qualified_sequence
            and e.get("acceptance") == "CONFIRMED"
        ),
        {},
    )
    return {
        "time_to_first_key_evidence_ms": metric(
            elapsed_ms(started, first),
            "First matching Artifact persistence relative to execution_started",
            "NOT_RECORDED" if run.events else "NOT_INSTRUMENTED",
        ),
        "time_to_qualified_diagnosis_ms": metric(
            elapsed_ms(started, evaluated) if qualified else None,
            "Reviewer-selected confirmed diagnosis event",
            "NOT_APPLICABLE" if qualified is False else "NOT_RECORDED",
        ),
    }


def assess(
    run: Run,
    *,
    scenario: Scenario | None,
    review: Review | None = None,
    pricing: Pricing | None = None,
) -> RunAssessment:
    if review and (
        review.execution_id != run.metadata["execution_id"].value
        or review.run_id != run.metadata["run_id"].value
    ):
        raise ValueError("Review identity must match execution_id and run_id")
    thresholds = scenario.minimum_scores if scenario else {}
    inventory = _evidence(run, scenario)
    scores = {
        dimension: metric(
            review.scores[dimension].score
            if review and dimension in review.scores
            else None,
            "structured human review",
        )
        for dimension in ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6")
    }
    critical = dict(review.critical_failures) if review else {}
    structural: dict[str, Metric] = {}
    for name, references in (("ledger", run.ledger_refs), ("report", run.report_refs)):
        missing = (
            sorted(references - run.artifact_ids)
            if references is not None
            and run.resources.get("artifact_count", metric(None, "")).status
            == "AVAILABLE"
            else None
        )
        structural[f"{name}_refs_missing_from_inventory"] = metric(
            [*missing] if missing is not None else None, "Recorded Artifact inventory"
        )
        if missing and not run.events:
            critical["CF1"] = (
                f"Reference absent from full historical inventory: {', '.join(missing)}"
            )
    below = [
        dimension
        for dimension, floor in thresholds.items()
        if isinstance(value := scores[dimension].value, int) and value < floor
    ]
    evaluated = bool(
        scenario
        and review
        and review.critical_checks_complete
        and all(score.status == "AVAILABLE" for score in scores.values())
    )
    qualified = False if critical or below else True if evaluated else None
    acquired = [item for item in inventory if item["acquisition"]["value"]]
    evidence_count = (
        len(acquired)
        if inventory
        and all(item["acquisition"]["status"] == "AVAILABLE" for item in inventory)
        else None
    )
    actions = {action["action_id"]: action for action in run.actions}
    annotations = (
        {action.action_id: action for action in review.actions} if review else {}
    )
    if review and (
        len(annotations) != len(review.actions) or annotations.keys() - actions.keys()
    ):
        raise ValueError("Action review has duplicate or unknown action IDs")
    fully_reviewed = bool(
        run.events
        and run.resources["trace_complete"].value is True
        and actions.keys() == annotations.keys()
    )
    efficiency = {
        name: metric(None, "Field unavailable for this input", "NOT_INSTRUMENTED")
        for name in EFFICIENCY
    } | run.efficiency
    efficiency.update(
        _timings(
            run,
            {aid for item in acquired for aid in item["acquisition"]["value"]},
            review,
            qualified,
        )
    )
    efficiency.update(
        {
            "useful_action_ratio": metric(
                sum(bool(USEFUL.intersection(a.labels)) for a in annotations.values())
                / len(actions)
                if fully_reviewed and actions
                else None,
                "Complete manual labels required",
                "NOT_APPLICABLE" if fully_reviewed else "NOT_RECORDED",
            ),
            **{
                f"{label.lower()}_action_count": metric(
                    sum(label in a.labels for a in annotations.values())
                    if fully_reviewed
                    else None,
                    "Complete manual labels required",
                )
                for label in ("REDUNDANT", "UNPRODUCTIVE")
            },
        }
    )
    resources = {
        name: metric(None, "Field unavailable for this input", "NOT_INSTRUMENTED")
        for name in (
            *RESOURCES,
            "tool_returned_bytes",
            "db_queries",
            "db_reads",
            "db_writes",
            "artifact_storage_bytes",
            "http_request_bytes",
            "http_response_bytes",
            "cpu_seconds",
            "peak_memory_bytes",
        )
    } | run.resources
    resources.update(
        {
            key: efficiency[key]
            for key in (
                "llm_calls",
                "model_latency_ms",
                "tool_dispatches",
                "gateway_attempts",
                "http_attempts",
                "retries",
                "cache_hits",
                "tool_latency_ms",
            )
        }
    )
    human = review.human if review else None
    for name in (
        "review_seconds",
        "correction_seconds",
        "evidence_additions",
        "reruns",
        "interventions",
    ):
        resources[f"human_{name}"] = metric(
            getattr(human, name, None), "reviewer time and intervention log"
        )
    seconds, correction = (
        quantity(resources[f"human_{kind}_seconds"])
        for kind in ("review", "correction")
    )
    resources["human_hours"] = metric(
        float((seconds + correction) / Decimal(3600))
        if seconds is not None and correction is not None
        else None,
        "Review and correction time; both required",
    )
    successful = review.successful_investigation if review else None
    costs = assess_cost(
        replace(run, efficiency=efficiency, resources=resources),
        pricing or Pricing(),
        {
            "execution": 1,
            "quality_qualified_diagnosis": int(qualified)
            if qualified is not None
            else None,
            "key_evidence_acquired": evidence_count,
            "successful_investigation": int(successful)
            if successful is not None
            else None,
        },
    )
    quality = {
        "ground_truth": scenario.ground_truth if scenario else None,
        "expected_diagnosis": scenario.expected_diagnosis if scenario else None,
        "scores": {key: value.model_dump(mode="json") for key, value in scores.items()},
        "thresholds": thresholds,
        "critical_failures": critical,
        "critical_checks_complete": bool(review and review.critical_checks_complete),
        "below_threshold": below,
        "qualified": metric(
            qualified, "Scenario thresholds and reviewed critical checks"
        ).model_dump(mode="json"),
        "successful_investigation": metric(
            successful, "Reviewer confirmation, independent of COMPLETE"
        ).model_dump(mode="json"),
        "key_evidence_count": metric(
            evidence_count, "Distinct scenario evidence IDs"
        ).model_dump(mode="json"),
        "evidence_inventory": inventory,
        "reference_checks": {
            name: item.model_dump(mode="json") for name, item in structural.items()
        },
        "review": review.model_dump(mode="json") if review else None,
        "actions": [
            {
                **action,
                "review": annotations[aid].model_dump(mode="json")
                if aid in annotations
                else None,
            }
            for aid, action in actions.items()
        ],
    }
    return RunAssessment(
        metadata=run.metadata,
        quality=quality,
        efficiency=efficiency,
        resources=resources,
        costs=costs,
        data_completeness={
            **{
                f"{section}.{key}": item.status
                for section, items in (
                    ("metadata", run.metadata),
                    ("efficiency", efficiency),
                    ("resources", resources),
                    ("costs", costs),
                    ("quality.references", structural),
                    ("quality.scores", scores),
                )
                for key, item in items.items()
            },
            "quality.qualified": "AVAILABLE"
            if qualified is not None
            else "NOT_RECORDED",
            "quality.successful_investigation": "AVAILABLE"
            if successful is not None
            else "NOT_RECORDED",
            "quality.key_evidence_count": "AVAILABLE"
            if evidence_count is not None
            else "NOT_RECORDED",
        },
    )
