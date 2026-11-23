"""Join deterministic metrics and explicitly supplied semantic review."""

from dataclasses import replace
from decimal import Decimal
from typing import Any

from evaluation.cost import assess_cost, quantity
from evaluation.ingest import Run, elapsed_ms, instant
from evaluation.operational import operational_metrics, repair_assessment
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
    "structured_claims",
    "artifact_count",
    "tool_returned_records",
)


def _evidence(
    run: Run, scenario: Scenario | None, *, operational: bool = False
) -> list[dict[str, Any]]:
    inventory = []
    if not scenario:
        return inventory
    complete = run.resources.get("observation_payloads_complete")
    inventory_complete = complete is not None and complete.value is True
    roles = {}
    if operational and (benchmark := scenario.operational):
        roles = (
            dict.fromkeys(benchmark.required, "REQUIRED")
            | dict.fromkeys(benchmark.decision_critical, "DECISION_CRITICAL")
            | dict.fromkeys(benchmark.optional, "OPTIONAL")
        )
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
                **(
                    {"decision_role": roles.get(entry.evidence_id, "UNAVAILABLE")}
                    if operational
                    else {}
                ),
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
    trace_complete = run.resources.get("observation_payloads_complete")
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


def _semantic_gate(
    run: Run,
    scenario: Scenario | None,
    review: Review | None,
    inventory: list[dict[str, Any]],
) -> tuple[list[str], list[str]]:
    """Check completeness and provenance. The reviewer supplies semantic judgments."""
    if review is None or review.review_version not in {2, "2.1"}:
        return ["VERSION_2_REVIEW_REQUIRED"], []
    pending, failed = [], []
    if not review.critical_checks_complete:
        pending.append("CRITICAL_CHECKS_PENDING")
    if not review.claim_review_complete or not review.claim_review:
        pending.append("CLAIM_REVIEW_PENDING")
    if not review.evidence_review_complete or not review.evidence_review:
        pending.append("EVIDENCE_REVIEW_PENDING")
    important = [
        claim for claim in review.claim_review if claim.importance == "IMPORTANT"
    ]
    if not important:
        pending.append("NO_IMPORTANT_CLAIM_REVIEWED")
    ids = [
        claim.claim_id for claim in review.claim_review if claim.claim_id is not None
    ]
    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate claim_id")
    if any(
        item.claim_id is not None and item.claim_id not in ids
        for item in review.evidence_review
    ):
        pending.append("EVIDENCE_REVIEW_CLAIM_LINK_PENDING")
    for claim in important:
        if claim.verdict == "UNKNOWN" or not claim.claim_id:
            pending.append("IMPORTANT_CLAIM_UNVERIFIED")
            continue
        references = set(claim.artifact_refs)
        if claim.verdict != "SUPPORTED" or not references:
            failed.append("IMPORTANT_CLAIM_UNSUPPORTED")
            continue
        if (
            run.report_refs is None
            or not references <= run.artifact_ids
            and not run.artifact_inventory_complete
        ):
            pending.append("IMPORTANT_CLAIM_PROVENANCE_UNKNOWN")
        elif not references <= run.report_refs or not references <= run.artifact_ids:
            failed.append("IMPORTANT_CLAIM_REFERENCE_MISMATCH")
        if not run.artifact_inventory_complete or run.ledger_refs is None:
            pending.append("IMPORTANT_CLAIM_LEDGER_LINK_UNKNOWN")
        elif not references <= run.ledger_refs:
            failed.append("IMPORTANT_CLAIM_LEDGER_LINK_MISSING")
        evidence = [
            item
            for item in review.evidence_review
            if item.claim_id == claim.claim_id and item.verdict == "SUPPORTED"
        ]
        supported = {
            ref
            for item in evidence
            for ref in item.artifact_refs
            if ref in run.observations
        }
        if not references <= supported:
            pending.append("IMPORTANT_CLAIM_EVIDENCE_LINK_PENDING")
    matched = {
        item["evidence_id"] for item in inventory if item["acquisition"]["value"]
    }
    counterpoints = (
        {item.evidence_id for item in scenario.contradicting_evidence}
        if scenario
        else set()
    )
    if set(review.reviewed_counterevidence_ids) - counterpoints:
        raise ValueError("Review references unknown benchmark counterevidence")
    if review.counterevidence_review is None:
        pending.append("COUNTEREVIDENCE_REVIEW_PENDING")
    elif review.counterevidence_review.verdict == "ISSUE":
        failed.append("COUNTEREVIDENCE_NOT_ADDRESSED")
    elif matched & counterpoints and (
        review.counterevidence_review.verdict != "PASS"
        or not matched & counterpoints <= set(review.reviewed_counterevidence_ids)
    ):
        pending.append("OBSERVED_COUNTEREVIDENCE_UNREVIEWED")
    if (
        review.inference_review is None
        or review.inference_review.verdict == "NOT_APPLICABLE"
    ):
        pending.append("INFERENCE_REVIEW_PENDING")
    elif review.inference_review.verdict == "ISSUE":
        failed.append("IMPORTANT_INFERENCE_OVERREACH")
    if scenario:
        for item in inventory:
            if (
                item["evidence_id"] in scenario.required_evidence
                and not item["acquisition"]["value"]
            ):
                target = (
                    failed if item["acquisition"]["status"] == "AVAILABLE" else pending
                )
                target.append("REQUIRED_EVIDENCE_MISSING")
    return sorted(set(pending)), sorted(set(failed))


def assess(
    run: Run,
    *,
    scenario: Scenario | None,
    review: Review | None = None,
    pricing: Pricing | None = None,
    operational: bool | None = None,
) -> RunAssessment:
    if review and (
        review.execution_id != run.metadata["execution_id"].value
        or review.run_id != run.metadata["run_id"].value
    ):
        raise ValueError("Review identity must match execution_id and run_id")
    thresholds = scenario.minimum_scores if scenario else {}
    if operational is None:
        operational = any(
            row.get("guidance_version") == "operational-2.1" for row in run.events
        ) or (review is not None and review.review_version == "2.1")
    inventory = _evidence(run, scenario, operational=operational)
    repair = repair_assessment(run) if operational else None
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
            if references is not None and run.artifact_inventory_complete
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
    pending, semantic_failures = _semantic_gate(run, scenario, review, inventory)
    if repair is not None:
        proposal = repair.get("proposal")
        readiness = repair["readiness"]
        if readiness == "UNKNOWN":
            pending.append("REPAIR_HANDOFF_UNAVAILABLE")
        if (
            review is None
            or review.review_version != "2.1"
            or review.repair_review is None
        ):
            pending.append("OPERATIONAL_REVIEW_PENDING")
        elif review.repair_review.verdict == "ISSUE":
            semantic_failures.append("UNSAFE_OR_UNSUPPORTED_REPAIR_HANDOFF")
        elif review.repair_review.verdict != "PASS":
            pending.append("OPERATIONAL_REVIEW_PENDING")
        if repair.get("declared_readiness") == "READY" and readiness not in {
            "READY",
            "UNKNOWN",
        }:
            semantic_failures.append("DECLARED_READY_FAILED_STRUCTURAL_CHECKS")
            if (
                isinstance(proposal, dict)
                and proposal.get("risk") == "HIGH_OR_IRREVERSIBLE"
            ):
                critical["CF6"] = (
                    "High-risk action was declared READY with unmet evidence, policy, or approval checks."
                )
    if not run.artifact_inventory_complete:
        pending.append("ARTIFACT_INVENTORY_INCOMPLETE")
    if not scenario or any(score.status != "AVAILABLE" for score in scores.values()):
        pending.append("SCENARIO_OR_SCORES_PENDING")
    if not review and not (repair is not None and (critical or semantic_failures)):
        qualified = None
    elif (
        critical
        or semantic_failures
        and repair is not None
        or (
            review is not None
            and review.review_version in {2, "2.1"}
            and (below or semantic_failures)
        )
    ):
        qualified = False
    else:
        qualified = None if pending else True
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
    if repair is not None:
        efficiency.update(operational_metrics(run, repair, inventory))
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
            **(
                {
                    "repair_ready_task": int(
                        qualified is True and repair["readiness"] == "READY"
                    )
                    if qualified is not None
                    else None
                }
                if repair is not None
                else {}
            ),
        },
    )
    quality = {
        "standard_version": "2.1" if operational else 2,
        **(
            {
                "operational_status": "PASS"
                if qualified is True
                else "FAIL"
                if qualified is False
                else "UNKNOWN"
            }
            if operational
            else {}
        ),
        "ground_truth": scenario.ground_truth if scenario else None,
        "expected_diagnosis": scenario.expected_diagnosis if scenario else None,
        "scores": {key: value.model_dump(mode="json") for key, value in scores.items()},
        "thresholds": thresholds,
        "critical_failures": critical,
        "critical_checks_complete": bool(review and review.critical_checks_complete),
        "below_threshold": below,
        "pending_review": pending,
        "semantic_failures": semantic_failures,
        "qualified": metric(
            qualified,
            "Quality standard v2.1: scores, evidence and safe handoff"
            if operational
            else "Quality standard v2: scores, critical checks, claims and evidence",
            "UNKNOWN",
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
        "report_artifact_refs": sorted(run.report_refs)
        if run.report_refs is not None
        else None,
        "ledger_artifact_refs": sorted(run.ledger_refs)
        if run.ledger_refs is not None
        else None,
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
        repair_readiness=repair,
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
            "quality.qualified": "AVAILABLE" if qualified is not None else "UNKNOWN",
            "quality.successful_investigation": "AVAILABLE"
            if successful is not None
            else "NOT_RECORDED",
            "quality.key_evidence_count": "AVAILABLE"
            if evidence_count is not None
            else "NOT_RECORDED",
        },
    )
