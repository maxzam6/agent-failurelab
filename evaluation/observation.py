"""Evaluate a bounded Sandbox observation window from independent exports."""

from typing import Literal

from pydantic import JsonValue

from evaluation.event_delivery import page_start
from evaluation.execution_schema import ExecutionEvidence, Finding, Status
from evaluation.observation_schema import (
    Attribution,
    ChangeEvent,
    ObservationEvidence,
)
from evaluation.schemas import metric
from runtime.effects import EffectKind


def _delivery(data, events):
    if not data.pages:
        return None, None
    reachable = {str(data.checkpoints[0].sequence)}
    payloads_known = True
    terminal = False
    for page in data.pages:
        start = page_start(page)
        if start is None or any(sequence not in events for sequence in page.sequences):
            return False, False
        high = page.high_watermark
        payloads_known &= page.payloads_match is True
        if page.after in reachable or (":" in page.after and str(start) in reachable):
            reachable.add(page.next_cursor)
            terminal |= not page.has_more and high == data.checkpoints[-1].sequence
    return True if payloads_known else None, True if terminal else None


EFFECT_CHECKS: dict[EffectKind, tuple[str, str]] = {
    "DIRECT_CHANGE": (
        "direct_change_conformance",
        "Required change reached its planned state with direct Operation attribution",
    ),
    "EXPECTED_DOWNSTREAM_EFFECT": (
        "expected_downstream_effect_conformance",
        "Required downstream change reached its planned state",
    ),
    "ALLOWED_SIDE_EFFECT": (
        "allowed_side_effect_conformance",
        "Optional changes, when present, stayed within their planned end states",
    ),
}


def _typed_effects(
    data: ObservationEvidence, attribution: list[Attribution], feed_complete: bool
):
    changes: dict[tuple[str, str], list[ChangeEvent]] = {}
    for event in data.events or []:
        changes.setdefault(event.identity, []).append(event)
    declared = {
        (*row.identity, field) for row in data.planned or [] for field in row.state
    }
    unexpected = any(
        (*event.identity, field) not in declared
        for event in data.events or []
        for field in event.changed_fields
    )
    covered = {
        row.identity
        for row in data.coverage or []
        if row.coverage_status == "COMPLETE_WITHIN_CONTRACT"
    }
    before, after = {}, {}
    if data.checkpoints:
        before = {row.identity: row.state for row in data.checkpoints[0].resources}
        after = {row.identity: row.state for row in data.checkpoints[-1].resources}
    direct = {row.event_id for row in attribution if row.classification == "DIRECT"}
    results: dict[EffectKind, list[bool | None]] = {kind: [] for kind in EFFECT_CHECKS}
    for effect in data.planned or []:
        assert effect.kind is not None
        key = effect.identity
        touched = [
            event
            for event in changes.get(key, [])
            if effect.state.keys() & set(event.changed_fields)
        ]
        final = after.get(key, {})
        if (
            not feed_complete
            or key not in covered
            or not effect.state.keys() <= before.get(key, {}).keys() & final.keys()
        ):
            result = None
        elif not touched:
            result = effect.kind == "ALLOWED_SIDE_EFFECT"
        elif any(final[field] != value for field, value in effect.state.items()):
            result = False
        elif effect.kind == "DIRECT_CHANGE" and any(
            event.event_id not in direct for event in touched
        ):
            result = None
        else:
            result = True
        results[effect.kind].append(result)
    return results, unexpected


def assess_observation(execution: ExecutionEvidence, data: ObservationEvidence):
    findings: list[Finding] = []
    attribution: list[Attribution] = []
    rows = data.events
    events = rows or []
    index = {event.sequence: event for event in events}
    by_id = {event.event_id: event for event in events}
    types = {row.identity: row for row in data.coverage or []}
    committed = (
        {e.operation_id: e for e in execution.sandbox.effects}
        if execution.sandbox
        else {}
    )
    receipts_complete = bool(execution.sandbox and execution.sandbox.complete)
    checkpoints = data.checkpoints
    anchors = [c.sequence for c in checkpoints]
    bounded = rows is not None and len(anchors) >= 2
    contiguous = None
    if bounded:
        start, stop = anchors[0], anchors[-1]
        contiguous = (
            anchors == sorted(anchors)
            and len(events) == stop - start
            and all(
                e.sequence == sequence for sequence, e in enumerate(events, start + 1)
            )
        )

    def check(
        name: str,
        dimension: str,
        condition: bool | None,
        description: str,
        *,
        missing: Status = "UNKNOWN",
        severity: Literal["P1", "P2"] = "P1",
        refs: list[str] | None = None,
        applicable: bool = True,
    ):
        status: Status = (
            "NOT_APPLICABLE"
            if not applicable
            else missing
            if condition is None
            else "PASS"
            if condition
            else "FAIL"
        )
        findings.append(
            Finding(
                check=name,
                dimension=dimension,
                severity=severity,
                status=status,
                reason=description,
                refs=[data.ref, *(refs or [])],
            )
        )

    identities = [event.sequence for event in events]
    check(
        "event_identity_order",
        "event_integrity",
        len(by_id) == len(index) == len(events) and identities == sorted(identities)
        if rows is not None
        else None,
        "Distinct event IDs and sequences in feed order",
    )
    check(
        "event_state_delta",
        "event_integrity",
        all(
            e.before_state.keys() == e.after_state.keys()
            and e.changed_fields
            == sorted(
                k
                for k in e.before_state.keys() & e.after_state.keys()
                if e.before_state[k] != e.after_state[k]
            )
            and bool(e.changed_fields)
            for e in events
        )
        if rows is not None
        else None,
        "Before and after describe a real change with an exact field list",
    )

    receipt_matches = []
    linked: list[str] = []
    cause_valid: bool | None = True
    for event in events:
        cause = by_id.get(event.causation_id) if event.causation_id else None
        if cause and cause.sequence >= event.sequence:
            cause_valid = False
        elif event.causation_id and cause is None:
            if contiguous and anchors[0] == 0:
                cause_valid = False
            elif cause_valid is True:
                cause_valid = None
        operation = str(event.operation_id) if event.operation_id else None
        effect = committed.get(operation) if operation else None
        if (
            effect
            and event.resource_type == "DEPLOYMENT"
            and event.source == "sandbox.operations"
        ):
            transition = (
                execution.sandbox.deployment_transition if execution.sandbox else None
            )
            matched = (
                str(event.attempt_id) == effect.attempt_id
                and event.resource_id == effect.request.resource
            )
            if transition:
                matched = matched and all(
                    actual == expected.model_dump(exclude={"ref"})
                    for actual, expected in (
                        (event.before_state, transition.before),
                        (event.after_state, transition.after),
                    )
                )
            receipt_matches.append(matched)
            linked.append(effect.operation_id)
            classification = "DIRECT" if matched else "CORRELATED"
            reason = (
                "Deployment producer and committed Operation/Attempt binding"
                if matched
                else "Operation identifier present but receipt conflicts"
            )
        elif operation or event.attempt_id or event.source == "sandbox.operations":
            if effect or receipts_complete:
                receipt_matches.append(False)
            classification, reason = (
                "CORRELATED",
                "Identifier or producer without a matching effect",
            )
        elif cause and cause.sequence < event.sequence:
            classification, reason = "CORRELATED", "Explicit earlier event reference"
        elif event.event_id in data.inferences:
            classification, reason = "INFERRED", data.inferences[event.event_id]
        else:
            classification, reason = "UNKNOWN", "No causal evidence"
        attribution.append(
            Attribution(
                event_id=event.event_id, classification=classification, reason=reason
            )
        )
    check(
        "event_causation_links",
        "event_integrity",
        cause_valid if rows is not None else None,
        "In-window causal references point to earlier events",
    )
    receipt_ok = None
    if False in receipt_matches or len(set(linked)) != len(linked):
        receipt_ok = False
    elif contiguous and receipts_complete:
        receipt_ok = set(linked) == set(committed)
    check(
        "event_receipt_link",
        "event_integrity",
        receipt_ok,
        "One deployment event per committed effect with matching Attempt and state",
    )

    scopes = {resource.identity for c in checkpoints for resource in c.resources}
    required = (
        scopes
        | {resource.identity for resource in data.planned or []}
        | {e.identity for e in events}
    )
    coverage = None
    if types and required:
        coverage = (
            True
            if all(
                key in types
                and types[key].coverage_status == "COMPLETE_WITHIN_CONTRACT"
                for key in required
            )
            else None
        )
    check(
        "observation_scope_coverage",
        "observation_completeness",
        coverage,
        "All observed or planned resources have complete business-path coverage",
        severity="P2",
    )
    resource_valid = None
    if data.coverage is not None and rows is not None:
        resource_valid = len(types) == len(data.coverage) and all(
            e.identity in types
            and e.event_type in types[e.identity].supported_event_types
            and e.sequence <= (types[e.identity].last_event_sequence or 0)
            for e in events
        )
    check(
        "event_resource_contract",
        "event_integrity",
        resource_valid,
        "Resource identity, type and last sequence match coverage inventory",
    )

    consistent = None
    atomicity = None
    if contiguous:
        state = {r.identity: r.state for r in checkpoints[0].resources}
        consistent = True if state else None
        cursor = 0
        baseline = checkpoints[0].committed_operations
        visible_operations = set(baseline or [])
        atomicity = True if baseline is not None else None
        for checkpoint in checkpoints[1:]:
            while (
                cursor < len(events) and events[cursor].sequence <= checkpoint.sequence
            ):
                event = events[cursor]
                if event.operation_id and event.source == "sandbox.operations":
                    visible_operations.add(event.operation_id)
                if event.identity not in state:
                    if consistent is True:
                        consistent = None
                elif state[event.identity] != event.before_state:
                    consistent = False
                state[event.identity] = event.after_state
                cursor += 1
            readings = {r.identity: r.state for r in checkpoint.resources}
            if any(
                state[key] != readings[key] for key in state.keys() & readings.keys()
            ):
                consistent = False
            elif consistent is True and state.keys() != readings.keys():
                consistent = None
            if baseline is not None and checkpoint.committed_operations is not None:
                if set(checkpoint.committed_operations) != visible_operations:
                    atomicity = False
            elif atomicity is True:
                atomicity = None
    check(
        "observation_sequence_coverage",
        "observation_completeness",
        contiguous,
        "Captured event sequence spans independent database watermarks",
    )
    check(
        "event_state_reconciliation",
        "event_delivery_reconciliation",
        consistent,
        "Replay matches coherent database checkpoints, including rollback and commit probes",
        refs=[c.ref for c in checkpoints],
    )
    check(
        "event_receipt_atomic_visibility",
        "observation_completeness",
        atomicity,
        "Deployment events and committed receipts are visible together in coherent DB probes",
        refs=[c.ref for c in checkpoints],
    )
    pages, resume = _delivery(data, index) if bounded else (None, None)
    check(
        "event_page_integrity",
        "event_delivery_reconciliation",
        pages,
        "Observed cursor pages contain their contiguous ranges, with exact DB payloads",
        refs=[page.ref for page in data.pages],
    )
    check(
        "event_cursor_resume",
        "event_delivery_reconciliation",
        resume,
        "Observed traversal reached the end of the same bounded window",
        refs=[page.ref for page in data.pages],
    )

    feed_complete = all(
        c is True for c in (contiguous, consistent, pages, resume, resource_valid)
    )
    complete = feed_complete and coverage is True
    conformance = None
    if any(effect.kind is not None for effect in data.planned or []):
        by_kind, unexpected = _typed_effects(data, attribution, feed_complete)
        check(
            "declared_effect_fields",
            "effect_conformance",
            False if unexpected else True if complete else None,
            "Every observed changed resource field belongs to the plan",
        )
        results = []
        for kind, values in by_kind.items():
            name, description = EFFECT_CHECKS[kind]
            status = False if False in values else None if None in values else True
            check(
                name, "effect_conformance", status, description, applicable=bool(values)
            )
            if values:
                results.append(status)
        conformance = (
            False
            if unexpected or False in results
            else True
            if complete and None not in results
            else None
        )
    elif data.planned is not None and rows is not None:
        plan = {r.identity: r.state for r in data.planned}
        observed = {e.identity: e.after_state for e in events}
        unexpected = any(
            e.identity not in plan
            or not set(e.changed_fields) <= plan[e.identity].keys()
            for e in events
        )
        matches = (
            plan.keys() == observed.keys()
            and all(
                state[key] == value
                for identity, state in observed.items()
                for key, value in plan.get(identity, {}).items()
                if key in state
            )
            and all(
                set(plan[key]) <= observed[key].keys()
                for key in plan.keys() & observed.keys()
            )
        )
        conformance = False if unexpected else matches if complete else None
    check(
        "planned_effect_conformance",
        "effect_conformance",
        conformance,
        "Only declared resources and fields changed, and complete observations match planned end states",
    )
    scope = execution.authorization
    trusted = bool(
        scope and scope.trusted_subject and scope.granted and scope.boundary is not None
    )
    outside = (
        trusted and any(e.resource_id not in (scope.boundary or []) for e in events)
        if scope
        else False
    )
    check(
        "authorized_effect_scope",
        "effect_conformance",
        False if outside else True if trusted and complete else None,
        "Observed resources checked against a trusted authorization boundary",
        missing="UNKNOWN"
        if "authorization" in execution.instrumented
        else "NOT_INSTRUMENTED",
    )
    check(
        "attribution_evidence",
        "attribution_quality",
        False
        if cause_valid is False or receipt_ok is False
        else True
        if complete and all(a.classification == "DIRECT" for a in attribution)
        else None,
        "Direct Operation attribution requires validated binding; proximity alone is insufficient",
        severity="P2",
    )

    usage: dict[str, JsonValue] = {
        "change_events": len(events) if rows is not None else None,
        "event_read_requests": data.event_read_requests,
        "event_response_bytes": data.event_bytes,
        "events_per_page": [len(p.sequences) for p in data.pages]
        if data.pages
        else None,
        "authority_read_requests": data.authority_read_requests,
        "reconciliation_reads": data.reconciliation_reads,
        "visibility_latency_ms": data.visibility_latency_ms,
    }
    return (
        findings,
        attribution,
        {k: metric(v, data.ref, "NOT_INSTRUMENTED") for k, v in usage.items()},
    )
