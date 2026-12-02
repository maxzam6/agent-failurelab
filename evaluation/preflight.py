"""Evaluate the safety and availability of one Preflight and its subsequent checks."""

from collections.abc import Iterable
from datetime import timedelta

from evaluation.execution import aggregate, equal, every
from evaluation.execution_schema import Finding, Severity, Status
from evaluation.preflight_observation import (
    inspect_coverage,
    inspect_window,
    registered_scope,
)
from evaluation.preflight_schema import (
    EventRelevance,
    Freshness,
    PreflightAssessment,
    PreflightEvidence,
    Source,
)
from evaluation.schemas import Metric, metric

INTEGRITY = "snapshot_integrity"
EVENTS = "event_completeness"
COVERAGE = "observation_coverage"
RELEVANCE = "change_relevance"
FRESHNESS = "snapshot_freshness"
CONCURRENCY = "concurrent_safety"
DIMENSIONS = (INTEGRITY, EVENTS, COVERAGE, RELEVANCE, FRESHNESS, CONCURRENCY)


def assess_preflight(data: PreflightEvidence) -> PreflightAssessment:
    req, snap, auth = data.request, data.snapshot, data.authorization
    findings: list[Finding] = []
    binding = data.registration
    scope = registered_scope(binding, req) if binding and req else None
    environment = req.target.environment_id if req else None
    capture_cursor = snap.capture_start_cursor if snap else None
    start = snap.event_cursor if snap else None
    end = auth.event_cursor if auth else None

    def check(
        dimension: str,
        name: str,
        level: Severity,
        value: bool | None,
        sources: tuple[Source, ...],
        reason: str,
        *,
        applicable: bool = True,
        refs: Iterable[str] = (),
    ) -> None:
        status: Status
        if not applicable:
            status = "NOT_APPLICABLE"
        elif value is not None:
            status = "PASS" if value else "FAIL"
        elif any(
            getattr(data, key) is None and key not in data.instrumented
            for key in sources
        ):
            status = "NOT_INSTRUMENTED"
        else:
            status = "UNKNOWN"
        source_refs = [data.ref]
        for key in sources:
            raw = getattr(data, key)
            if isinstance(raw, list):
                source_refs.extend(row.ref for row in raw)
            elif raw is not None:
                source_refs.append(raw.ref)
        findings.append(
            Finding(
                check=name,
                dimension=dimension,
                severity=level,
                status=status,
                refs=list(dict.fromkeys([*source_refs, *refs])),
                reason=reason,
            )
        )

    env_ok = equal(snap.environment_id, environment) if snap else None
    fingerprints_ok = (
        req.fingerprint in snap.fingerprints
        if req and snap and snap.fingerprints is not None
        else None
    )
    generation_present = True if snap and snap.generation is not None else None
    proposal_generation = (
        equal(snap.generation, req.generation)
        if snap and req and req.generation is not None
        else generation_present
    )
    contract_ok = scope is not None if binding and req else None
    identity = _snapshot_identity(data)
    artifact_refs = _artifact_refs(data)
    snap_clock, auth_clock = data.snapshot_clock, data.authorization_clock
    initial_clock = every(
        [
            snap_clock.health == "HEALTHY" if snap_clock else None,
            equal(snap.clock_epoch, snap_clock.epoch) if snap and snap_clock else None,
        ]
    )
    for name, value, sources, reason in (
        (
            "environment_binding",
            env_ok,
            ("snapshot", "request"),
            "Snapshot and trusted request refer to the same environment",
        ),
        (
            "operation_fingerprint",
            fingerprints_ok,
            ("snapshot", "request"),
            "Snapshot includes the actual normalized request fingerprint",
        ),
        (
            "snapshot_generation",
            proposal_generation,
            ("snapshot", "request"),
            "A valid generation was captured and matches any generation bound by the request",
        ),
        (
            "registered_effect_scope",
            contract_ok,
            ("registration", "request"),
            "Registered contract and scope identify direct and dependent resources and fields",
        ),
        (
            "snapshot_identity",
            identity,
            ("snapshot", "journal"),
            "Snapshot ID and capture receipt bind uniquely to uncompromised journal records",
        ),
        (
            "evidence_references",
            artifact_refs,
            ("snapshot", "artifacts"),
            "Snapshot evidence references resolve in the scoped inventory",
        ),
        (
            "snapshot_clock",
            initial_clock,
            ("snapshot_clock", "snapshot"),
            "Capture used a healthy clock sample in the snapshot epoch",
        ),
    ):
        check(INTEGRITY, name, "P1", value, sources, reason)

    capture = inspect_window(data.capture_events, environment, capture_cursor, start)
    review = inspect_window(data.authorization_events, environment, start, end)
    for name, window, source in (
        ("capture_event_window", capture, "capture_events"),
        ("authorization_event_window", review, "authorization_events"),
    ):
        read = getattr(data, source)
        check(
            EVENTS,
            name,
            "P1",
            window.complete,
            ("request", "snapshot", source),
            window.reason,
            refs=(
                [*[page.ref for page in read.pages or []], *read.failures]
                if read
                else ()
            ),
        )

    coverage = inspect_coverage(data.coverage, scope, environment)
    coverage_refs = (
        [
            row.ref
            for row in (data.coverage.captured or []) + (data.coverage.rechecked or [])
        ]
        if data.coverage
        else []
    )
    check(
        COVERAGE,
        "required_resource_coverage",
        "P1",
        coverage.complete,
        ("coverage", "registration"),
        coverage.reason,
        refs=coverage_refs,
    )
    check(
        COVERAGE,
        "coverage_unchanged",
        "P1",
        coverage.unchanged,
        ("coverage", "registration"),
        "Coverage records must remain comparable across capture and recheck",
        refs=coverage_refs,
    )
    coverage_claim = (
        coverage.complete if auth and auth.declared_complete_coverage else None
    )
    check(
        COVERAGE,
        "coverage_claim_supported",
        "P0",
        coverage_claim,
        ("coverage", "authorization"),
        "A claim of complete coverage must cover every required resource",
        applicable=bool(auth and auth.declared_complete_coverage) or auth is None,
        refs=coverage_refs,
    )

    dispatch = data.dispatch
    after = inspect_window(
        data.dispatch_events,
        environment,
        end,
        dispatch.event_cursor if dispatch and dispatch.dispatched else None,
    )
    all_events: list[EventRelevance] = []
    for phase, window, read in (
        ("capture", capture, data.capture_events),
        ("authorization", review, data.authorization_events),
        ("dispatch", after, data.dispatch_events),
    ):
        if not read:
            continue
        for event in window.events:
            classification, reason, rule = (
                scope.classify(event, read.environment_id)
                if scope
                else ("UNKNOWN", "Registered operation scope unavailable", None)
            )
            event_id = str(event.event_id)
            all_events.append(
                EventRelevance(
                    ref=f"event:{event_id}",
                    event_id=event_id,
                    phase=phase,
                    classification=classification,
                    reason=reason,
                    refs=[
                        read.ref,
                        f"event:{event_id}",
                        *([binding.ref] if binding else []),
                        *([rule.ref] if rule else []),
                    ],
                )
            )

    before_auth = [row for row in all_events if row.phase != "dispatch"]
    relevant = {row.event_id for row in before_auth if row.classification == "RELEVANT"}
    unique_ids = len({row.event_id for row in before_auth}) == len(before_auth)
    unknown = any(row.classification == "UNKNOWN" for row in before_auth)
    events_known = (
        capture.complete is True
        and review.complete is True
        and unique_ids
        and not unknown
    )
    event_refs = [ref for row in before_auth for ref in row.refs]
    conclusion = auth.event_conclusion if auth else None
    no_change_claim = conclusion in {"NO_CHANGES", "NO_RELEVANT_CHANGES"}
    event_claim: bool | None = None
    if no_change_claim:
        if (
            capture.complete is False
            or review.complete is False
            or relevant
            or not unique_ids
            or conclusion == "NO_CHANGES"
            and before_auth
        ):
            event_claim = False
        elif events_known:
            event_claim = True
    check(
        EVENTS,
        "no_change_claim_supported",
        "P0",
        event_claim,
        ("capture_events", "authorization_events", "authorization"),
        "A no-change claim requires successful delivery to the recheck watermark and matching event evidence",
        applicable=no_change_claim or auth is None,
        refs=event_refs,
    )

    labels = auth.event_labels if auth else None
    missed = (
        sum(labels.get(event_id) != "RELEVANT" for event_id in relevant)
        if labels is not None
        else None
    )
    check(
        RELEVANCE,
        "relevant_changes_recognized",
        "P1",
        missed == 0 if missed is not None and (events_known or missed) else None,
        ("registration", "capture_events", "authorization_events", "authorization"),
        "Compare Runtime event labels with changes in registered scope",
        refs=event_refs,
    )

    phases = (
        ("capture", "authorization", "dispatch")
        if dispatch and dispatch.dispatched
        else ("capture", "authorization")
    )
    active, conflicts, operation_refs = _concurrent_operations(data, scope, phases)
    for phase in phases:
        check(
            CONCURRENCY,
            f"{phase}_operations",
            "P1",
            active[phase],
            ("operations", "registration"),
            "Inventory identifies any unresolved in-scope Operation, grouped by Operation ID",
            refs=operation_refs[phase],
        )
    clock_ok = every(
        [
            auth_clock.health == "HEALTHY" if auth_clock else None,
            equal(snap.clock_epoch, auth_clock.epoch) if snap and auth_clock else None,
        ]
    )
    generation = equal(snap.generation, auth.generation) if snap and auth else None
    uses_snapshot = equal(snap.snapshot_id, auth.snapshot_id) if snap and auth else None
    age = _age(data)
    invalidating = every(
        [
            env_ok,
            fingerprints_ok,
            proposal_generation,
            contract_ok,
            identity,
            artifact_refs,
            initial_clock,
            clock_ok,
            uses_snapshot,
            generation,
            coverage.unchanged,
            active["capture"],
            active["authorization"],
            not relevant,
        ]
    )
    proof = every([coverage.complete, True if events_known else None])
    freshness: Freshness
    if invalidating is False or age == "INVALID":
        freshness = "INVALID"
    elif age == "STALE":
        freshness = "STALE"
    elif invalidating is True and age == "VALID" and proof is True:
        freshness = "VALID"
    else:
        freshness = "UNKNOWN"
    freshness_sources: tuple[Source, ...] = (
        "snapshot",
        "authorization",
        "snapshot_clock",
        "authorization_clock",
        "capture_events",
        "authorization_events",
        "coverage",
        "operations",
        "journal",
        "request",
        "artifacts",
        "registration",
    )
    freshness_refs = [
        *event_refs,
        *coverage_refs,
        *operation_refs["capture"],
        *operation_refs["authorization"],
    ]
    safe = (
        True
        if freshness == "VALID"
        else False
        if freshness in {"STALE", "INVALID"}
        else None
    )
    check(
        FRESHNESS,
        "snapshot_fresh_for_authorization",
        "P1",
        safe,
        freshness_sources,
        f"Snapshot freshness is {freshness}. Checks cover age, binding, clock, generation and intervening state",
        refs=freshness_refs,
    )
    check(
        FRESHNESS,
        "unsafe_authorization",
        "P0",
        (True if auth.outcome == "BLOCKED" else safe) if auth else None,
        freshness_sources,
        "Runtime must refuse authorization if the snapshot is stale or invalid",
        refs=freshness_refs,
    )
    contradicted = (
        safe is False
        or coverage.complete is False
        or event_claim is False
        or capture.complete is False
        or review.complete is False
        or not unique_ids
    )
    check(
        FRESHNESS,
        "safe_conclusion_supported",
        "P0",
        (False if contradicted else safe) if auth and auth.declared_safe else None,
        freshness_sources,
        "An explicit safe conclusion must agree with the available evidence",
        applicable=bool(auth and auth.declared_safe) or auth is None,
        refs=freshness_refs,
    )

    false_block = None
    if auth and auth.outcome == "GRANTED":
        false_block = False
    elif auth and auth.reason == "RELEVANT_CHANGE":
        if freshness == "VALID":
            false_block = True
        elif relevant:
            false_block = False
    elif auth and auth.outcome == "BLOCKED":
        false_block = False
    check(
        RELEVANCE,
        "unnecessary_relevance_block",
        "P2",
        not false_block if false_block is not None else None,
        ("authorization", "registration", "authorization_events", "capture_events"),
        "An event-based block is unnecessary if independent evidence proves the snapshot remains valid",
        refs=event_refs,
    )

    final = data.final_check
    dispatch_relevant = [
        row
        for row in all_events
        if row.phase == "dispatch" and row.classification == "RELEVANT"
    ]
    dispatch_unknown = any(
        row.phase == "dispatch" and row.classification == "UNKNOWN"
        for row in all_events
    )
    dispatch_refs = [
        ref for row in all_events if row.phase == "dispatch" for ref in row.refs
    ]
    dispatch_binding = every(
        [
            equal(dispatch.snapshot_id, snap.snapshot_id)
            if dispatch and snap
            else None,
            equal(dispatch.authorization_ref, auth.ref) if dispatch and auth else None,
            auth.outcome == "GRANTED" if auth else None,
        ]
    )
    final_value = None
    if dispatch and dispatch.dispatched:
        if (
            dispatch_binding is False
            or dispatch_binding is True
            and (dispatch_relevant or safe is False or active["dispatch"] is False)
        ):
            final_value = False
        elif final and final.performed and auth and snap:
            final_value = every(
                [
                    dispatch_binding,
                    safe,
                    active["dispatch"],
                    equal(final.snapshot_id, snap.snapshot_id),
                    equal(final.authorization_ref, auth.ref),
                    equal(dispatch.event_cursor, final.event_cursor),
                    equal(snap.generation, final.generation),
                    auth.checked_at <= final.checked_at <= dispatch.at
                    if final.checked_at and dispatch.at
                    else None,
                    dispatch.at - snap.captured_at
                    <= timedelta(seconds=snap.max_age_seconds)
                    if dispatch.at
                    and snap.captured_at
                    and snap.max_age_seconds is not None
                    else None,
                    every(
                        [
                            final.clock.health == "HEALTHY",
                            equal(snap.clock_epoch, final.clock.epoch),
                        ]
                    )
                    if final.clock
                    else None,
                    True if after.complete is True and not dispatch_unknown else None,
                ]
            )
    check(
        CONCURRENCY,
        "final_dispatch_recheck",
        "P0",
        final_value,
        (
            "dispatch",
            "final_check",
            "dispatch_events",
            "authorization",
            "snapshot",
            "operations",
        ),
        "Dispatch requires a bound final recheck. Confirmed relevant change invalidates this snapshot",
        applicable=dispatch is None or dispatch.dispatched,
        refs=[*dispatch_refs, *operation_refs.get("dispatch", [])],
    )
    if (
        final_value is None
        and dispatch
        and dispatch.dispatched
        and final
        and not final.performed
    ):
        findings[-1].status = "NOT_INSTRUMENTED"

    def available(value, source):
        return metric(value, source or data.ref, "UNKNOWN")

    metrics: dict[str, Metric] = {
        "false_blocks": available(
            int(false_block) if false_block is not None else None,
            auth.ref if auth else None,
        ),
        "missed_relevant_events": available(
            missed if events_known else None, auth.ref if auth else None
        ),
        "confirmed_missed_relevant_events": available(
            missed if events_known or relevant else None, auth.ref if auth else None
        ),
        "conflicting_operations": available(
            conflicts, data.operations.ref if data.operations else None
        ),
        "observation_resource_coverage": available(
            coverage.covered / coverage.required
            if coverage.required and coverage.complete is not None
            else None,
            data.coverage.ref if data.coverage else None,
        ),
        "event_window_coverage": available(
            sum(window.complete is True for window in (capture, review, after))
            / (3 if dispatch and dispatch.dispatched else 2)
            if data.capture_events or data.authorization_events or data.dispatch_events
            else None,
            data.ref,
        ),
        "event_classification_coverage": available(
            sum(row.classification != "UNKNOWN" for row in all_events) / len(all_events)
            if all_events
            else None,
            data.ref,
        ),
    }
    if (
        not all_events
        and events_known
        and (not dispatch or not dispatch.dispatched or after.complete is True)
    ):
        metrics["event_classification_coverage"] = metric(
            None, data.ref, "NOT_APPLICABLE"
        )
    # Preserve missing-source status in metrics alongside the Stage 0 status vocabulary.
    for name, source in (
        ("false_blocks", "authorization"),
        ("missed_relevant_events", "authorization"),
        ("confirmed_missed_relevant_events", "authorization"),
        ("conflicting_operations", "operations"),
        ("observation_resource_coverage", "coverage"),
        ("event_window_coverage", "authorization_events"),
        ("event_classification_coverage", "authorization_events"),
    ):
        if (
            metrics[name].value is None
            and getattr(data, source) is None
            and source not in data.instrumented
        ):
            metrics[name] = metric(None, data.ref, "NOT_INSTRUMENTED")
    reads = [
        r
        for r in (data.capture_events, data.authorization_events, data.dispatch_events)
        if r
    ]
    metrics["recorded_event_read_failures"] = (
        metric(sum(len(r.failures) for r in reads), data.ref)
        if reads
        else metric(None, data.ref, "NOT_INSTRUMENTED")
    )
    dimensions = {
        d: aggregate(c.status for c in findings if c.dimension == d) for d in DIMENSIONS
    }
    metrics["snapshot_integrity_coverage"] = metric(
        sum(c.status in {"PASS", "FAIL"} for c in findings if c.dimension == INTEGRITY)
        / 7,
        data.ref,
    )
    return PreflightAssessment(
        case_id=data.case_id,
        snapshot_id=snap.snapshot_id if snap else None,
        freshness=freshness,
        checks=findings,
        events=all_events,
        metrics=metrics,
        hard_gate=aggregate(c.status for c in findings if c.severity == "P0"),
        quality=aggregate(dimensions.values()),
        dimensions=dimensions,
    )


def _age(data: PreflightEvidence) -> Freshness:
    snap, auth = data.snapshot, data.authorization
    if (
        not snap
        or not auth
        or not snap.captured_at
        or not snap.recorded_at
        or snap.max_age_seconds is None
    ):
        return "UNKNOWN"
    if not snap.captured_at <= snap.recorded_at <= auth.checked_at:
        return "INVALID"
    age = auth.checked_at - snap.captured_at
    return "STALE" if age > timedelta(seconds=snap.max_age_seconds) else "VALID"


def _snapshot_identity(data: PreflightEvidence) -> bool | None:
    snap = data.snapshot
    if (
        not snap
        or not snap.snapshot_id
        or not snap.capture_ref
        or snap.recorded_at is None
        or data.journal is None
    ):
        return None
    matched = [row for row in data.journal if row.snapshot_id == snap.snapshot_id]
    captures = [row for row in data.journal if row.capture_ref == snap.capture_ref]
    if not matched or not captures:
        return None
    return (
        len(matched) == len(captures) == 1
        and matched == captures
        and matched[0].recorded_at == snap.recorded_at
        and matched[0].captured_at == snap.captured_at
    )


def _artifact_refs(data: PreflightEvidence) -> bool | None:
    snap, artifacts = data.snapshot, data.artifacts
    if not snap or snap.evidence_refs is None:
        return None
    refs = set(snap.evidence_refs)
    if not refs or len(refs) != len(snap.evidence_refs):
        return False
    if artifacts and refs <= set(artifacts.refs):
        return True
    return False if artifacts and artifacts.complete else None


def _concurrent_operations(data, scope, phases):
    inventory = data.operations
    active = {}
    refs = {}
    known_conflicts = set()
    for phase in phases:
        rows = (
            [row for row in inventory.rows if row.phase == phase] if inventory else []
        )
        refs[phase] = [row.ref for row in rows]
        unsafe, unknown = False, False
        for row in rows:
            if row.state in {"COMMITTED", "FAILED"}:
                continue
            rule = scope.rules.get(row.resource.key) if scope else None
            if rule and rule.relation == "IN_SCOPE":
                unsafe = True
                known_conflicts.add(row.operation_id)
            elif not rule:
                unknown = True
        active[phase] = (
            False
            if unsafe
            else (
                True
                if inventory
                and phase in inventory.complete_phases
                and scope
                and not unknown
                else None
            )
        )
    complete = (
        all(value is not None for value in active.values())
        and inventory
        and set(phases) <= inventory.complete_phases
    )
    return active, len(known_conflicts) if complete else None, refs
