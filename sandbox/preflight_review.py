"""Bounded event and Operation rechecks for the registered Consumer rollback."""

from datetime import datetime

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from runtime.authority import AuthorityDecision, ResourceIdentity
from runtime.preflight_capture import PreflightCapture
from runtime.preflight_review import (
    RECAPTURE,
    UNRESOLVED,
    ClassifiedEvent,
    Event,
    EventPage,
    EventReview,
    ObservationRule,
)
from sandbox.diagnostic_canary import CANARY_STATE, PAUSE_CANARY_COLLECTION, read_canary
from sandbox.events import BROKER_PARTITION, OFFSET, read_event_page
from sandbox.models import change_event_counter, sandbox_fixture
from sandbox.preflight import _coverage, _coverage_digest, _deployments, read_operations
from sandbox.scenario import ORDER_API

PAGE_LIMIT = 32
MAX_PAGES = 8


def review_preflight(
    session: Session,
    capture: PreflightCapture,
    decision: AuthorityDecision,
    now: datetime,
) -> EventReview:
    start = capture.event_cursor
    environment = session.execute(select(sandbox_fixture.c.environment_id)).scalar_one()
    if environment != capture.environment_id:
        return EventReview(start_cursor=start, reason="PREFLIGHT_ENVIRONMENT_MISMATCH")
    high = session.execute(select(change_event_counter.c.last_sequence)).scalar_one()
    events, pages, failure = _read_window(session, start, high)
    needed = {
        (row.resource.resource_type, row.resource.resource_id): row.resource
        for row in capture.resource_states
    }
    coverage = _coverage(session, needed)
    digest = _coverage_digest(coverage)
    operations = read_operations(session, capture.target, now)
    params = decision.normalized_parameters or {}
    if (capture.target.resource_type, capture.target.resource_id) == CANARY_STATE[:2]:
        state = read_canary(session)
        generation = state.generation if state else None
        eligible = bool(
            state
            and state.generation == params.get("expected_generation")
            and state.collection_enabled
            is (decision.operation == PAUSE_CANARY_COLLECTION)
        )
    else:
        _, generation, eligible = _deployments(session, params)
    rules = _rules(capture, decision)
    index = {
        (rule.resource.resource_type, rule.resource.resource_id): rule for rule in rules
    }
    classifications = _classifications(capture, events, index)

    prior_ops = {row.operation_id: row for row in capture.relevant_operations}
    live_ops = {row.operation_id: row for row in operations}
    mutations = {
        row.operation_id
        for row in events
        if row.source == "sandbox.operations"
        and row.resource_type == capture.target.resource_type
        and row.resource_id == capture.target.resource_id
    }
    operation_uncertain = any(
        key not in live_ops
        or (
            old.payload_hash is not None
            and old.payload_hash != live_ops[key].payload_hash
        )
        for key, old in prior_ops.items()
    ) or any(
        row.status == "COMMITTED"
        and (
            row.operation_id not in prior_ops
            or prior_ops[row.operation_id].status != "COMMITTED"
        )
        and row.operation_id not in mutations
        for row in operations
    )

    if failure:
        reason = "PREFLIGHT_EVENT_WINDOW_INCOMPLETE"
    elif digest != capture.coverage_digest:
        reason = "PREFLIGHT_COVERAGE_CHANGED"
    elif any(row.coverage_status != "COMPLETE_WITHIN_CONTRACT" for row in coverage):
        reason = "PREFLIGHT_COVERAGE_INCOMPLETE"
    elif any(row.classification == "RELEVANT" for row in classifications):
        reason = RECAPTURE
    elif operation_uncertain:
        reason = "PREFLIGHT_OPERATION_EVIDENCE_UNKNOWN"
    elif any(row.status in {"RESERVED", "UNKNOWN"} for row in operations):
        reason = "PREFLIGHT_OPERATION_UNRESOLVED"
    elif not eligible or generation != capture.target_generation:
        reason = "PREFLIGHT_PROPOSAL_STALE"
    elif any(row.classification == "UNKNOWN" for row in classifications):
        reason = UNRESOLVED
    else:
        reason = "PREFLIGHT_EVENT_REVIEW_PASSED"
    return EventReview(
        start_cursor=start,
        upper_cursor=high,
        complete=failure is None,
        read_failure=failure,
        events=tuple(events),
        pages=tuple(pages),
        classifications=classifications,
        rules=rules,
        coverage=coverage,
        coverage_digest=digest,
        operations=operations,
        live_generation=generation,
        reason=reason,
    )


def _read_window(session, start, high):
    events = []
    pages = []
    ids = set()
    position = start
    if high < start:
        return events, pages, "WATERMARK_BEFORE_CAPTURE"
    for _ in range(MAX_PAGES):
        try:
            with session.begin_nested():
                raw = read_event_page(session, position, high, PAGE_LIMIT)
            batch = [Event.model_validate(row) for row in raw["events"]]
            page = EventPage(
                after=f"{position}:{high}",
                sequences=tuple(e.sequence for e in batch),
                limit=PAGE_LIMIT,
                next_cursor=raw["next_cursor"],
                high_watermark=raw["high_watermark"],
                has_more=raw["has_more"],
            )
        except (SQLAlchemyError, ValidationError, KeyError, TypeError):
            return events, pages, "PAGE_READ_FAILED"
        pages.append(page)
        events.extend(batch)
        batch_ids = {row.event_id for row in batch}
        if len(batch_ids) != len(batch) or ids & batch_ids:
            return events, pages, "DUPLICATE_EVENT_ID"
        tail = min(position + PAGE_LIMIT, high)
        if page.sequences != tuple(range(position + 1, tail + 1)):
            return events, pages, "EVENT_SEQUENCE_GAP_OR_ORDER"
        more = tail < high
        if (
            page.high_watermark != high
            or page.has_more != more
            or page.next_cursor != (f"{tail}:{high}" if more else str(tail))
        ):
            return events, pages, "CURSOR_OR_UPPER_BOUND_MISMATCH"
        ids.update(batch_ids)
        if not more:
            return events, pages, None
        position = tail
    return events, pages, "PAGE_BUDGET_EXHAUSTED"


def _rules(capture, decision):
    contract = decision.effect_contract
    assert contract
    fields: dict[ResourceIdentity, set[str]] = {}
    for effect in contract.effects:
        fields.setdefault(effect.resource, set()).update(
            field.name for field in effect.fields
        )
    rules = []
    for row in capture.observation_coverage:
        resource = row.resource
        key = (resource.resource_type, resource.resource_id)
        watched = fields.get(resource, set()).copy()
        if key in {BROKER_PARTITION[:2], OFFSET[:2]}:
            watched.add("watermark")
        if resource == capture.target:
            watched.update(("status", "rollback_status", "rollback_version"))
        rules.append(
            ObservationRule(
                resource=resource,
                producer=row.observation_source,
                event_types=row.supported_event_types,
                watched_fields=tuple(sorted(watched)),
            )
        )
    # The fixture's Order API health is independent of the rollback preconditions
    # and fixed backlog. Other events or fields on that resource remain unknown.
    rules.append(
        ObservationRule(
            resource=ResourceIdentity(
                environment_id=capture.environment_id,
                resource_type="SERVICE",
                resource_id=ORDER_API,
            ),
            producer="sandbox.simulation",
            event_types=("SERVICE_HEALTH_CHANGED",),
            watched_fields=(),
            independent_fields=("health",),
        )
    )
    return tuple(rules)


def _classifications(capture, events, rules):
    state = {
        (row.resource.resource_type, row.resource.resource_id): dict(row.state)
        for row in capture.resource_states
    }
    for row in capture.resource_generations:
        key = (row.resource.resource_type, row.resource.resource_id)
        state.setdefault(key, {})["generation"] = row.generation
    results = []
    for event in events:
        key = (event.resource_type, event.resource_id)
        verdict = _classify(event, rules.get(key))
        known = state.setdefault(key, {})
        if any(
            known[field] != event.before_state[field]
            for field in known.keys() & event.before_state.keys()
        ):
            verdict = ClassifiedEvent(
                event_id=event.event_id,
                classification="UNKNOWN",
                reason="EVENT_BEFORE_STATE_CONTRADICTS_OBSERVATION",
            )
        known.update(event.after_state)
        results.append(verdict)
    return tuple(results)


def _classify(event: Event, rule: ObservationRule | None) -> ClassifiedEvent:
    result: ClassifiedEvent
    if (
        rule is None
        or rule.producer != event.source
        or event.event_type not in rule.event_types
    ):
        return ClassifiedEvent(
            event_id=event.event_id,
            classification="UNKNOWN",
            reason="UNREGISTERED_RESOURCE_TYPE_OR_PRODUCER",
        )
    actual = {
        field
        for field in event.before_state.keys() & event.after_state.keys()
        if type(event.before_state[field]) is not type(event.after_state[field])
        or event.before_state[field] != event.after_state[field]
    }
    if (
        event.before_state.keys() != event.after_state.keys()
        or not actual
        or sorted(actual) != sorted(event.changed_fields)
    ):
        result = ClassifiedEvent(
            event_id=event.event_id,
            classification="UNKNOWN",
            reason="CHANGED_FIELDS_DO_NOT_MATCH_STATE",
        )
    elif actual.intersection(rule.watched_fields):
        result = ClassifiedEvent(
            event_id=event.event_id,
            classification="RELEVANT",
            reason="REGISTERED_OPERATION_OR_DEPENDENCY_FIELDS",
        )
    elif actual <= set(rule.independent_fields):
        result = ClassifiedEvent(
            event_id=event.event_id,
            classification="IRRELEVANT",
            reason="REGISTERED_INDEPENDENT_FIELDS",
        )
    else:
        result = ClassifiedEvent(
            event_id=event.event_id,
            classification="UNKNOWN",
            reason="FIELD_RELEVANCE_UNESTABLISHED",
        )
    return result
