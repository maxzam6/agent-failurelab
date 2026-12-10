"""Trusted postconditions and bounded side-effect checks for Consumer rollback."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, JsonValue

from runtime.authority import EffectContract
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import source_digest
from sandbox.events import DEPLOYMENT
from sandbox.execution_evidence import CommittedReceipt
from sandbox.verification_observer import Observation, resource_key

CONTRACT_VERSION = "sandbox-consumer-recovery-1"
OBSERVER_VERSION = "sandbox-mvcc-1"
Verdict = Literal["VERIFIED", "NOT_VERIFIED", "INCONCLUSIVE", "NOT_EXECUTED"]


class Check(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    status: Literal["PASS", "FAIL", "UNKNOWN"]
    expected: JsonValue = None
    actual: JsonValue = None


def same(left: JsonValue, right: JsonValue) -> bool:
    return source_digest(left) == source_digest(right)


def postconditions(
    contract: EffectContract,
    capture: PreflightCapture,
    observation: Observation,
) -> tuple[Check, ...]:
    baseline = {
        resource_key(row.resource): row.state for row in capture.resource_states
    }
    current = {resource_key(row.resource): row.state for row in observation.states}
    checks = []
    for effect in contract.effects:
        key = resource_key(effect.resource)
        for field in effect.fields:
            name = "/".join((*key, field.name))
            actual = current.get(key, {}).get(field.name)
            previous = baseline.get(key, {}).get(field.name)
            if field.constraint == "EXPECTED_GENERATION_PLUS_ONE":
                expected = capture.target_generation + 1
                meets = same(actual, expected)
            elif field.constraint == "EQUALS":
                expected = field.terminal_value
                meets = same(actual, expected)
            else:
                expected = {"constraint": field.constraint, "baseline": previous}
                meets = False
                if type(actual) is int and type(previous) is int:
                    meets = (
                        actual > previous
                        if field.constraint == "INCREASES"
                        else actual < previous
                    )
            checks.append(
                Check(
                    name=name,
                    status=(
                        "UNKNOWN" if actual is None else "PASS" if meets else "FAIL"
                    ),
                    expected=expected,
                    actual=actual,
                )
            )
    active = observation.active_deployments
    checks.append(
        Check(
            name="UNIQUE_ACTIVE_DEPLOYMENT",
            status="PASS" if active == ("consumer-v1",) else "FAIL",
            expected=["consumer-v1"],
            actual=list(active),
        )
    )
    return tuple(checks)


def downstream_and_scope(
    contract: EffectContract,
    capture: PreflightCapture,
    observation: Observation,
    execution_id: UUID,
    attempt_id: UUID,
    deploy_event_id: UUID,
    receipt: CommittedReceipt,
) -> tuple[Check, Check]:
    """Check bounded coverage and replay the downstream observations from Capture."""
    primary = next(
        event for event in observation.events if event.event_id == deploy_event_id
    )
    downstream = {
        resource_key(effect.resource): {field.name for field in effect.fields}
        for effect in contract.effects
        if effect.kind == "EXPECTED_DOWNSTREAM_EFFECT"
    }
    baseline = {
        resource_key(row.resource): row.state for row in capture.resource_states
    }
    coverage = {resource_key(row.resource): row for row in capture.observation_coverage}
    replay = {
        key: dict(value) for key, value in baseline.items() if key != DEPLOYMENT[:2]
    }
    bad = []
    unresolved = []
    progressed: set[tuple[str, str]] = set()
    for event in observation.events:
        if event.event_id == primary.event_id:
            continue
        key = event.resource_type, event.resource_id
        linked = event.operation_id == execution_id or event.attempt_id == attempt_id
        if linked or event.source == "sandbox.operations":
            bad.append(str(event.event_id))
            continue
        fields = downstream.get(key, set())
        covered = coverage.get(key)
        if (
            event.sequence <= primary.sequence
            or event.source != "sandbox.simulation"
            or covered is None
            or event.event_type not in covered.supported_event_types
            or event.source != covered.observation_source
            or event.causation_id is not None
            or event.operation_id is not None
            or event.attempt_id is not None
            or not set(event.changed_fields) <= fields
            or key not in replay
            or not event.changed_fields
        ):
            unresolved.append(str(event.event_id))
            continue
        changed = {
            key
            for key in event.before_state
            if not same(event.before_state[key], event.after_state.get(key))
        }
        if (
            event.occurred_at < receipt.committed_at
            or event.before_state.keys() != event.after_state.keys()
            or set(event.changed_fields) != changed
            or any(
                not same(replay[key].get(field), value)
                for field, value in event.before_state.items()
            )
        ):
            unresolved.append(str(event.event_id))
            continue
        replay[key].update(event.after_state)
        progressed.update((key[0] + "/" + key[1], field) for field in changed)

    current = {resource_key(row.resource): row.state for row in observation.states}
    mismatch = [
        "/".join(key)
        for key, value in replay.items()
        if not same(value, current.get(key))
    ]
    missing_progress = [
        "/".join((*key, field))
        for key, fields in sorted(downstream.items())
        for field in sorted(fields)
        if not same(baseline[key].get(field), current[key].get(field))
        and ("/".join(key), field) not in progressed
    ]
    return (
        Check(
            name="EFFECT_SCOPE",
            status="FAIL" if bad else "UNKNOWN" if unresolved else "PASS",
            actual=bad or unresolved,
        ),
        Check(
            name="DOWNSTREAM_EVENT_CHAIN",
            status="UNKNOWN" if mismatch or missing_progress else "PASS",
            actual=mismatch or missing_progress,
        ),
    )
