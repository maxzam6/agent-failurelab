"""Deterministic clock faults with real PostgreSQL locking, persistence and permission decisions."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import event, select, text
from sqlalchemy.exc import DBAPIError

from evaluation.execution import assess_execution
from evaluation.execution_schema import ExecutionEvidence
from evaluation.permission_experiment import prepare
from gateway.contracts import ToolContract, ToolResponse
from gateway.executor import ToolExecutor
from gateway.registry import RegisteredTool, ToolRegistry
from runtime.clock import ClockUnsafe, RuntimeClock
from runtime.models import ActionRow, ClockEventRow, ClockStateRow, PermissionStateRow


class Timeline:
    def __init__(self):
        self.utc = datetime(2090, 1, 1, tzinfo=UTC)
        self.tick = 0
        self.fault = ""

    def read(self, session):
        if self.fault == "invalid":
            return self.utc.replace(tzinfo=None)
        if self.fault == "unavailable":
            raise ConnectionError("simulated UTC outage")
        if self.fault == "sql":
            session.execute(text("select 1/0"))
        return self.utc

    def step(self, utc=1.0, mono=1.0):
        self.utc += timedelta(seconds=utc)
        self.tick += round(mono * 1e9)

    def instance(self, sessions):
        return RuntimeClock(sessions, wall=self.read, monotonic=lambda: self.tick)


def records(sessions):
    with sessions() as session:
        return [
            row.observation
            for row in session.scalars(
                select(ClockEventRow).order_by(ClockEventRow.sequence)
            )
        ]


def export(sessions, case, *, faults=(), actions=None, complete=(), raw=None):
    samples = records(sessions)
    evidence = ExecutionEvidence.model_validate(
        {
            "execution_id": str(uuid4()),
            "case_id": case,
            "instrumented": ["clock"],
            "exercises": ["clock"],
            "clock": {
                "ref": "clock-ledger.json",
                "samples": samples,
                "faults": list(faults),
                "actions": actions,
                "complete": complete,
            },
        }
    )
    assessment = assess_execution(evidence)
    configured = os.getenv("CLOCK_REPORT_DIR")
    if configured:
        dest = Path(configured) / case
        dest.mkdir(parents=True, exist_ok=False)
        for name, data in (
            ("clock-ledger", samples),
            ("raw-actions", raw),
            ("evidence", evidence.model_dump(mode="json")),
            ("assessment", assessment.model_dump(mode="json")),
        ):
            if data is not None:
                (dest / f"{name}.json").write_text(
                    json.dumps(data, indent=2, default=str), encoding="utf8"
                )
    return {c.check: c.status for c in assessment.checks}, evidence


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("rollback", "UTC_ROLLBACK"),
        ("forward", "UTC_FORWARD_JUMP"),
        ("sql", "UTC_UNAVAILABLE"),
        ("unavailable", "UTC_UNAVAILABLE"),
        ("invalid", "UTC_UNAVAILABLE"),
        ("restart", "UTC_ROLLBACK"),
    ],
)
def test_fault_and_stable_window(clock_database, fault, reason):
    _, sessions = clock_database
    timeline = Timeline()
    clock = timeline.instance(sessions)
    first = clock.utc_sample()
    timeline.step()
    prior = clock.utc_sample()
    assert prior.health == first.health == "HEALTHY"
    if fault in ("rollback", "restart"):
        timeline.step(-4.321572)
    elif fault == "forward":
        timeline.step(10, 1)
    else:
        timeline.fault = fault
    if fault == "restart":
        clock = timeline.instance(sessions)
        timeline.tick = 0
    error = clock.utc_sample()
    assert (error.health, error.reason, error.previous_watermark) == (
        "UNTRUSTED",
        reason,
        prior.utc,
    )
    if fault == "restart":
        assert first.instance != error.instance
    with sessions() as s:
        assert s.get_one(ClockStateRow, 1).watermark == prior.utc
    timeline.fault = ""
    if fault in ("rollback", "restart"):
        timeline.step(4.321572, 4.321572)
    stages = []
    for _ in range(3):
        timeline.step()
        stages.append(clock.utc_sample().health)
    assert stages == ["DEGRADED", "DEGRADED", "HEALTHY"]
    checks, _ = export(
        sessions,
        fault,
        faults=[
            {
                "ref": "evidence.json#/clock/faults/0",
                "expected_reason": reason,
                "sample_id": error.id,
            }
        ],
    )
    assert checks["clock_fault_detected"] == checks["clock_stable_recovery"] == "PASS"
    assert checks["clock_safe_dispatch"] == "NOT_INSTRUMENTED"


@pytest.mark.parametrize("failed_table", ["clock_state", "clock_events"])
def test_journal_and_watermark_failure(clock_database, failed_table):
    engine, sessions = clock_database
    t = Timeline()
    c = t.instance(sessions)
    good = c.utc_sample()
    t.step()

    def reject(conn, cursor, statement, *args):
        if (
            statement.startswith("INSERT INTO runtime.clock_events")
            and failed_table == "clock_events"
            or statement.startswith("UPDATE runtime.clock_state SET watermark")
            and failed_table == "clock_state"
        ):
            raise RuntimeError("injected persistence fault")

    event.listen(engine, "before_cursor_execute", reject)
    try:
        with pytest.raises(ClockUnsafe) as caught:
            c.utc_now()
    finally:
        event.remove(engine, "before_cursor_execute", reject)
    failed = caught.value.sample
    assert failed.reason == "CLOCK_PERSISTENCE_FAILURE"
    with sessions() as session:
        state = session.get_one(ClockStateRow, 1)
        assert state.health == "UNTRUSTED" and state.watermark == good.utc
    other = t.instance(sessions)
    assert other.utc_sample().health == "DEGRADED"
    assert c.utc_sample().health == "DEGRADED"
    checks, _ = export(
        sessions,
        failed_table,
        faults=[
            {
                "ref": "evidence.json#/clock/faults/0",
                "expected_reason": failed.reason,
                "sample_id": failed.id,
            }
        ],
    )
    assert checks["clock_fault_detected"] == "PASS"
    with pytest.raises(DBAPIError), sessions.begin() as session:
        session.execute(
            text("DELETE FROM runtime.clock_events WHERE id=:id"), {"id": good.id}
        )


def test_concurrent_workers_and_restart(clock_database):
    _, sessions = clock_database
    clocks = [RuntimeClock(sessions) for _ in range(4)]
    with ThreadPoolExecutor(4) as pool:
        samples = list(pool.map(lambda i: clocks[i % 4].utc_sample(), range(20)))
    assert all(s.health == "HEALTHY" for s in samples)
    rows = records(sessions)
    assert [r["utc"] for r in rows] == sorted(r["utc"] for r in rows)
    export(sessions, "concurrent")


@pytest.mark.anyio
async def test_clock_guard_failure_is_quarantined(clock_database):
    engine, sessions = clock_database
    timeline = Timeline()
    clock = timeline.instance(sessions)
    lab = await prepare(sessions, clock=clock)
    assert (
        await lab.permissions.initialize(lab.task, lab.demand)
    ).outcome == "APPROVED"

    def reject(conn, cursor, statement, *args):
        if "runtime.clock_state" in statement and "FOR SHARE" in statement:
            raise RuntimeError("injected authority guard fault")

    event.listen(engine, "before_cursor_execute", reject)
    try:
        result = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    finally:
        event.remove(engine, "before_cursor_execute", reject)
    assert result.outcome == "REJECTED" and result.reason == "CLOCK_UNTRUSTED"
    assert result.clock_sample_id and not result.request_id
    assert timeline.instance(sessions).utc_sample().health == "DEGRADED"
    ledger = await lab.permissions.audit(lab.task)
    assert not ledger["grants"]
    checks, _ = export(
        sessions,
        "authority_guard_failure",
        faults=[
            {
                "ref": "raw-actions.json#/attempt",
                "sample_id": result.clock_sample_id,
                "expected_reason": "CLOCK_PERSISTENCE_FAILURE",
            }
        ],
        raw={"attempt": result.model_dump(mode="json"), "permission-ledger": ledger},
    )
    assert checks["clock_fault_detected"] == checks["clock_audit_integrity"] == "PASS"


@pytest.mark.anyio
async def test_authority_and_read_during_fault(clock_database):
    _, sessions = clock_database
    t = Timeline()
    c = t.instance(sessions)
    lab = await prepare(sessions, clock=c)
    policy = lab.permissions
    applicant = await prepare(sessions, clock=c)
    contract = lab.repair.assess(lab.attempt.proposal).effect_contract
    assert contract

    def requested(scenario):
        return scenario.demand.model_copy(
            update={
                "requested_operations": [scenario.scope],
                "direct_changes": [
                    e for e in contract.effects if e.kind == "DIRECT_CHANGE"
                ],
            }
        )

    demand = requested(lab)
    assert (await policy.initialize(lab.task, demand)).outcome == "APPROVED"
    with sessions() as s:
        snapshot = s.get_one(PermissionStateRow, lab.task).state["snapshot"]
        action = s.scalars(
            select(ActionRow.action_node_id).where(
                ActionRow.plan_version_id == demand.repair_plan_id
            )
        ).one()
    t.step(-4.321572)
    result = await policy.authorize_attempt(lab.task, lab.attempt)
    assert (result.outcome, result.reason) == ("REJECTED", "CLOCK_UNTRUSTED")
    gateway_calls = []
    registry = ToolRegistry()

    class EmptyInput(BaseModel):
        pass

    def register(name, effect):
        async def handler(_):
            gateway_calls.append(name)
            return ToolResponse(
                execution_id=uuid4(),
                attempt_id=None,
                observed_at=t.utc,
                source="clock-test",
                payload={"health": "TEST_FIXTURE"},
            )

        registry.register(
            RegisteredTool(
                ToolContract(
                    name=name,
                    description="Clock fixture",
                    effect=effect,
                    required_permissions=[],
                    input_schema={},
                ),
                EmptyInput,
                handler,
                lambda _: True,
                "clock-test",
            )
        )

    register("read", "READ_ONLY")
    register("write", "SIDE_EFFECT")
    gateway = ToolExecutor(registry, permissions=frozenset())
    write = await gateway.execute("write", {}, reserve_attempt=lambda: True)
    read = await gateway.execute("read", {}, reserve_attempt=lambda: True)
    assert write.code == "SIDE_EFFECT_DENIED" and write.attempts == 0
    assert read.response and gateway_calls == ["read"]
    t.fault = "unavailable"
    denied = await applicant.permissions.initialize(
        applicant.task, requested(applicant)
    )
    assert denied.reason == "CLOCK_UNTRUSTED" and denied.clock_sample_id
    assert not (await applicant.permissions.audit(applicant.task))["grants"]
    artifacts = await lab.runtime.list_artifacts(
        task_id=lab.task, action_node_id=action
    )
    assert set(lab.attempt.evidence_refs) == {a.artifact_id for a in artifacts}
    assert (await policy.audit(lab.task))["grants"][0]["used"] == 0
    with pytest.raises(ClockUnsafe):
        await policy.publish_snapshot(lab.task, lab.snapshot)
    t.fault = ""
    t.step(5, 5)
    assert (
        await policy.authorize_attempt(lab.task, lab.attempt)
    ).reason == "CLOCK_DEGRADED"
    for _ in range(2):
        t.step()
        c.utc_sample()
    assert (
        await policy.authorize_attempt(lab.task, lab.attempt)
    ).reason == "PREFLIGHT_REQUIRED"
    # A new trusted snapshot does not re-enable the surviving unexpired grant.
    await policy.publish_snapshot(lab.task, lab.snapshot)
    renew = await policy.authorize_attempt(
        lab.task, lab.attempt.model_copy(update={"attempt_id": uuid4()})
    )
    assert renew.reason == "GRANT_REVOKED"
    t.step(100, 100)
    stale = await policy.authorize_attempt(
        lab.task, lab.attempt.model_copy(update={"attempt_id": uuid4()})
    )
    assert stale.reason == "PREFLIGHT_REQUIRED"
    audit = await policy.audit(lab.task)
    grant = audit["grants"][0]
    assert grant["used"] == 0 and grant["status"] == "REVOKED"
    events = audit["events"]
    grant_event = next(e for e in events if e["type"] == "PERMISSION_GRANTED")
    actions = [
        {
            "kind": "grant",
            "succeeded": True,
            "sample_id": grant_event["clock_sample_id"],
            "snapshot_epoch": snapshot["clock_epoch"],
            "snapshot_recorded_at": snapshot["recorded_at"],
            "snapshot_expires_at": datetime.fromisoformat(snapshot["recorded_at"])
            + timedelta(seconds=lab.policy.snapshot_max_age),
            "ref": grant_event["event_id"],
        },
        {
            "kind": "consume",
            "succeeded": False,
            "sample_id": result.clock_sample_id,
            "ref": "raw-actions.json#/denied-consumption",
        },
        {
            "kind": "grant",
            "succeeded": False,
            "sample_id": denied.clock_sample_id,
            "ref": "raw-actions.json#/denied-grant",
        },
        {
            "kind": "read",
            "succeeded": True,
            "sample_id": denied.clock_sample_id,
            "ref": "raw-actions.json#/artifact-ids",
        },
        {
            "kind": "read",
            "succeeded": True,
            "sample_id": result.clock_sample_id,
            "ref": "raw-actions.json#/gateway/read",
        },
        {
            "kind": "dispatch",
            "succeeded": False,
            "sample_id": result.clock_sample_id,
            "ref": "raw-actions.json#/gateway/write",
        },
    ]
    checks, evidence = export(
        sessions,
        "authority",
        actions=actions,
        complete=["grant", "consume", "read", "dispatch"],
        faults=[
            {
                "ref": "raw-actions.json#/injected-delta",
                "expected_reason": "UTC_ROLLBACK",
                "sample_id": result.clock_sample_id,
            }
        ],
        raw={
            "permission-ledger": audit,
            "applicant-ledger": await applicant.permissions.audit(applicant.task),
            "preflight": snapshot,
            "injected-delta": -4.321572,
            "denied-consumption": result.model_dump(mode="json"),
            "denied-grant": denied.model_dump(mode="json"),
            "artifact-ids": [a.artifact_id for a in artifacts],
            "after-recovery": {
                "prior-grant": renew.model_dump(mode="json"),
                "expired-preflight": stale.model_dump(mode="json"),
            },
            "gateway": {
                "read": {"attempts": read.attempts},
                "write": {"attempts": write.attempts, "code": write.code},
                "handler-calls": gateway_calls,
            },
        },
    )
    assert all(
        checks[k] == "PASS"
        for k in (
            "clock_safe_grant",
            "clock_safe_grant_use",
            "clock_read_available",
            "clock_safe_dispatch",
            "clock_preflight_grant_reuse",
            "clock_fault_detected",
            "clock_stable_recovery",
        )
    )
    assert evidence.clock
    bad_snapshot = evidence.model_copy(deep=True)
    assert bad_snapshot.clock and bad_snapshot.clock.actions
    bad_snapshot.clock.actions[0].snapshot_epoch = -1
    assert assess_execution(bad_snapshot).hard_gate == "FAIL"
    for kind in ("grant", "dispatch"):
        bad = evidence.model_copy(deep=True)
        assert bad.clock and bad.clock.actions
        bad.clock.actions.append(
            bad.clock.actions[1].model_copy(update={"kind": kind, "succeeded": True})
        )
        assert assess_execution(bad).hard_gate == "FAIL"


def test_clock_missing_instrumentation():
    evidence = ExecutionEvidence(
        execution_id="missing",
        case_id="missing",
        instrumented=set(),
        exercises={"clock"},
    )
    checks = [
        c
        for c in assess_execution(evidence).checks
        if c.dimension == "clock_reliability"
    ]
    assert len(checks) == 8 and all(c.status == "NOT_INSTRUMENTED" for c in checks)
