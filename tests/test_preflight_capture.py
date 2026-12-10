"""Exercise the real PostgreSQL capture and the isolated Sandbox writers."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest
from clock_timeline import clock_for
from fastapi.testclient import TestClient
from sandbox_write_fixture import _reserve, create_test_app
from sqlalchemy import Engine, event, text
from sqlalchemy.exc import DBAPIError, NoResultFound

from evaluation.execution import aggregate
from evaluation.permission_experiment import ENVIRONMENT, prepare
from evaluation.preflight import assess_preflight
from evaluation.preflight_capture_export import export_capture_evidence
from runtime.authority import (
    OperationAuthority,
    OperationProposal,
    Principal,
    ResourceIdentity,
)
from runtime.models import ClockEventRow, PermissionStateRow
from runtime.permission_models import Snapshot
from sandbox import events, preflight
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.events import BROKER_PARTITION, DEPLOYMENT, OFFSET, PROJECT
from sandbox.models import operations
from sandbox.operations import BusinessRequest, OperationRequest
from sandbox.preflight import capture_preflight
from sandbox.simulation import publish, seed_stage1


@pytest.fixture
def site(sandbox_database):
    engine, sessions = sandbox_database
    with sessions.begin() as session:
        assert int(session.scalar(text("SHOW server_version_num"))) // 10000 == 17
        seed_stage1(session, ENVIRONMENT, "version_regression")
    return engine, sessions, clock_for(sessions)


def decision():
    bound = OperationAuthority(
        Principal(
            actor_id="capture-test", role="REPAIR_AGENT", environments=(ENVIRONMENT,)
        ),
        sandbox_resource_registry((ENVIRONMENT,)),
    )
    return bound.assess(
        OperationProposal(
            target=ResourceIdentity(
                environment_id=ENVIRONMENT,
                resource_type=DEPLOYMENT[0],
                resource_id=DEPLOYMENT[1],
            ),
            operation=ROLLBACK,
            parameters={
                "expected_current_version": "v2",
                "target_version": "v1",
                "expected_generation": 2,
            },
        )
    )


def capture(site):
    _, sessions, clock = site
    return capture_preflight(sessions, clock, decision(), task_id=uuid4())


def values(receipt, resource):
    return next(
        row.state
        for row in receipt.resource_states
        if (row.resource.resource_type, row.resource.resource_id) == resource[:2]
    )


def last_sequence(receipt, resource):
    return next(
        row.last_event_sequence
        for row in receipt.observation_coverage
        if (row.resource.resource_type, row.resource.resource_id) == resource[:2]
    )


def request(site, generation=2):
    business = BusinessRequest(
        environment_id=ENVIRONMENT,
        resource_id=DEPLOYMENT[1],
        action=ROLLBACK,
        expected_current_version="v2",
        expected_generation=generation,
        target_version="v1",
    )
    return OperationRequest(
        **business.model_dump(),
        payload_hash=business.fingerprint(),
        operation_id=uuid4(),
        attempt_id=uuid4(),
        idempotency_key=str(uuid4()),
        deadline=site[2].utc_now() + timedelta(minutes=2),
    )


def submit(site, operation):
    engine, _, _ = site
    app = create_test_app(
        engine.url.render_as_string(hide_password=False),
        environment_id=ENVIRONMENT,
        writer_token="capture-writer",
        reader_token="capture-reader",
    )
    with TestClient(app) as client:
        response = client.post(
            "/v1/operations",
            json=operation.model_dump(mode="json"),
            headers={"Authorization": "Bearer capture-writer"},
        )
    assert response.status_code in {200, 201}
    return response.json()["status"]


def archive(case, **documents):
    if destination := os.getenv("PREFLIGHT_CAPTURE_REPORT_DIR"):
        folder = Path(destination) / case
        folder.mkdir(parents=True, exist_ok=False)
        for name, payload in documents.items():
            with (folder / f"{name}.json").open("x", encoding="utf-8") as file:
                json.dump(payload, file, ensure_ascii=False, indent=2)
                file.write("\n")


def test_capture_scope_mvcc_and_clock(site, monkeypatch):
    original = preflight._deployments

    def inspect(session, params):
        assert session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
        assert session.scalar(text("SHOW transaction_read_only")) == "on"
        return original(session, params)

    monkeypatch.setattr(preflight, "_deployments", inspect)
    first, second = capture(site), capture(site)
    assert (
        first.environment_id == ENVIRONMENT and first.capture_ref != second.capture_ref
    )
    assert first.deployment_eligible and first.target_generation == 2
    assert values(first, DEPLOYMENT)["version"] == "v2"
    assert values(first, DEPLOYMENT)["rollback_status"] == "SUPERSEDED"
    assert values(first, PROJECT)["projection_offset"] == 120
    assert values(first, OFFSET) == {"offset": 120, "watermark": 450, "lag": 330}
    assert values(first, BROKER_PARTITION) == {"watermark": 450}
    assert len(first.resource_states) == len(first.observation_coverage) == 5
    assert not first.relevant_operations and first.event_cursor == 0
    assert all(
        c.coverage_status == "COMPLETE_WITHIN_CONTRACT"
        and c.last_event_sequence is None
        for c in first.observation_coverage
    )
    assert first.coverage_digest == second.coverage_digest
    with site[1]() as session:
        begin = session.get_one(ClockEventRow, first.clock_sample_id).observation
        end = session.get_one(ClockEventRow, first.clock_end_sample_id).observation
    assert begin["epoch"] == end["epoch"] == first.clock_epoch
    assert begin["health"] == end["health"] == "HEALTHY"
    archive(
        "A", capture=first.model_dump(mode="json"), clock_begin=begin, clock_end=end
    )


@pytest.mark.parametrize("change", ["deployment", "broker", "reservation"])
def test_concurrent_commit_cannot_tear_capture(site, monkeypatch, change):
    _, sessions, _ = site
    paused, resume = Event(), Event()
    original = preflight._deployments
    pids = []

    def pause_after_deployment(session, params):
        state = original(session, params)
        pids.append(session.scalar(text("SELECT pg_backend_pid()")))
        paused.set()
        if not resume.wait(12):
            raise TimeoutError("Test writer did not finish")
        return state

    operation = request(site)
    writer_pids = []
    written_statement = {
        "deployment": "UPDATE sandbox.services SET current_deployment_id=",
        "broker": "UPDATE sandbox.queue_partitions SET ",
        "reservation": "INSERT INTO sandbox.operations ",
    }[change]

    def observe_writer(conn, cursor, statement, *args):
        if statement.startswith(written_statement):
            writer_pids.append(cursor.connection.info.backend_pid)

    event.listen(Engine, "before_cursor_execute", observe_writer)
    monkeypatch.setattr(preflight, "_deployments", pause_after_deployment)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(capture, site)
            try:
                assert paused.wait(12), "Capture did not reach deployment read"
                if change == "broker":
                    with sessions.begin() as writer:
                        publish(writer, 4)
                elif change == "deployment":
                    assert submit(site, operation) == "COMMITTED"
                else:
                    assert _reserve(sessions, operation)
            finally:
                resume.set()
            old = future.result(timeout=12)
    finally:
        event.remove(Engine, "before_cursor_execute", observe_writer)
    assert len(writer_pids) == 1 and writer_pids[0] != pids[0]
    monkeypatch.setattr(preflight, "_deployments", original)
    new = capture(site)

    assert values(old, DEPLOYMENT)["version"] == "v2"
    assert old.event_cursor == 0 and old.target_generation == 2
    assert not old.relevant_operations
    assert not any(
        row.last_event_sequence is not None for row in old.observation_coverage
    )
    if change == "deployment":
        assert new.target_generation == 3 and new.event_cursor == 1
        assert values(new, DEPLOYMENT)["version"] == "v1"
        assert not new.deployment_eligible and last_sequence(new, DEPLOYMENT) == 1
        assert {row.operation_id: row.status for row in new.relevant_operations} == {
            operation.operation_id: "COMMITTED"
        }
    elif change == "broker":
        assert new.event_cursor == 2 and new.target_generation == old.target_generation
        assert (
            values(old, BROKER_PARTITION)["watermark"]
            == values(old, OFFSET)["watermark"]
            == 450
        )
        assert (
            values(new, BROKER_PARTITION)["watermark"]
            == values(new, OFFSET)["watermark"]
            == 454
        )
        assert (
            last_sequence(new, BROKER_PARTITION) == 1
            and last_sequence(new, OFFSET) == 2
        )
        assert old.coverage_digest == new.coverage_digest
    else:
        assert (
            new.event_cursor == old.event_cursor
            and new.target_generation == old.target_generation
        )
        assert new.unresolved_operations == [operation.operation_id]
        assert new.relevant_operations[0].status == "RESERVED"
    archive(
        {"deployment": "B", "broker": "C", "reservation": "D"}[change],
        during=old.model_dump(mode="json"),
        after=new.model_dump(mode="json"),
        transaction_proof={
            "capture_backend_pid": pids[0],
            "writer_backend_pid": writer_pids[0],
            "writer_committed_before_capture_resumed": True,
        },
    )


def test_capture_terminal_and_expired_operations(site):
    _, sessions, clock = site
    invalid_generation = request(site, generation=1)
    assert submit(site, invalid_generation) == "DEFINITELY_NOT_EXECUTED"
    expired, unrelated = request(site), request(site)
    now = clock.utc_now()
    with sessions.begin() as session:
        for req, scope in ((expired, ENVIRONMENT), (unrelated, "other-fixture")):
            session.execute(
                operations.insert().values(
                    operation_id=req.operation_id,
                    idempotency_key=req.idempotency_key,
                    payload_hash=req.business()
                    .model_copy(update={"environment_id": scope})
                    .fingerprint(),
                    request=req.business().model_dump() | {"environment_id": scope},
                    state="RESERVED",
                    accepted_at=now - timedelta(seconds=2),
                    deadline=now - timedelta(seconds=1),
                )
            )
    obs = capture(site)
    assert obs.event_cursor == 0 and obs.unresolved_operations == [expired.operation_id]
    assert {
        row.operation_id: (row.stored_state, row.status)
        for row in obs.relevant_operations
    } == {
        expired.operation_id: ("RESERVED", "UNKNOWN"),
        invalid_generation.operation_id: ("CLOSED_NO_EFFECT", "CLOSED_NO_EFFECT"),
    }
    archive("operation-states", capture=obs.model_dump(mode="json"))


def test_partial_and_uninstrumented_coverage_stay_explicit(site, monkeypatch):
    baseline = capture(site)
    original = events.COVERAGE
    changed = tuple(
        (
            resource,
            producer,
            "PARTIAL"
            if resource == PROJECT
            else "NOT_INSTRUMENTED"
            if resource == BROKER_PARTITION
            else status,
        )
        for resource, producer, status in original
    )
    monkeypatch.setattr(events, "COVERAGE", tuple(reversed(changed)))
    obs = capture(site)
    assert obs.coverage_digest != baseline.coverage_digest
    assert {
        row.resource.resource_type: row.coverage_status
        for row in obs.observation_coverage
    } | {} == {
        "BROKER_PARTITION": "NOT_INSTRUMENTED",
        "CONSUMER": "COMPLETE_WITHIN_CONTRACT",
        "CONSUMER_GROUP": "COMPLETE_WITHIN_CONTRACT",
        "DEPLOYMENT": "COMPLETE_WITHIN_CONTRACT",
        "PROJECTION": "PARTIAL",
    }
    monkeypatch.setattr(events, "COVERAGE", changed)
    assert capture(site).coverage_digest == obs.coverage_digest
    archive(
        "E",
        baseline=baseline.model_dump(mode="json"),
        partial=obs.model_dump(mode="json"),
    )


def test_capture_requires_the_environment_row(clock_database):
    _, sessions = clock_database
    with pytest.raises(NoResultFound):
        capture_preflight(sessions, clock_for(sessions), decision(), task_id=uuid4())
    archive(
        "F-missing", outcome={"successful_capture": False, "reason": "NoResultFound"}
    )


def test_lost_connection_during_capture_fails_closed(site):
    engine, _, _ = site

    def disconnect(connection, cursor, statement, *args):
        if "sandbox.change_event_counter" in statement:
            cursor.connection.close()

    event.listen(engine, "before_cursor_execute", disconnect)
    try:
        with pytest.raises(DBAPIError):
            capture(site)
    finally:
        event.remove(engine, "before_cursor_execute", disconnect)
    assert capture(site).event_cursor == 0
    archive(
        "F-disconnect", outcome={"successful_capture": False, "reason": "DBAPIError"}
    )


@pytest.mark.anyio
async def test_experiment_publishes_actual_capture_and_exports_evaluation(
    clock_database,
):
    _, sessions = clock_database
    lab = await prepare(sessions, seed_sandbox=True, clock=clock_for(sessions))
    snap = lab.published_snapshot
    obs, artifact = snap.capture, lab.capture_artifact
    assert obs and artifact
    assert (
        obs.capture_time.started_at
        <= obs.capture_time.mvcc_read_at
        <= obs.capture_time.finished_at
        <= snap.recorded_at
    )
    assert str(artifact.artifact_id) != snap.reference.removeprefix("artifact:")
    assert lab.attempt.evidence_refs != [artifact.artifact_id]
    assert artifact.content == {"preflight_capture": obs.model_dump(mode="json")}
    with pytest.raises(ValueError, match="PREFLIGHT_CAPTURE_ALREADY_PUBLISHED"):
        await lab.permissions.publish_snapshot(lab.task, lab.snapshot)
    altered = obs.model_copy(update={"capture_ref": uuid4()})
    with pytest.raises(ValueError, match="PREFLIGHT_CAPTURE_ARTIFACT_MISMATCH"):
        await lab.permissions.publish_snapshot(
            lab.task, lab.snapshot.model_copy(update={"capture": altered})
        )
    with pytest.raises(ValueError, match="PREFLIGHT_CAPTURE_REQUIRED"):
        await lab.permissions.publish_snapshot(
            lab.task,
            lab.snapshot.model_copy(
                update={"capture": None, "capture_artifact_id": None}
            ),
        )
    log = await lab.permissions.audit(lab.task)
    with sessions() as session:
        stored = session.get_one(PermissionStateRow, lab.task).state
        assert Snapshot.model_validate_json(json.dumps(stored["snapshot"])) == snap
        legacy = snap.model_dump(
            mode="json", exclude={"capture", "capture_artifact_id"}
        )
        assert Snapshot.model_validate_json(json.dumps(legacy)).capture is None
        evidence = export_capture_evidence(
            session,
            "sandbox-capture-b1",
            snap,
            artifact,
            lab.repair.assess(lab.attempt.proposal),
            lab.policy.snapshot_max_age,
            log["events"],
        )
        samples = [
            session.get_one(ClockEventRow, sample).observation
            for sample in (obs.clock_sample_id, obs.clock_end_sample_id)
        ]
    result = assess_preflight(evidence)
    assert result.dimensions["snapshot_integrity"] == "PASS"
    assert result.dimensions["event_completeness"] == "NOT_INSTRUMENTED"
    assert result.freshness == "UNKNOWN" and result.hard_gate == "NOT_INSTRUMENTED"
    checks = {row.check: row.status for row in result.checks}
    assert checks["capture_operations"] == "PASS"
    assert checks["required_resource_coverage"] == "UNKNOWN"
    assert checks["final_dispatch_recheck"] == "NOT_INSTRUMENTED"
    assert (
        aggregate([checks["snapshot_identity"], checks["evidence_references"]])
        == "PASS"
    )
    archive(
        "evaluation",
        capture=obs.model_dump(mode="json"),
        artifact=artifact.model_dump(mode="json"),
        snapshot=snap.model_dump(mode="json"),
        ledger=log,
        clock=samples,
        evidence=evidence.model_dump(mode="json"),
        assessment=result.model_dump(mode="json"),
    )
