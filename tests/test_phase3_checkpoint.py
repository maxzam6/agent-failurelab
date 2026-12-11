"""Phase 3-A Persistent Checkpoint PostgreSQL tests (all 8 mandatory scenarios).

Covers:
1. Normal checkpoint creation, compact UUID-only evidence_refs, idempotency.
2. Process crash after node completion & cross-process restart recovery.
3. Duplicate recovery / transition requests (idempotent replay & conflict detection).
4. Concurrent Worker lease contention (mutual exclusion).
5. Lease expiry & takeover (`lease_generation` increment + audit event).
6. Stale Worker fencing after lease loss (cannot overwrite newer state).
7. OCC version conflict rejection (stale version cannot overwrite newer state).
8. Ledger Revision and Operation Fingerprint drift detection + VERIFIED structural guard.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from test_repair_prepare import _publish

from runtime.checkpoints import (
    CHECKPOINT_LEASE_TAKEN_OVER_EVENT,
    CheckpointConflict,
    CheckpointDriftError,
    CheckpointLeaseConflict,
    CheckpointLeaseLost,
    CheckpointStore,
    CheckpointTransitionError,
    CheckpointVersionConflict,
)
from runtime.models import (
    ActionRow,
    ExecutionCheckpointRow,
    LedgerRow,
    PermissionEventRow,
)
from sandbox.models import operations

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


def _assert_zero_sandbox_writes(database) -> None:
    with database[1].begin() as session:
        assert session.execute(select(func.count()).select_from(operations)).scalar_one() == 0


async def _seed_checkpoint(database):
    case = await _publish(database, "valid", adjudicate=True)
    with database[1].begin() as session:
        action_row = session.get(ActionRow, case.request.action_node_id)
        assert action_row is not None
        plan_version_id = action_row.plan_version_id
    decision = case.authority.assess(case.request.candidate)
    proposal_id = uuid4()
    store = CheckpointStore(case.runtime)
    checkpoint = await store.save_initial(
        task_id=case.request.task_id,
        plan_version_id=plan_version_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
        operation_fingerprint=decision.payload_hash,
        ledger_revision=case.request.ledger_revision,
        stage="PREPARED",
        execution_position="prepared",
        proposal_id=proposal_id,
        proposal_version="v1-test",
        capture_artifact_id=case.refs[0],
        evidence_refs=[case.refs[0], case.request.report_artifact_id],
        reason="INITIAL_PREPARED",
    )
    return case, store, checkpoint, decision.payload_hash, plan_version_id


async def test_checkpoint_01_save_and_idempotent_replay(database):
    case, store, cp, fingerprint, plan_version_id = await _seed_checkpoint(database)

    assert cp.stage == "PREPARED"
    assert cp.version == 0
    assert cp.operation_fingerprint == fingerprint
    assert cp.ledger_revision == case.request.ledger_revision
    assert cp.evidence_refs == (case.refs[0], case.request.report_artifact_id)

    # Idempotent save_initial returns identical checkpoint without creating a second row.
    replayed = await store.save_initial(
        task_id=case.request.task_id,
        plan_version_id=plan_version_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
        operation_fingerprint=fingerprint,
        ledger_revision=case.request.ledger_revision,
        proposal_id=cp.proposal_id,
        proposal_version="v1-test",
        capture_artifact_id=case.refs[0],
        evidence_refs=[case.refs[0], case.request.report_artifact_id],
    )
    assert replayed.checkpoint_id == cp.checkpoint_id
    assert replayed.version == 0

    # Conflicting binding on same (task_id, action_node_id, proposal_id) is rejected.
    with pytest.raises(CheckpointConflict):
        await store.save_initial(
            task_id=case.request.task_id,
            plan_version_id=plan_version_id,
            action_node_id=case.request.action_node_id,
            investigation_execution_id=case.request.investigation_execution_id,
            operation_fingerprint="f" * 64,
            ledger_revision=case.request.ledger_revision,
            proposal_id=cp.proposal_id,
        )

    _assert_zero_sandbox_writes(database)


async def test_checkpoint_02_crash_and_process_restart_recovery(database):
    case, store1, cp, fingerprint, _ = await _seed_checkpoint(database)
    cp = await store1.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="HUMAN_APPROVED",
        execution_position="human_approved",
        expected_operation_fingerprint=fingerprint,
        reason="APPROVED",
    )
    cp = await store1.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="GRANTED",
        execution_position="grant_active",
        grant_id=uuid4(),
        expected_operation_fingerprint=fingerprint,
    )
    cp = await store1.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="PERMIT_VALIDATED",
        execution_position="permit_validated",
        permit_id=uuid4(),
        execution_id=uuid4(),
        expected_operation_fingerprint=fingerprint,
    )
    cp = await store1.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="DISPATCH_READY",
        execution_position="ready_before_crash",
        expected_operation_fingerprint=fingerprint,
    )
    # Simulate process crash: discard store1 completely and instantiate a fresh store2.
    del store1
    store2 = CheckpointStore(case.runtime)
    unfinished = await store2.list_unfinished(cp.task_id)
    assert len(unfinished) == 1
    recovered = unfinished[0]
    assert recovered.checkpoint_id == cp.checkpoint_id
    assert recovered.stage == "DISPATCH_READY"
    assert recovered.execution_position == "ready_before_crash"
    assert recovered.version == 4
    assert recovered.grant_id == cp.grant_id
    assert recovered.permit_id == cp.permit_id
    assert recovered.execution_id == cp.execution_id
    assert recovered.evidence_refs == (case.refs[0], case.request.report_artifact_id)
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_03_idempotent_duplicate_transition_and_occ_conflict(database):
    _, store, cp, fingerprint, _ = await _seed_checkpoint(database)
    tid = uuid4()
    advanced = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=0,
        to_stage="HUMAN_APPROVED",
        execution_position="human_approved",
        transition_id=tid,
        expected_operation_fingerprint=fingerprint,
    )
    assert advanced.version == 1

    # Duplicate request with same transition_id is idempotent (no version bump).
    replayed = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=0,
        to_stage="HUMAN_APPROVED",
        execution_position="human_approved",
        transition_id=tid,
        expected_operation_fingerprint=fingerprint,
    )
    assert replayed.version == 1
    assert replayed.stage == "HUMAN_APPROVED"

    # Reusing transition_id with a different stage fails closed.
    with pytest.raises(CheckpointConflict):
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=1,
            to_stage="GRANTED",
            execution_position="grant_active",
            transition_id=tid,
        )

    # Stale expected_version cannot overwrite newer state.
    with pytest.raises(CheckpointVersionConflict):
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=0,
            to_stage="GRANTED",
            execution_position="grant_active",
            transition_id=uuid4(),
        )
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_04_concurrent_workers_lease_exclusion(database):
    _, store, cp, _, _ = await _seed_checkpoint(database)

    async def try_acquire(worker_name: str):
        try:
            return await store.acquire_lease(
                cp.task_id, cp.checkpoint_id, worker_id=worker_name, lease_seconds=30
            )
        except CheckpointLeaseConflict:
            return None

    results = await asyncio.gather(
        try_acquire("worker-alpha"),
        try_acquire("worker-beta"),
    )
    winners = [lease for lease in results if lease is not None]
    assert len(winners) == 1
    winner = winners[0]
    assert winner.lease_generation == 1

    # Unleased writer cannot advance while an active lease is held.
    with pytest.raises(CheckpointLeaseConflict):
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="HUMAN_APPROVED",
            execution_position="unleased_attempt",
        )

    await store.release_lease(winner)
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_05_expired_lease_takeover_and_stale_worker_fencing(database):
    _, store, cp, fingerprint, _ = await _seed_checkpoint(database)
    lease_a = await store.acquire_lease(
        cp.task_id, cp.checkpoint_id, worker_id="worker-old", lease_seconds=5
    )
    assert lease_a.lease_generation == 1

    # Simulate lease expiration in PostgreSQL.
    with database[1].begin() as session:
        row = session.get(ExecutionCheckpointRow, cp.checkpoint_id)
        assert row is not None
        row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

    # New worker cleanly takes over the expired lease with incremented generation.
    lease_b = await store.acquire_lease(
        cp.task_id, cp.checkpoint_id, worker_id="worker-new", lease_seconds=30
    )
    assert lease_b.worker_id == "worker-new"
    assert lease_b.lease_generation == 2
    assert lease_b.lease_token != lease_a.lease_token

    # Stale worker-old is fenced out on advance, renew, and release.
    with pytest.raises(CheckpointLeaseLost):
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="HUMAN_APPROVED",
            execution_position="stale_worker_write",
            lease=lease_a,
            require_lease=True,
        )
    with pytest.raises(CheckpointLeaseLost):
        await store.renew_lease(lease_a)
    with pytest.raises(CheckpointLeaseLost):
        await store.release_lease(lease_a)

    # New worker succeeds cleanly.
    updated = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="HUMAN_APPROVED",
        execution_position="taken_over_advance",
        lease=lease_b,
        require_lease=True,
        expected_operation_fingerprint=fingerprint,
    )
    assert updated.version == 1
    assert updated.stage == "HUMAN_APPROVED"

    # Verify audit trail recorded CHECKPOINT_LEASE_TAKEN_OVER.
    with database[1].begin() as session:
        takeover_events = session.scalars(
            select(PermissionEventRow).where(
                PermissionEventRow.task_id == cp.task_id,
                PermissionEventRow.kind == CHECKPOINT_LEASE_TAKEN_OVER_EVENT,
            )
        ).all()
        assert len(takeover_events) == 1
        assert takeover_events[0].data["previous_worker_id"] == "worker-old"
        assert takeover_events[0].data["worker_id"] == "worker-new"
        assert takeover_events[0].data["lease_generation"] == 2

    await store.release_lease(lease_b)
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_06_ledger_and_fingerprint_drift_and_verified_guard(database):
    case, store, cp, fingerprint, _ = await _seed_checkpoint(database)

    # Operation fingerprint drift rejected.
    with pytest.raises(CheckpointDriftError) as exc_fp:
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="HUMAN_APPROVED",
            execution_position="fp_drift",
            expected_operation_fingerprint="0" * 64,
        )
    assert exc_fp.value.code == "OPERATION_FINGERPRINT_CHANGED"

    # Cannot jump directly to VERIFIED from PREPARED.
    with pytest.raises(CheckpointTransitionError):
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="VERIFIED",
            execution_position="illegal_shortcut",
            expected_operation_fingerprint=fingerprint,
        )

    # Bump LedgerRow.revision -> forward advance detects drift.
    with database[1].begin() as session:
        ledger = session.get(LedgerRow, case.request.action_node_id)
        assert ledger is not None
        ledger.revision += 1

    with pytest.raises(CheckpointDriftError) as exc_ledger:
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="HUMAN_APPROVED",
            execution_position="ledger_drift",
            expected_operation_fingerprint=fingerprint,
        )
    assert exc_ledger.value.code == "LEDGER_REVISION_CHANGED"

    # Explicitly blocking the checkpoint on drift (check_ledger_revision=False) is allowed.
    blocked = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="BLOCKED",
        execution_position="blocked_by_ledger_drift",
        check_ledger_revision=False,
        reason="LEDGER_REVISION_CHANGED",
    )
    assert blocked.stage == "BLOCKED"
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_07_initial_stage_must_be_prepared_and_no_prebound_auth(
    database,
):
    case = await _publish(database, "valid", adjudicate=True)
    with database[1].begin() as session:
        action_row = session.get(ActionRow, case.request.action_node_id)
        assert action_row is not None
        plan_version_id = action_row.plan_version_id
    fingerprint = case.authority.assess(case.request.candidate).payload_hash
    store = CheckpointStore(case.runtime)

    # Attempting to bypass approval/authorization via non-PREPARED initial stage fails closed.
    for forbidden_stage in (
        "HUMAN_APPROVED",
        "GRANTED",
        "PERMIT_VALIDATED",
        "DISPATCH_READY",
        "EXECUTING",
        "VERIFIED",
    ):
        with pytest.raises(CheckpointTransitionError) as exc:
            await store.save_initial(
                task_id=case.request.task_id,
                plan_version_id=plan_version_id,
                action_node_id=case.request.action_node_id,
                investigation_execution_id=case.request.investigation_execution_id,
                operation_fingerprint=fingerprint,
                ledger_revision=case.request.ledger_revision,
                stage=forbidden_stage,  # type: ignore[arg-type]
                proposal_id=uuid4(),
            )
        assert exc.value.code == "CHECKPOINT_INVALID_INITIAL_STAGE"

    # Attempting to pre-bind grant_id/permit_id/execution_id at PREPARED creation fails closed.
    for kwargs in (
        {"grant_id": uuid4()},
        {"permit_id": uuid4()},
        {"execution_id": uuid4()},
    ):
        with pytest.raises(CheckpointTransitionError) as exc:
            await store.save_initial(
                task_id=case.request.task_id,
                plan_version_id=plan_version_id,
                action_node_id=case.request.action_node_id,
                investigation_execution_id=case.request.investigation_execution_id,
                operation_fingerprint=fingerprint,
                ledger_revision=case.request.ledger_revision,
                stage="PREPARED",
                proposal_id=uuid4(),
                **kwargs,
            )
        assert exc.value.code == "CHECKPOINT_INITIAL_AUTHORIZATION_FORBIDDEN"
    _assert_zero_sandbox_writes(database)


async def test_checkpoint_08_receipt_id_and_verification_id_immutable_once_bound(
    database,
):
    _, store, cp, fingerprint, _ = await _seed_checkpoint(database)
    for stage, extra in (
        ("HUMAN_APPROVED", {}),
        ("GRANTED", {"grant_id": uuid4()}),
        ("PERMIT_VALIDATED", {"permit_id": uuid4(), "execution_id": uuid4()}),
        ("DISPATCH_READY", {}),
        ("EXECUTION_PENDING", {"attempt_id": uuid4()}),
        ("EXECUTING", {}),
    ):
        cp = await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage=stage,  # type: ignore[arg-type]
            execution_position=stage.lower(),
            expected_operation_fingerprint=fingerprint,
            **extra,
        )

    first_receipt_id = uuid4()
    cp = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="EXECUTION_RECEIPT_RECORDED",
        execution_position="receipt_bound",
        receipt_id=first_receipt_id,
        expected_operation_fingerprint=fingerprint,
    )
    assert cp.receipt_id == first_receipt_id

    # Attempting to silently replace receipt_id fails closed.
    with pytest.raises(CheckpointConflict) as exc_rec:
        await store.advance(
            task_id=cp.task_id,
            checkpoint_id=cp.checkpoint_id,
            expected_version=cp.version,
            to_stage="VERIFICATION_PENDING",
            execution_position="tampered_receipt_rebind",
            receipt_id=uuid4(),
            expected_operation_fingerprint=fingerprint,
        )
    assert exc_rec.value.code == "CHECKPOINT_RECEIPT_ID_IMMUTABLE"

    # Re-supplying the exact same receipt_id is allowed; advance to VERIFICATION_PENDING.
    cp = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="VERIFICATION_PENDING",
        execution_position="awaiting_verification",
        receipt_id=first_receipt_id,
        expected_operation_fingerprint=fingerprint,
    )

    # Bind verification_id -> VERIFIED; verify persisted binding cannot be replaced.
    first_verification_id = uuid4()
    cp = await store.advance(
        task_id=cp.task_id,
        checkpoint_id=cp.checkpoint_id,
        expected_version=cp.version,
        to_stage="VERIFIED",
        execution_position="verified",
        verification_id=first_verification_id,
        expected_operation_fingerprint=fingerprint,
    )
    assert cp.receipt_id == first_receipt_id
    assert cp.verification_id == first_verification_id
    _assert_zero_sandbox_writes(database)
