"""Transactional storage for a single version-bound confirmation turn."""

from collections.abc import Sequence
from datetime import timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4, uuid5

from pydantic import ValidationError
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from runtime.confirmation_resolution import verified_resolution
from runtime.models import ArtifactRow, PermissionEventRow, RevisionRow
from runtime.read_receipt import source_digest
from runtime.repair_confirmation import (
    ATTESTED_EVENT,
    BATCH_EVENT,
    CONFIRMATION_OBSERVATION_SOURCE,
    FAILED_EVENT,
    TURN_EVENT,
    AttestationProposal,
    ConfirmationAttestation,
    ConfirmationBatch,
    ConfirmationItem,
    ConfirmationObservation,
    ConfirmationTurn,
)
from runtime.repositories import LedgerRepository
from runtime.result_store import LedgerItem, RepairSource

if TYPE_CHECKING:
    from runtime.service import PostgresRuntime

TURN_SECONDS = 30


class ConfirmationRejected(RuntimeError):
    pass


def source_version(source: RepairSource) -> str:
    payload = source.model_dump(mode="json", exclude={"invalid_artifact_ids"})
    payload["invalid_artifact_ids"] = sorted(
        str(ref) for ref in source.invalid_artifact_ids
    )
    return source_digest(payload)


class ConfirmationStore:
    def __init__(self, runtime: "PostgresRuntime") -> None:
        self.runtime = runtime

    def _current(self, session: Session, batch: ConfirmationBatch) -> RepairSource:
        self.runtime._task(session, batch.task_id, lock=True)
        self.runtime._action(session, batch.action_node_id, batch.task_id, lock=True)
        return self.runtime._repair_source(
            session, batch.task_id, batch.action_node_id, batch.execution_id
        )

    def _append(
        self,
        session: Session,
        scope: ConfirmationBatch,
        kind: str,
        event_id: UUID,
        **data,
    ) -> None:
        self.runtime._append_claim_event(
            session,
            scope.task_id,
            scope.action_node_id,
            scope.execution_id,
            kind,
            event_id,
            self.runtime.clock.utc_now(),
            data,
        )

    def _batch(self, session: Session, batch_id: UUID) -> ConfirmationBatch:
        row = session.get(PermissionEventRow, batch_id)
        if row is None or row.kind != BATCH_EVENT:
            raise ConfirmationRejected("CONFIRMATION_BATCH_NOT_FOUND")
        batch = ConfirmationBatch.model_validate(row.data.get("batch"))
        if (
            row.task_id != batch.task_id
            or batch.batch_id != batch_id
            or not batch.digest_valid()
        ):
            raise ConfirmationRejected("CONFIRMATION_BATCH_INVALID")
        return batch

    async def publish(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        execution_id: UUID,
        report_id: UUID,
        fingerprint: str,
        source: RepairSource,
        items: Sequence[ConfirmationItem],
    ) -> ConfirmationBatch:
        version = source_version(source)
        batch_id = uuid5(
            execution_id,
            f"repair-confirmation:{task_id}:{action_node_id}:{report_id}:{fingerprint}:{version}",
        )

        def work(session: Session) -> ConfirmationBatch:
            fields = {
                "batch_id": batch_id,
                "task_id": task_id,
                "action_node_id": action_node_id,
                "execution_id": execution_id,
                "report_artifact_id": report_id,
                "source_ledger_revision": source.ledger.revision,
                "operation_fingerprint": fingerprint,
                "source_digest": version,
                "items": tuple(items),
                "created_at": self.runtime.clock.utc_now(),
            }
            provisional = ConfirmationBatch.model_validate(
                fields | {"batch_digest": "0" * 64}
            )
            batch = provisional.model_copy(
                update={
                    "batch_digest": source_digest(
                        provisional.model_dump(mode="json", exclude={"batch_digest"})
                    )
                }
            )
            if source_version(self._current(session, batch)) != batch.source_digest:
                raise ConfirmationRejected("CONFIRMATION_SOURCE_CHANGED")
            if session.get(PermissionEventRow, batch_id) is not None:
                existing = self._batch(session, batch_id)
                if (
                    existing.source_digest != batch.source_digest
                    or existing.items != batch.items
                ):
                    raise ConfirmationRejected("CONFIRMATION_BATCH_CHANGED")
                return existing
            self._append(
                session,
                batch,
                BATCH_EVENT,
                batch_id,
                batch=batch.model_dump(mode="json"),
            )
            return batch

        return await self.runtime._run(work)

    async def start(self, batch_id: UUID) -> ConfirmationTurn:
        def work(session: Session) -> ConfirmationTurn:
            batch = self._batch(session, batch_id)
            if source_version(self._current(session, batch)) != batch.source_digest:
                raise ConfirmationRejected("CONFIRMATION_SOURCE_CHANGED")
            event_id = uuid5(batch_id, TURN_EVENT)
            if session.get(PermissionEventRow, event_id) is not None:
                raise ConfirmationRejected("CONFIRMATION_TURN_ALREADY_STARTED")
            turn = ConfirmationTurn(
                batch_id=batch_id,
                agent_execution_id=uuid4(),
                actor_id=self.runtime.actor_id,
                expires_at=self.runtime.clock.utc_now()
                + timedelta(seconds=TURN_SECONDS),
            )
            self._append(
                session, batch, TURN_EVENT, event_id, turn=turn.model_dump(mode="json")
            )
            return turn

        return await self.runtime._run(work)

    def _trusted_turn(self, session: Session, turn: ConfirmationTurn) -> None:
        row = session.get(PermissionEventRow, uuid5(turn.batch_id, TURN_EVENT))
        if (
            row is None
            or row.kind != TURN_EVENT
            or ConfirmationTurn.model_validate(row.data.get("turn")) != turn
            or turn.actor_id != self.runtime.actor_id
        ):
            raise ConfirmationRejected("CONFIRMATION_TURN_IDENTITY_INVALID")

    async def fail(self, turn: ConfirmationTurn, reason: str) -> None:
        def work(session: Session) -> None:
            batch = self._batch(session, turn.batch_id)
            self._current(session, batch)
            self._trusted_turn(session, turn)
            failed = uuid5(batch.batch_id, FAILED_EVENT)
            if all(
                session.get(PermissionEventRow, event_id) is None
                for event_id in (failed, uuid5(batch.batch_id, ATTESTED_EVENT))
            ):
                self._append(session, batch, FAILED_EVENT, failed, reason=reason)

        await self.runtime._run(work)

    async def submit(
        self,
        turn: ConfirmationTurn,
        proposals: Sequence[AttestationProposal],
        *,
        observation: ConfirmationObservation | None = None,
    ) -> tuple[ConfirmationAttestation, ...]:
        def work(session: Session) -> tuple[ConfirmationAttestation, ...]:
            batch = self._batch(session, turn.batch_id)
            current = self._current(session, batch)
            self._trusted_turn(session, turn)
            if any(
                proposal.current_ledger_revision != batch.source_ledger_revision
                or proposal.source_ledger_revision != batch.source_ledger_revision
                for proposal in proposals
            ):
                raise ConfirmationRejected("CONFIRMATION_BINDING_INVALID")
            resolved = {
                p.finding_id: p for p in proposals if p.disposition == "RESOLVED"
            }
            committed_revision = batch.source_ledger_revision + bool(resolved)
            attestations = []
            for proposal in sorted(proposals, key=lambda p: p.item_id):
                payload = proposal.model_dump(mode="json")
                payload.update(
                    agent_execution_id=str(turn.agent_execution_id),
                    current_ledger_revision=committed_revision,
                )
                attestations.append(
                    ConfirmationAttestation.model_validate(
                        payload | {"attestation_digest": source_digest(payload)}
                    )
                )
            observation_data = (
                observation.model_dump(mode="json") if observation else None
            )
            event_id = uuid5(batch.batch_id, ATTESTED_EVENT)
            previous = session.get(PermissionEventRow, event_id)
            encoded = [row.model_dump(mode="json") for row in attestations]
            if previous is not None:
                if (
                    previous.data.get("attestations") == encoded
                    and previous.data.get("observation") == observation_data
                    and previous.data.get("resulting_source_digest")
                    == source_version(current)
                ):
                    return tuple(attestations)
                raise ConfirmationRejected("CONFIRMATION_REPLAY_OR_CONFLICT")
            if (
                session.get(PermissionEventRow, uuid5(batch.batch_id, FAILED_EVENT))
                is not None
                or turn.expires_at <= self.runtime.clock.utc_now()
            ):
                raise ConfirmationRejected("CONFIRMATION_TURN_CLOSED")
            if source_version(current) != batch.source_digest:
                raise ConfirmationRejected("CONFIRMATION_SOURCE_CHANGED")
            self._check_attestations(batch, current, proposals, observation)
            if observation is not None:
                if observation.artifact_id != uuid5(
                    turn.agent_execution_id, CONFIRMATION_OBSERVATION_SOURCE
                ):
                    raise ConfirmationRejected(
                        "CONFIRMATION_OBSERVATION_BINDING_INVALID"
                    )
                session.add(
                    ArtifactRow(
                        artifact_id=observation.artifact_id,
                        execution_id=batch.execution_id,
                        artifact_type="OBSERVATION",
                        source=CONFIRMATION_OBSERVATION_SOURCE,
                        producer_id="repair-confirmation",
                        producer_kind="RUNTIME",
                        created_at=self.runtime.clock.utc_now(),
                        content={
                            "batch_id": str(batch.batch_id),
                            "agent_execution_id": str(turn.agent_execution_id),
                            "observation": observation.model_dump(mode="json"),
                        },
                        references=[],
                    )
                )
                session.flush()
            if resolved:
                self._resolve(session, batch, current, resolved, event_id)
            current = self.runtime._repair_source(
                session, batch.task_id, batch.action_node_id, batch.execution_id
            )
            if turn.expires_at <= self.runtime.clock.utc_now():
                raise ConfirmationRejected("CONFIRMATION_TURN_CLOSED")
            self._append(
                session,
                batch,
                ATTESTED_EVENT,
                event_id,
                batch_digest=batch.batch_digest,
                attestations=encoded,
                observation=observation_data,
                resulting_source_digest=source_version(current),
                current_ledger_revision=current.ledger.revision,
            )
            return tuple(attestations)

        return await self.runtime._run(work)

    @staticmethod
    def _check_attestations(
        batch: ConfirmationBatch,
        current: RepairSource,
        proposals: Sequence[AttestationProposal],
        observation: ConfirmationObservation | None,
    ) -> None:
        items = {item.item_id: item for item in batch.items}
        if (
            len(proposals) != len(items)
            or {p.item_id for p in proposals} != items.keys()
        ):
            raise ConfirmationRejected("CONFIRMATION_COVERAGE_INVALID")
        ledger = {finding.item_id: finding for finding in current.ledger.items}
        evidence = {
            row.artifact_id
            for row in current.artifacts
            if row.execution_id == batch.execution_id
            and row.artifact_type in {"EVIDENCE", "OBSERVATION"}
            and row.producer_kind in {"TOOL", "RUNTIME", "EXTERNAL_SYSTEM"}
        } - current.invalid_artifact_ids
        if observation is not None:
            evidence.add(observation.artifact_id)
        for proposal in proposals:
            item = items[proposal.item_id]
            refs = set(proposal.evidence_refs)
            if (
                proposal.batch_id != batch.batch_id
                or proposal.finding_id != item.finding_id
                or proposal.source_ledger_revision != batch.source_ledger_revision
                or proposal.current_ledger_revision != current.ledger.revision
                or proposal.operation_fingerprint != batch.operation_fingerprint
            ):
                raise ConfirmationRejected("CONFIRMATION_BINDING_INVALID")
            if len(refs) != len(proposal.evidence_refs) or refs - evidence:
                raise ConfirmationRejected("CONFIRMATION_EVIDENCE_INVALID")
            if proposal.disposition == "RESOLVED":
                if (
                    proposal.residual_risk is not None
                    or verified_resolution(
                        batch, current, ledger[item.finding_id], proposal.evidence_refs
                    )
                    is None
                ):
                    raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
            elif (
                item.required_disposition == "RESOLVED"
                or proposal.residual_risk is None
                or not refs.intersection(item.related_evidence_refs)
            ):
                raise ConfirmationRejected("CONFIRMATION_RESIDUAL_RISK_INVALID")

    def _resolve(self, session, batch, current, resolved, update_id) -> None:
        """Revise confirmed rows without reopening the completed investigation writer."""
        old = current.ledger
        row = LedgerRepository(session).get(batch.action_node_id)
        updated = []
        changed = []
        for item in old.items:
            if proposal := resolved.get(item.item_id):
                annotation = verified_resolution(
                    batch, current, item, proposal.evidence_refs
                )
                if annotation is None:
                    raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
                changed.append(
                    {
                        "before": item.model_dump(mode="json"),
                        "after": annotation.model_dump(mode="json"),
                    }
                )
                item = annotation
            updated.append(item.model_dump(mode="json"))
        at = self.runtime.clock.utc_now()
        revision = old.revision + 1
        row.revision = revision
        row.items = updated
        row.updated_at = at
        session.add(
            RevisionRow(
                action_node_id=batch.action_node_id,
                revision=revision,
                base_revision=old.revision,
                update_id=update_id,
                execution_id=batch.execution_id,
                modified_by=self.runtime.actor_id,
                request_payload={"confirmation_batch_id": str(batch.batch_id)},
                diff={
                    "added": [],
                    "removed": [],
                    "changed": changed,
                    "order": [str(item.item_id) for item in old.items],
                },
                items=updated,
                artifact_refs=sorted(
                    {str(ref) for p in resolved.values() for ref in p.evidence_refs}
                ),
                created_at=at,
            )
        )
        session.flush()

    async def inspect(self, batch_id: UUID):
        def work(session: Session):
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            batch = self._batch(session, batch_id)
            current = self.runtime._repair_source(
                session, batch.task_id, batch.action_node_id, batch.execution_id
            )
            event = session.get(PermissionEventRow, uuid5(batch_id, ATTESTED_EVENT))
            turn = session.get(PermissionEventRow, uuid5(batch_id, TURN_EVENT))
            if (
                event is None
                or turn is None
                or event.kind != ATTESTED_EVENT
                or turn.kind != TURN_EVENT
            ):
                raise ConfirmationRejected("CONFIRMATION_ATTESTATION_REQUIRED")
            if event.data.get("batch_digest") != batch.batch_digest or event.data.get(
                "resulting_source_digest"
            ) != source_version(current):
                raise ConfirmationRejected("CONFIRMATION_SOURCE_CHANGED")
            raw = event.data.get("attestations")
            if not isinstance(raw, list):
                raise ConfirmationRejected("CONFIRMATION_ATTESTATION_INVALID")
            attestations = tuple(
                ConfirmationAttestation.model_validate(data) for data in raw
            )
            bound_turn = ConfirmationTurn.model_validate(turn.data.get("turn"))
            if (
                event.task_id != batch.task_id
                or turn.task_id != batch.task_id
                or bound_turn.batch_id != batch.batch_id
                or bound_turn.actor_id != self.runtime.actor_id
                or len(attestations) != len(batch.items)
                or {a.item_id: a.finding_id for a in attestations}
                != {i.item_id: i.finding_id for i in batch.items}
                or any(
                    not a.digest_valid()
                    or a.batch_id != batch_id
                    or a.agent_execution_id != bound_turn.agent_execution_id
                    or a.operation_fingerprint != batch.operation_fingerprint
                    or a.source_ledger_revision != batch.source_ledger_revision
                    or a.current_ledger_revision != current.ledger.revision
                    for a in attestations
                )
                or current.ledger.revision != event.data.get("current_ledger_revision")
            ):
                raise ConfirmationRejected("CONFIRMATION_ATTESTATION_INVALID")
            items = {item.item_id: item for item in batch.items}
            if any(
                items[entry.item_id].required_disposition == "RESOLVED"
                and entry.disposition != "RESOLVED"
                for entry in attestations
            ):
                raise ConfirmationRejected("CONFIRMATION_ATTESTATION_INVALID")
            self._inspect_resolutions(
                session, batch, current, attestations, event.event_id
            )
            return batch, current, attestations

        try:
            return await self.runtime._run(work)
        except ValidationError as exc:
            raise ConfirmationRejected("CONFIRMATION_ATTESTATION_INVALID") from exc

    def _inspect_resolutions(
        self,
        session: Session,
        batch: ConfirmationBatch,
        current: RepairSource,
        attestations: Sequence[ConfirmationAttestation],
        update_id: UUID,
    ) -> None:
        resolved = {
            a.finding_id: a for a in attestations if a.disposition == "RESOLVED"
        }
        if not resolved:
            if current.ledger.revision != batch.source_ledger_revision:
                raise ConfirmationRejected("CONFIRMATION_ATTESTATION_INVALID")
            return
        revision = session.scalar(
            select(RevisionRow).where(RevisionRow.update_id == update_id)
        )
        if (
            revision is None
            or revision.action_node_id != batch.action_node_id
            or revision.execution_id != batch.execution_id
            or revision.base_revision != batch.source_ledger_revision
            or revision.revision != current.ledger.revision
            or revision.diff.get("added") != []
            or revision.diff.get("removed") != []
            or revision.modified_by != self.runtime.actor_id
            or revision.request_payload
            != {"confirmation_batch_id": str(batch.batch_id)}
        ):
            raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
        changed = revision.diff.get("changed")
        if not isinstance(changed, list) or len(changed) != len(resolved):
            raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
        items = {item.item_id: item for item in current.ledger.items}
        remaining = resolved.copy()
        batch_items = {item.finding_id: item for item in batch.items}
        for row in changed:
            if not isinstance(row, dict):
                raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
            before = LedgerItem.model_validate(row.get("before"))
            entry = remaining.pop(before.item_id, None)
            origin = batch_items.get(before.item_id)
            if (
                entry is None
                or origin is None
                or origin.original_status != before.status
                or set(origin.related_evidence_refs) != set(before.artifact_refs)
                or entry.residual_risk is not None
                or (
                    after := verified_resolution(
                        batch, current, before, entry.evidence_refs
                    )
                )
                is None
                or after != items.get(before.item_id)
                or after.model_dump(mode="json") != row.get("after")
            ):
                raise ConfirmationRejected("CONFIRMATION_RESOLUTION_PROOF_REQUIRED")
