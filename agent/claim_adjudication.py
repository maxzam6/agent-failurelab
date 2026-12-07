"""Deterministic Claim decisions over verified, model-visible Broker evidence."""

from dataclasses import dataclass
from functools import cache
from json import dumps, loads
from re import search
from uuid import UUID

from pydantic import JsonValue

from runtime.read_receipt import ReadReceipt, source_digest, verified_projection
from runtime.repair_claims import (
    CLAIM_RECEIPT_PURPOSE,
    ClaimCitation,
    ClaimVerdict,
    RepairClaim,
    UsedCitation,
    Verdict,
)
from runtime.result_store import RepairSource
from sandbox.broker_provenance import ParserComparison, SchemaVerification


@dataclass(frozen=True)
class ClaimMaterial:
    claims: list[RepairClaim]
    analyses: dict[UUID, SchemaVerification | ParserComparison]
    # Only report-, Finding- and Ledger-linked proofs are eligible to support a Claim.
    linked_refs: set[UUID]
    action_findings: set[UUID]


def _pointer(document: JsonValue, pointer: str) -> JsonValue:
    if search(r"~(?![01])", pointer):
        raise KeyError(pointer)
    value = document
    for part in pointer[1:].split("/"):
        key = part.replace("~1", "/").replace("~0", "~")
        if isinstance(value, dict):
            value = value[key]
        elif (
            isinstance(value, list)
            and key.isascii()
            and key.isdecimal()
            and (key == "0" or not key.startswith("0"))
            and len(key) < 10
        ):
            value = value[int(key)]
        else:
            raise KeyError(pointer)
    return value


def adjudicate_claims(
    source: RepairSource,
    material: ClaimMaterial,
    citations: list[ClaimCitation],
    *,
    task_id: UUID,
    execution_id: UUID,
) -> list[ClaimVerdict]:
    artifacts = {artifact.artifact_id: artifact for artifact in source.artifacts}
    receipts = {event.event_id: event for event in source.claim_receipts}
    items = {item.item_id: set(item.artifact_refs) for item in source.ledger.items}

    @cache
    def receipt_document(
        receipt_id: UUID, artifact_id: UUID
    ) -> tuple[ReadReceipt, JsonValue] | None:
        event, artifact = receipts.get(receipt_id), artifacts.get(artifact_id)
        if (
            event is None
            or artifact is None
            or event.data.get("purpose") != CLAIM_RECEIPT_PURPOSE
        ):
            return None
        try:
            receipt = ReadReceipt.model_validate_json(dumps(event.data.get("receipt")))
            if (
                receipt.receipt_id != event.event_id
                or receipt.task_id != task_id
                or receipt.request_id != source.action.action_node_id
                or receipt.challenge_id != execution_id
                or receipt.artifact_id != artifact_id
                or receipt.created_at != event.occurred_at
                or receipt.principal.role != "INVESTIGATION_AGENT"
                or receipt.principal.model_dump(mode="json") != event.data.get("actor")
                or receipt.truncated
            ):
                return None
            projection = verified_projection(receipt, artifact.source, artifact.content)
            if projection is None:
                return None
            if projection.scope.kind == "FULL_DOCUMENT":
                return receipt, projection.document
            excerpt = projection.document.get("excerpt")
            return (receipt, loads(excerpt)) if isinstance(excerpt, str) else None
        except (ValueError, TypeError, KeyError, IndexError):
            return None

    @cache
    def digest(ref: UUID) -> str:
        return source_digest(artifacts[ref].content)

    def evaluate(claim: RepairClaim) -> ClaimVerdict:
        used: list[UsedCitation] = []
        facts: dict[UUID, dict[str, JsonValue]] = {}
        relevant = [
            citation for citation in citations if citation.claim_id == claim.claim_id
        ]
        rejected = False
        for citation in relevant:
            ref = citation.artifact_id
            proof = material.analyses.get(ref)
            read = (
                receipt_document(citation.receipt_id, ref)
                if (
                    proof is not None
                    and ref in items.get(claim.finding_id, ())
                    and ref in material.linked_refs
                )
                else None
            )
            if (
                read is None
                or proof is None
                or proof.identity.environment_id not in read[0].principal.environments
            ):
                rejected = True
                continue
            receipt, document = read
            try:
                value = _pointer(document, citation.pointer)
            except (KeyError, IndexError):
                rejected = True
                continue
            used.append(
                UsedCitation(
                    citation=citation,
                    artifact_digest=receipt.source_digest,
                    provenance_artifact_id=proof.source_artifact_id,
                    provenance_digest=digest(proof.source_artifact_id),
                    record_digest=proof.payload_sha256,
                    evidence_version=proof.source_version,
                    receipt_projection_version=receipt.projection_version,
                )
            )
            facts.setdefault(ref, {})[citation.pointer] = value
        verdict, reason = _verdict(claim, facts, material.analyses, rejected)
        return ClaimVerdict(
            claim=claim,
            claim_version=claim.version,
            verdict=verdict,
            reason=reason,
            used=used,
        )

    return [evaluate(claim) for claim in material.claims]


def _verdict(
    claim: RepairClaim,
    facts: dict[UUID, dict[str, JsonValue]],
    analyses: dict[UUID, SchemaVerification | ParserComparison],
    rejected: bool,
) -> tuple[Verdict, str]:
    positions: set[bool] = set()
    for ref, fields in facts.items():
        proof = analyses[ref]
        if (
            isinstance(proof, SchemaVerification)
            and fields.get("/schema_valid") is proof.schema_valid
        ):
            if claim.predicate == "BROKER_SCHEMA_VALID":
                positions.add(proof.schema_valid)
            elif claim.predicate == "V2_SOLE_ROOT_CAUSE" and not proof.schema_valid:
                positions.add(False)
        if isinstance(proof, ParserComparison):
            if (
                claim.predicate == "V2_SOLE_ROOT_CAUSE"
                and fields.get("/v1_parses") is proof.v1_parses
                and not proof.v1_parses
            ):
                positions.add(False)
            if claim.predicate == "V1_ACCEPTS_V2_REJECTS" and (
                fields.get("/v1_parses") is proof.v1_parses
                and fields.get("/v2_parses") is proof.v2_parses
            ):
                positions.add(proof.v1_parses and not proof.v2_parses)
    if positions == {True, False}:
        return "INSUFFICIENT", "CONFLICTING_VERIFIED_EVIDENCE"
    if False in positions:
        return "CONTRADICTED", "VERIFIED_FRAGMENT_REFUTES_PREDICATE"
    if rejected or not facts:
        return "UNRESOLVED", "RECEIPT_REFERENCE_OR_SCOPE_UNVERIFIED"
    if True in positions:
        for proof in analyses.values():
            if (
                claim.predicate == "BROKER_SCHEMA_VALID"
                and isinstance(proof, SchemaVerification)
                and not proof.schema_valid
                or claim.predicate == "V1_ACCEPTS_V2_REJECTS"
                and isinstance(proof, ParserComparison)
                and (not proof.v1_parses or proof.v2_parses)
            ):
                return "INSUFFICIENT", "COUNTEREVIDENCE_REQUIRES_REVIEW"
        return "SUPPORTED", "VERIFIED_FRAGMENTS_SATISFY_PREDICATE"
    return "INSUFFICIENT", "VERIFIED_FRAGMENTS_DO_NOT_ESTABLISH_PREDICATE"
