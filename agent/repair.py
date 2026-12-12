"""Deterministic repair preparation with optional confirmation audit publication."""

from collections.abc import Iterable
from json import dumps
from typing import Annotated, Literal
from uuid import UUID, uuid5

from pydantic import Field, JsonValue, StrictBool, ValidationError
from sqlalchemy.exc import NoResultFound

from agent.canary_evidence import (
    CanaryEvidenceError,
    declared_canary_risks,
    validate_canary_handoff,
)
from agent.claim_adjudication import ClaimMaterial, adjudicate_claims
from agent.decisions import Proposal, RepairHandoff, RepairPrecondition, ScopeExpansion
from gateway.sandbox_tools import SANDBOX_PRODUCER
from runtime.authority import (
    AuthorityDecision,
    OperationAuthority,
    OperationProposal,
    Risk,
)
from runtime.confirmation_store import ConfirmationRejected, ConfirmationStore
from runtime.preflight_capture import PreflightCapture
from runtime.repair_claims import (
    REQUIRED_PREDICATES,
    ClaimAdjudication,
    ClaimCitation,
    ClaimVerdict,
)
from runtime.repair_confirmation import (
    CONFIRMATION_OBSERVATION_SOURCE,
    ConfirmationBatch,
    ConfirmationItem,
)
from runtime.result_store import Artifact, RepairSource
from runtime.result_store import ReferenceError as RuntimeReferenceError
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK, is_canary_autonomous_decision
from sandbox.broker_provenance import (
    BROKER_ANALYSES,
    BROKER_RECORD_TOOL,
    BrokerRecord,
    BrokerSourceIdentity,
    ParserComparison,
    SchemaVerification,
    analyze_broker_record,
    read_analysis,
    read_broker_record,
)
from sandbox.events import OFFSET
from sandbox.scenario import BROKER, TOPIC

ROLLBACK_PREPARE_CONTRACT = ("sandbox.consumer-rollback", "1", ROLLBACK)


def assess_repair(
    plan: RepairHandoff,
    *,
    findings: dict[str, set[str]],
    observations: set[str],
    report_refs: set[str],
    action_evidence: set[str] | None = None,
) -> dict[str, JsonValue]:
    evidence = {str(ref) for ref in plan.evidence_refs}
    finding_ids = {str(ref) for ref in plan.finding_refs}
    if not finding_ids:
        finding_ids = {fid for fid, refs in findings.items() if refs & evidence}
    linked = set().union(*(findings.get(fid, set()) for fid in finding_ids))
    checks = []
    if not plan.action_type or not plan.target:
        checks.append("ACTION_OR_TARGET_UNSPECIFIED")
    if not finding_ids or not finding_ids <= findings.keys():
        checks.append("FINDING_LINK_MISSING")
    admissible = observations if action_evidence is None else action_evidence
    if not evidence or not evidence <= admissible & linked & report_refs:
        checks.append("OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT")
    if not plan.preconditions or any(
        check.state != "MET"
        or not check.evidence_refs
        or not {str(ref) for ref in check.evidence_refs} <= evidence
        for check in plan.preconditions
    ):
        checks.append("PRECONDITIONS_NOT_EVIDENCED")
    if not plan.expected_effects or not plan.verification_plan:
        checks.append("MISSING_EFFECTS_OR_VERIFICATION")
    if plan.risk == "UNKNOWN" or plan.approval_required is None:
        checks.append("RISK_OR_APPROVAL_UNSPECIFIED")
    if plan.unresolved_risks:
        checks.append("UNRESOLVED_SAFETY_RISKS")
    readiness = plan.readiness
    if any(check.state == "BLOCKED" for check in plan.preconditions):
        readiness = "BLOCKED"
    elif readiness in {"READY", "HUMAN_APPROVAL_REQUIRED"}:
        if checks:
            readiness = "NOT_READY"
        elif plan.approval_required or plan.risk == "HIGH_OR_IRREVERSIBLE":
            readiness = "HUMAN_APPROVAL_REQUIRED"
        elif readiness == "HUMAN_APPROVAL_REQUIRED":
            readiness = "NOT_READY"
            checks.append("APPROVAL_REQUIREMENT_INCONSISTENT")
    if readiness != plan.readiness:
        checks.append("DECLARED_READINESS_NOT_CONFIRMED")
    return {
        "declared_readiness": plan.readiness,
        "readiness": readiness,
        "checks": checks,
        "finding_refs": [*sorted(finding_ids)],
        "proposal": plan.model_dump(mode="json"),
        "execution_state": "NOT_APPLICABLE",
        "recovery_status": "NOT_APPLICABLE",
    }


class RepairPrepareRequest(Proposal):
    task_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    ledger_revision: Annotated[int, Field(ge=0, strict=True)]
    report_artifact_id: UUID
    candidate: OperationProposal


class PrepareBlocker(Proposal):
    code: str
    classification: Literal["HARD_BLOCK", "CONFIRMATION_REQUIRED"] = "HARD_BLOCK"
    artifact_refs: list[UUID] = Field(default_factory=list)
    finding_refs: list[UUID] = Field(default_factory=list)


class RepairPreparation(Proposal):
    schema_version: Literal["repair-prepare-v1"] = "repair-prepare-v1"
    request: RepairPrepareRequest
    authority: AuthorityDecision
    actual_risk: Risk
    human_approval_required: bool
    finding_refs: list[UUID] = Field(default_factory=list)
    required_artifact_ids: list[UUID] = Field(default_factory=list)
    verified_evidence_refs: list[UUID] = Field(default_factory=list)
    counterevidence_refs: list[UUID] = Field(default_factory=list)
    blockers: list[PrepareBlocker] = Field(default_factory=list)
    preconditions: list[RepairPrecondition] = Field(default_factory=list)
    claim_adjudication_id: UUID | None = None
    claim_verdicts: list[ClaimVerdict] = Field(default_factory=list)
    confirmation_batch: ConfirmationBatch | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    preparation_result: Literal["PREPARED", "BLOCKED", "CONFIRMATION_REQUIRED"] = (
        "BLOCKED"
    )
    next_required_action: Literal[
        "REASSESS_SOURCE",
        "REVIEW_CANDIDATE",
        "INVESTIGATE_EVIDENCE",
        "INVESTIGATE_CONFIRMATION",
        "REQUEST_HUMAN_APPROVAL",
        "REQUEST_TECHNICAL_CONFIRMATION",
        "REQUEST_AUTHORIZATION",
    ] = "INVESTIGATE_EVIDENCE"
    execution_authorization: Literal["NOT_GRANTED"] = "NOT_GRANTED"


class _RecordIdentity(Proposal):
    topic: str
    partition: Annotated[int, Field(ge=0, strict=True)]
    offset: Annotated[int, Field(ge=0, strict=True)]
    sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class _RollbackObservation(Proposal):
    """Structured proof in an existing trusted Artifact, scoped to one operation."""

    schema_version: Literal["repair-rollback-evidence-v1"]
    environment_id: str
    operation_fingerprint: str
    record: _RecordIdentity


class BrokerSchemaEvidence(_RollbackObservation):
    kind: Literal["BROKER_SCHEMA"]
    schema_valid: StrictBool


class _ParserResults(Proposal):
    v1: StrictBool
    v2: StrictBool


class DecoderComparisonEvidence(_RollbackObservation):
    kind: Literal["DECODER_COMPARISON"]
    same_input_parser_results: _ParserResults


async def _evaluate_repair(
    store: PostgresRuntime,
    authority: OperationAuthority,
    request: RepairPrepareRequest,
    *,
    trusted_sources: frozenset[tuple[str, str]],
) -> tuple[RepairPreparation, RepairSource | None, ClaimMaterial | None]:
    request = request.model_copy(deep=True)
    decision = authority.assess(request.candidate)
    result = RepairPreparation(
        request=request,
        authority=decision,
        actual_risk=decision.risk,
        human_approval_required=decision.required_authorization == "HUMAN_APPROVAL",
    )
    contract = decision.effect_contract
    if (
        contract is None
        or decision.access != "WRITE"
        or decision.contract_status != "MATCHED"
        or decision.disposition == "DENIED"
        or not decision.payload_hash
        or decision.normalized_parameters is None
        or decision.target != contract.target
        or decision.operation != contract.operation
    ):
        result.blockers.append(PrepareBlocker(code="TRUSTED_ACTION_CONTRACT_REQUIRED"))
        result.next_required_action = "REVIEW_CANDIDATE"
        return result, None, None
    if (
        contract.contract_id,
        contract.version,
        contract.operation,
    ) != ROLLBACK_PREPARE_CONTRACT and not is_canary_autonomous_decision(decision):
        result.blockers.append(PrepareBlocker(code="PREPARE_POLICY_UNAVAILABLE"))
        result.next_required_action = "REVIEW_CANDIDATE"
        return result, None, None

    scope = {
        "task_id": request.task_id,
        "action_node_id": request.action_node_id,
        "execution_id": request.investigation_execution_id,
    }
    try:
        source = await store.read_repair_source(**scope)
    except (NoResultFound, PermissionError, RuntimeReferenceError):
        result.blockers.append(PrepareBlocker(code="INVESTIGATION_SOURCE_UNAVAILABLE"))
        result.next_required_action = "REASSESS_SOURCE"
        return result, None, None
    if not _check_prepare_source(source, result):
        result.next_required_action = "REASSESS_SOURCE"
        return result, None, None

    return result, source, _prepare_from_report(source, result, trusted_sources)


def _claim_assessment(
    result: RepairPreparation,
    source: RepairSource,
    material: ClaimMaterial,
    citations: list[ClaimCitation],
) -> ClaimAdjudication:
    request = result.request
    fingerprint = result.authority.payload_hash
    assert fingerprint is not None
    return ClaimAdjudication(
        report_artifact_id=request.report_artifact_id,
        investigation_execution_id=request.investigation_execution_id,
        operation_fingerprint=fingerprint,
        ledger_revision=request.ledger_revision,
        results=adjudicate_claims(
            source,
            material,
            citations,
            task_id=request.task_id,
            execution_id=request.investigation_execution_id,
        ),
    )


async def adjudicate_repair_claims(
    store: PostgresRuntime,
    authority: OperationAuthority,
    request: RepairPrepareRequest,
    *,
    citations: list[ClaimCitation],
    trusted_sources: frozenset[tuple[str, str]],
) -> tuple[UUID, ClaimAdjudication]:
    """Evaluate untrusted citations and publish a version-bound, append-only verdict."""
    result, source, material = await _evaluate_repair(
        store,
        authority,
        request,
        trusted_sources=trusted_sources,
    )
    if source is None or material is None or not material.claims:
        raise RuntimeReferenceError("Current structured Repair Claims required")
    if len(citations) > 96 or not {item.claim_id for item in citations} <= {
        claim.claim_id for claim in material.claims
    }:
        raise ValueError("Invalid Claim citation batch")
    canonical = sorted(
        set(citations),
        key=lambda item: (
            item.claim_id,
            item.artifact_id,
            item.receipt_id,
            item.pointer,
        ),
    )
    assessment = _claim_assessment(result, source, material, canonical)
    event_id = await store._record_claim_adjudication(
        task_id=result.request.task_id,
        action_node_id=result.request.action_node_id,
        adjudication=assessment,
        expected_source=source,
    )
    return event_id, assessment


def _apply_claim_gate(
    result: RepairPreparation,
    source: RepairSource,
    material: ClaimMaterial,
) -> None:
    current = None
    current_id = None
    for event in reversed(source.claim_adjudications):
        data = event.data.get("adjudication")
        if not isinstance(data, dict) or (
            data.get("report_artifact_id") != str(result.request.report_artifact_id)
            or data.get("ledger_revision") != result.request.ledger_revision
            or data.get("investigation_execution_id")
            != str(result.request.investigation_execution_id)
            or data.get("operation_fingerprint") != result.authority.payload_hash
        ):
            continue
        try:
            current = ClaimAdjudication.model_validate(data)
        except ValidationError:
            break
        current_id = event.event_id
        break
    used = (
        [evidence.citation for verdict in current.results for evidence in verdict.used]
        if current
        else []
    )
    replay = _claim_assessment(result, source, material, used)
    recorded = (
        {entry.claim.claim_id: entry for entry in current.results} if current else {}
    )
    for entry in replay.results:
        prior = recorded.get(entry.claim.claim_id)
        if entry != prior:
            entry = entry.model_copy(
                update={
                    "verdict": "UNRESOLVED",
                    "reason": "NO_CURRENT_VERIFIED_ADJUDICATION",
                    "used": [],
                }
            )
        result.claim_verdicts.append(entry)
    if current is not None and replay == current:
        result.claim_adjudication_id = current_id
    for predicate in REQUIRED_PREDICATES:
        matching = [
            entry
            for entry in result.claim_verdicts
            if entry.claim.predicate == predicate
            and entry.claim.finding_id in material.action_findings
        ]
        if not any(entry.claim.finding_id in result.finding_refs for entry in matching):
            result.blockers.append(
                PrepareBlocker(code=f"REQUIRED_CLAIM_MISSING:{predicate}")
            )
        for entry in matching:
            if entry.verdict != "SUPPORTED":
                result.blockers.append(
                    PrepareBlocker(
                        code=f"REQUIRED_CLAIM_{entry.verdict}",
                        artifact_refs=sorted(
                            {proof.citation.artifact_id for proof in entry.used}
                        ),
                        finding_refs=[entry.claim.finding_id],
                    )
                )


async def prepare_repair(
    store: PostgresRuntime,
    authority: OperationAuthority,
    request: RepairPrepareRequest,
    *,
    trusted_sources: frozenset[tuple[str, str]],
    publish_confirmation: bool = True,
) -> RepairPreparation:
    """Assess through read-only snapshots, optionally publishing an eligible Batch.

    BLOCKED never writes an audit event. With publish_confirmation=False, even
    the eligible Confirmation path uses only read-only SQL.
    """
    result, source, material = await _evaluate_repair(
        store,
        authority,
        request,
        trusted_sources=trusted_sources,
    )
    if source is None:
        return result
    if material is not None:
        _apply_claim_gate(result, source, material)
    request = result.request
    scope = {
        "task_id": request.task_id,
        "action_node_id": request.action_node_id,
        "execution_id": request.investigation_execution_id,
    }

    # Reopen a read-only snapshot after evaluation. No successful result is
    # returned against a Ledger or evidence view that changed during Prepare.
    try:
        current = await store.read_repair_source(**scope)
    except (NoResultFound, PermissionError, RuntimeReferenceError):
        current = None
    if current != source:
        result.blockers.append(
            PrepareBlocker(
                code=(
                    "LEDGER_REVISION_CHANGED"
                    if current is not None
                    and current.ledger.revision != source.ledger.revision
                    else "INVESTIGATION_SOURCE_CHANGED"
                )
            )
        )
        result.verified_evidence_refs = []
        result.preconditions = []
        result.claim_adjudication_id = None
        result.claim_verdicts = []
        result.next_required_action = "REASSESS_SOURCE"
    elif (
        (material is not None or is_canary_autonomous_decision(result.authority))
        and result.blockers
        and all(b.classification == "CONFIRMATION_REQUIRED" for b in result.blockers)
    ):
        result.preparation_result = "CONFIRMATION_REQUIRED"
        result.next_required_action = "INVESTIGATE_CONFIRMATION"
        if publish_confirmation:
            return await _publish_confirmation(store, result, source, material)
    elif not result.blockers:
        result.preparation_result = "PREPARED"
        if result.human_approval_required:
            result.next_required_action = "REQUEST_HUMAN_APPROVAL"
        elif result.authority.required_authorization == "TECHNICAL_CONFIRMATION":
            result.next_required_action = "REQUEST_TECHNICAL_CONFIRMATION"
        else:
            result.next_required_action = "REQUEST_AUTHORIZATION"
    return result


async def _publish_confirmation(
    store: PostgresRuntime,
    result: RepairPreparation,
    source: RepairSource,
    material: ClaimMaterial | None,
) -> RepairPreparation:
    request = result.request
    pending = {
        finding
        for b in result.blockers
        if b.classification == "CONFIRMATION_REQUIRED"
        for finding in b.finding_refs
    }
    if not pending:
        return result
    fingerprint = result.authority.payload_hash
    assert fingerprint is not None
    hard_claim_findings = {
        claim.finding_id
        for claim in (material.claims if material is not None else ())
        if claim.predicate in REQUIRED_PREDICATES
    }
    items = [
        ConfirmationItem(
            item_id=uuid5(request.report_artifact_id, f"{fingerprint}:{item.item_id}"),
            finding_id=item.item_id,
            original_status=item.status,
            related_evidence_refs=tuple(sorted(set(item.artifact_refs))),
            required_disposition="RESOLVED"
            if item.item_id in hard_claim_findings
            else "RESOLVED_OR_ACKNOWLEDGED_RESIDUAL_RISK",
        )
        for item in source.ledger.items
        if item.item_id in pending
    ]
    try:
        result.confirmation_batch = await ConfirmationStore(store).publish(
            task_id=request.task_id,
            action_node_id=request.action_node_id,
            execution_id=request.investigation_execution_id,
            report_id=request.report_artifact_id,
            fingerprint=fingerprint,
            source=source,
            items=items,
        )
    except ConfirmationRejected as exc:
        result.blockers.append(PrepareBlocker(code=str(exc)))
        result.preparation_result = "BLOCKED"
        result.next_required_action = "REASSESS_SOURCE"
    return result


def preview_repair_evidence(
    source: RepairSource,
    request: RepairPrepareRequest,
    decision: AuthorityDecision,
    *,
    trusted_sources: frozenset[tuple[str, str]],
) -> RepairPreparation:
    """Read current evidence and Claim verdicts for planning without preparing an action."""
    result = RepairPreparation(
        request=request,
        authority=decision,
        actual_risk=decision.risk,
        human_approval_required=decision.required_authorization == "HUMAN_APPROVAL",
    )
    if decision.contract_status == "MATCHED" and _check_prepare_source(source, result):
        material = _prepare_from_report(source, result, trusted_sources)
        if material is not None:
            _apply_claim_gate(result, source, material)
    return result


def _check_prepare_source(source: RepairSource, result: RepairPreparation) -> bool:
    request, execution = result.request, source.execution
    if source.ledger.revision != request.ledger_revision:
        result.blockers.append(PrepareBlocker(code="LEDGER_REVISION_CHANGED"))
    if (
        source.action.action_type not in {"DIAGNOSE", "INVESTIGATE"}
        or execution is None
        or execution.execution_id != source.action.latest_execution_id
        or execution.completed_at is None
        or execution.execution_status != "SUCCEEDED"
        or execution.end_reason != "COMPLETED"
        or str(request.report_artifact_id) not in execution.output_refs
    ):
        result.blockers.append(
            PrepareBlocker(code="COMPLETED_INVESTIGATION_REPORT_REQUIRED")
        )
    return not result.blockers


def _prepare_from_report(
    source: RepairSource,
    result: RepairPreparation,
    trusted_sources: frozenset[tuple[str, str]],
) -> ClaimMaterial | None:
    request = result.request
    by_id = {artifact.artifact_id: artifact for artifact in source.artifacts}
    report = by_id.get(request.report_artifact_id)
    if (
        report is None
        or report.execution_id != request.investigation_execution_id
        or report.artifact_id in source.invalid_artifact_ids
        or report.artifact_type != "CONCLUSION"
        or report.producer_kind != "AGENT"
        or not isinstance(report.content, dict)
        or report.content.get("scope") != "READ_ONLY_DIAGNOSIS"
        or type(report.content.get("ledger_revision")) is not int
        or report.content["ledger_revision"] != request.ledger_revision
    ):
        result.blockers.append(
            PrepareBlocker(code="CURRENT_INVESTIGATION_REPORT_REQUIRED")
        )
        result.next_required_action = "REASSESS_SOURCE"
        return
    readiness = report.content.get("repair_readiness")
    try:
        handoff = RepairHandoff.model_validate_json(
            dumps(readiness.get("proposal") if isinstance(readiness, dict) else None)
        )
    except ValidationError:
        result.blockers.append(
            PrepareBlocker(code="STRUCTURED_REPAIR_HANDOFF_REQUIRED")
        )
        return

    def trusted(artifact: Artifact) -> bool:
        # Supplemental diagnostic reads are scoped to confirmation and never
        # become decisive action evidence or substitutes for the report's receipts.
        if artifact.source == CONFIRMATION_OBSERVATION_SOURCE:
            return False
        provenance_source = (SANDBOX_PRODUCER, BROKER_RECORD_TOOL)
        if artifact.source in BROKER_ANALYSES | {BROKER_RECORD_TOOL}:
            producer_allowed = (
                artifact.producer_id == SANDBOX_PRODUCER
                and artifact.producer_kind == "TOOL"
                and provenance_source in trusted_sources
            )
        else:
            producer_allowed = (
                artifact.producer_id,
                artifact.source,
            ) in trusted_sources
        return (
            artifact.execution_id == request.investigation_execution_id
            and artifact.artifact_id not in source.invalid_artifact_ids
            and artifact.artifact_type in {"OBSERVATION", "EVIDENCE"}
            and artifact.producer_kind in {"TOOL", "RUNTIME", "EXTERNAL_SYSTEM"}
            and producer_allowed
        )

    if (
        handoff.action_type != request.candidate.operation
        or handoff.target != request.candidate.target.resource_id
    ):
        result.blockers.append(PrepareBlocker(code="HANDOFF_CANDIDATE_MISMATCH"))
        result.next_required_action = "REVIEW_CANDIDATE"
        return

    result.finding_refs = sorted(set(handoff.finding_refs))
    required = set(handoff.evidence_refs)
    result.required_artifact_ids = sorted(required)
    items = {item.item_id: item for item in source.ledger.items}
    if len({claim.claim_id for claim in handoff.claims}) != len(handoff.claims) or any(
        claim.finding_id not in items for claim in handoff.claims
    ):
        result.blockers.append(PrepareBlocker(code="INVALID_REPAIR_CLAIM_DECLARATION"))
        return None
    linked: set[UUID] = set()
    for ref in result.finding_refs:
        item = items.get(ref)
        if (
            item is None
            or not item.finding.strip()
            or not required.intersection(item.artifact_refs)
        ):
            result.blockers.append(
                PrepareBlocker(
                    code="FINDING_EVIDENCE_LINK_REQUIRED", finding_refs=[ref]
                )
            )
            continue
        linked.update(item.artifact_refs)
    if not result.finding_refs or not required:
        result.blockers.append(
            PrepareBlocker(code="EXPLICIT_FINDINGS_AND_EVIDENCE_REQUIRED")
        )
    broken = required - (linked & set(report.references))
    if broken:
        result.blockers.append(
            PrepareBlocker(
                code="REPORT_FINDING_ARTIFACT_MISMATCH", artifact_refs=sorted(broken)
            )
        )
    for ref in sorted(linked | required):
        if ref in source.invalid_artifact_ids:
            code = "EVIDENCE_REVOKED_OR_SUPERSEDED"
        elif (
            ref not in by_id
            or by_id[ref].execution_id != request.investigation_execution_id
        ):
            code = "EVIDENCE_NOT_FOUND_IN_INVESTIGATION"
        elif ref in required and not trusted(by_id[ref]):
            code = "EVIDENCE_SOURCE_UNTRUSTED"
        else:
            if ref in required - broken:
                result.verified_evidence_refs.append(ref)
            continue
        result.blockers.append(PrepareBlocker(code=code, artifact_refs=[ref]))

    canary = is_canary_autonomous_decision(result.authority)
    available = [artifact for artifact in source.artifacts if trusted(artifact)]
    analyses: dict[UUID, SchemaVerification | ParserComparison] = {}
    if canary:
        _check_canary_preconditions(result, handoff, source, report)
    else:
        analyses = _check_rollback_preconditions(
            result,
            (by_id[ref] for ref in result.verified_evidence_refs),
            available,
        )
    scope_rows = by_id
    scope_observations = available
    if canary:
        scope_rows = {
            ref: row
            for ref, row in by_id.items()
            if row.execution_id == request.investigation_execution_id
            and ref not in source.invalid_artifact_ids
        }
        # Scope expansion is a relevance signal. It grants no trust to the
        # Broker observation as evidence for the Canary action itself.
        scope_observations = [
            row
            for row in scope_rows.values()
            if row.artifact_type == "OBSERVATION"
            and row.producer_kind == "TOOL"
            and row.producer_id == SANDBOX_PRODUCER
        ]
    action_findings = set(result.finding_refs) | _broker_scope_findings(
        scope_observations, scope_rows
    )
    decisive = {ref for check in result.preconditions for ref in check.evidence_refs}
    if canary:
        decisive.update(result.verified_evidence_refs)
    for item in source.ledger.items:
        status = item.status.partition(":")[0].strip().upper()
        selected = item.item_id in result.finding_refs
        relevant = item.item_id in action_findings or bool(
            decisive.intersection(item.artifact_refs)
        )
        if relevant:
            action_findings.add(item.item_id)
            if canary:
                invalid = {
                    ref
                    for ref in item.artifact_refs
                    if ref in source.invalid_artifact_ids
                    or ref not in by_id
                    or by_id[ref].execution_id != request.investigation_execution_id
                }
                if invalid:
                    result.blockers.append(
                        PrepareBlocker(
                            code="ACTION_FINDING_EVIDENCE_INVALID",
                            artifact_refs=sorted(invalid),
                            finding_refs=[item.item_id],
                        )
                    )
        unresolved = status in {"GAP", "OPEN", "PENDING", "UNRESOLVED", "PARTIAL"}
        if selected and not unresolved and status not in {"RESOLVED", "HYPOTHESIS"}:
            result.blockers.append(
                PrepareBlocker(
                    code="ACTION_FINDING_STATUS_INVALID", finding_refs=[item.item_id]
                )
            )
        elif (selected and status != "RESOLVED") or (unresolved and relevant):
            # Relevance includes shared evidence, but the deterministic contract
            # and Claim gates determine whether an operation is hard-blocked.
            result.blockers.append(
                PrepareBlocker(
                    code="ACTION_FINDING_UNRESOLVED",
                    classification="CONFIRMATION_REQUIRED",
                    finding_refs=[item.item_id],
                )
            )
    if canary:
        return None
    return ClaimMaterial(
        handoff.claims, analyses, set(result.verified_evidence_refs), action_findings
    )


def _check_canary_preconditions(
    result: RepairPreparation,
    handoff: RepairHandoff,
    source: RepairSource,
    report: Artifact,
) -> None:
    request = result.request
    try:
        bound = OperationProposal.model_validate(
            source.action.required_state.get("repair_candidate")
        )
    except ValidationError:
        result.blockers.append(PrepareBlocker(code="CANARY_CANDIDATE_UNAVAILABLE"))
        return
    if (bound.target, bound.operation, bound.parameters) != (
        request.candidate.target,
        request.candidate.operation,
        request.candidate.parameters,
    ):
        result.blockers.append(PrepareBlocker(code="HANDOFF_CANDIDATE_MISMATCH"))
        return
    if declared_canary_risks(
        source.artifacts, report.producer_id, request.investigation_execution_id
    ):
        result.blockers.append(PrepareBlocker(code="CANARY_UNRESOLVED_RISKS"))
        return
    readiness = (
        report.content.get("repair_readiness")
        if isinstance(report.content, dict)
        else None
    )
    if not isinstance(readiness, dict) or readiness.get("readiness") != "READY":
        result.blockers.append(PrepareBlocker(code="CANARY_REPORT_NOT_READY"))
        return
    try:
        ref = validate_canary_handoff(
            handoff,
            request.candidate,
            source.ledger,
            (
                row
                for row in source.artifacts
                if row.artifact_id not in source.invalid_artifact_ids
            ),
            report.references,
            task_id=request.task_id,
            execution_id=request.investigation_execution_id,
        )
    except CanaryEvidenceError as exc:
        result.blockers.append(PrepareBlocker(code=str(exc)))
        return
    checked = assess_repair(
        handoff,
        findings={
            str(item.item_id): {str(evidence) for evidence in item.artifact_refs}
            for item in source.ledger.items
            if item.finding.strip()
        },
        observations=set(),
        report_refs={str(evidence) for evidence in report.references},
        action_evidence={str(ref)},
    )
    if checked["readiness"] != "READY":
        result.blockers.append(PrepareBlocker(code="CANARY_REPORT_NOT_READY"))
        return
    if not result.blockers:
        result.preconditions.append(
            RepairPrecondition(
                check="CANARY_PREFLIGHT_CAPTURE_REQUIRED",
                state="MET",
                evidence_refs=[ref],
            )
        )


def _broker_scope_findings(
    observations: list[Artifact], by_id: dict[UUID, Artifact]
) -> set[UUID]:
    """An existing, persisted Scope Expansion can establish Finding relevance."""
    result: set[UUID] = set()
    for observation in observations:
        if (
            observation.source != "query_service_logs"
            or not isinstance(observation.content, dict)
            or observation.content.get("service_id") != BROKER
        ):
            continue
        for ref in observation.references:
            invocation = by_id.get(ref)
            if (
                invocation is None
                or invocation.artifact_type != "TOOL_INVOCATION"
                or invocation.source != observation.source
                or not isinstance(invocation.content, dict)
                or "scope_expansion" not in invocation.content
            ):
                continue
            try:
                expansion = ScopeExpansion.model_validate_json(
                    dumps(invocation.content["scope_expansion"])
                )
            except ValidationError:
                continue
            result.add(expansion.item_id)
    return result


def _captured_offset(artifact: Artifact, result: RepairPreparation) -> int | None:
    if (
        not isinstance(artifact.content, dict)
        or "preflight_capture" not in artifact.content
    ):
        return None
    try:
        capture = PreflightCapture.model_validate(artifact.content["preflight_capture"])
    except ValidationError:
        return None
    decision = result.authority
    contract = decision.effect_contract
    assert contract is not None and decision.normalized_parameters is not None
    if (
        capture.task_id != result.request.task_id
        or capture.target != contract.target
        or capture.environment_id != contract.target.environment_id
        or capture.operation_fingerprint != decision.payload_hash
        or (capture.contract_id, capture.contract_version)
        != (contract.contract_id, contract.version)
        or not capture.deployment_eligible
        or capture.unresolved_operations
        or not any(
            row.resource == contract.target
            and type(
                generation := decision.normalized_parameters.get("expected_generation")
            )
            is int
            and row.generation == generation
            for row in capture.resource_generations
        )
        or {effect.resource for effect in contract.effects}
        - {
            row.resource
            for row in capture.observation_coverage
            if row.coverage_status == "COMPLETE_WITHIN_CONTRACT"
        }
    ):
        return None
    for row in capture.resource_states:
        if (
            row.resource.key == (capture.environment_id, *OFFSET[:2])
            and type(offset := row.state.get("offset")) is int
            and type(lag := row.state.get("lag")) is int
            and lag > 0
        ):
            return offset
    return None


def _rollback_observation(
    artifact: Artifact, decision: AuthorityDecision, offset: int | None
) -> BrokerSchemaEvidence | DecoderComparisonEvidence | None:
    content = artifact.content
    if not isinstance(content, dict) or decision.target is None:
        return None
    kind = content.get("kind")
    if kind == "BROKER_SCHEMA":
        schema = BrokerSchemaEvidence
    elif kind == "DECODER_COMPARISON":
        schema = DecoderComparisonEvidence
    else:
        return None
    try:
        proof = schema.model_validate(content)
    except ValidationError:
        return None
    if (
        proof.environment_id == decision.target.environment_id
        and proof.operation_fingerprint == decision.payload_hash
        and proof.record.topic == TOPIC
        and proof.record.partition == 0
        and (offset is None or proof.record.offset == offset)
    ):
        return proof
    return None


def _reported_schema_rejection(artifact: Artifact) -> bool:
    data = artifact.content
    return (
        artifact.source == "query_service_logs"
        and isinstance(data, dict)
        and data.get("service_id") == BROKER
        and isinstance(rows := data.get("items"), list)
        and any(
            isinstance(row, dict) and row.get("error_code") == "EVENT_SCHEMA_REJECTED"
            for row in rows
        )
    )


def _verified_broker_analysis(
    artifact: Artifact, records: dict[UUID, BrokerRecord], request: RepairPrepareRequest
) -> SchemaVerification | ParserComparison | None:
    analysis = read_analysis(artifact.source, artifact.content)
    if (
        analysis is None
        or artifact.artifact_type != "EVIDENCE"
        or artifact.references != [analysis.source_artifact_id]
        or analysis.task_id != request.task_id
        or analysis.execution_id != request.investigation_execution_id
        or (record := records.get(analysis.source_artifact_id)) is None
    ):
        return None
    schema, replay = analyze_broker_record(
        record,
        task_id=request.task_id,
        execution_id=request.investigation_execution_id,
        source_artifact_id=analysis.source_artifact_id,
    )
    expected = schema if isinstance(analysis, SchemaVerification) else replay
    return expected if analysis == expected else None


def _check_rollback_preconditions(
    result: RepairPreparation,
    verified: Iterable[Artifact],
    available: list[Artifact],
) -> dict[UUID, SchemaVerification | ParserComparison]:
    def check(
        name: str, state: Literal["MET", "MISSING", "BLOCKED"], refs: Iterable[UUID]
    ) -> None:
        evidence = sorted(refs)
        result.preconditions.append(
            RepairPrecondition(check=name, state=state, evidence_refs=evidence)
        )
        if state != "MET":
            result.blockers.append(PrepareBlocker(code=name, artifact_refs=evidence))

    captures = {
        artifact.artifact_id: offset
        for artifact in verified
        if (offset := _captured_offset(artifact, result)) is not None
    }
    offsets = set(captures.values())
    offset = next(iter(offsets)) if len(offsets) == 1 else None
    check(
        "ROLLBACK_PREFLIGHT_CAPTURE_REQUIRED",
        "MET" if offset is not None else "MISSING",
        captures,
    )
    verified_refs = set(result.verified_evidence_refs)

    def in_scope(record: BrokerRecord) -> bool:
        identity = record.identity
        return (
            identity.environment_id == result.request.candidate.target.environment_id
            and identity.topic == TOPIC
            and identity.partition == 0
            and (offset is None or identity.offset == offset)
            and record.operation_fingerprint == result.authority.payload_hash
        )

    records = {
        artifact.artifact_id: record
        for artifact in available
        if artifact.source == BROKER_RECORD_TOOL
        and artifact.artifact_type == "OBSERVATION"
        and (record := read_broker_record(artifact.content)) is not None
    }
    record_versions: dict[tuple[BrokerSourceIdentity, str], dict[str, list[UUID]]] = {}
    for ref, record in records.items():
        if in_scope(record):
            by_digest = record_versions.setdefault(
                (record.identity, record.source_version), {}
            )
            by_digest.setdefault(record.payload_sha256, []).append(ref)
    competing = [
        ref
        for versions in record_versions.values()
        if len(versions) > 1
        for refs in versions.values()
        for ref in refs
    ]
    if competing:
        check("BROKER_RECORD_VERSION_CONFLICT", "BLOCKED", competing)
    brokers: dict[UUID, SchemaVerification] = {}
    replays: dict[UUID, ParserComparison] = {}
    unverified = {
        artifact.artifact_id
        for artifact in available
        if artifact.source == BROKER_RECORD_TOOL
        and artifact.artifact_id in verified_refs
        and (
            artifact.artifact_id not in records
            or not in_scope(records[artifact.artifact_id])
        )
    }
    broker_conflicts: set[UUID] = set()
    replay_conflicts: set[UUID] = set()
    analyses: dict[UUID, SchemaVerification | ParserComparison] = {}
    for artifact in available:
        ref = artifact.artifact_id
        # The historical Broker log lacks structured record coordinates.
        # An observed rejection is a blocker for review, never positive proof.
        if _reported_schema_rejection(artifact):
            broker_conflicts.add(ref)
        if artifact.source in BROKER_ANALYSES:
            analysis = _verified_broker_analysis(artifact, records, result.request)
            if analysis is None or not in_scope(records[analysis.source_artifact_id]):
                if ref in verified_refs:
                    unverified.add(ref)
                continue
            analyses[ref] = analysis
            if isinstance(analysis, SchemaVerification):
                if not analysis.schema_valid:
                    broker_conflicts.add(ref)
                elif ref in verified_refs and offset is not None:
                    brokers[ref] = analysis
            elif not analysis.v1_parses or analysis.v2_parses:
                replay_conflicts.add(ref)
            elif ref in verified_refs and offset is not None:
                replays[ref] = analysis
            continue
        # Preserve existing counterevidence without trusting legacy positive results.
        proof = _rollback_observation(artifact, result.authority, offset)
        if isinstance(proof, BrokerSchemaEvidence) and not proof.schema_valid:
            broker_conflicts.add(ref)
        elif isinstance(proof, DecoderComparisonEvidence) and (
            not proof.same_input_parser_results.v1 or proof.same_input_parser_results.v2
        ):
            replay_conflicts.add(ref)
    if unverified:
        check("BROKER_PROVENANCE_UNVERIFIED", "BLOCKED", unverified)
        result.verified_evidence_refs = sorted(verified_refs - unverified)
    result.counterevidence_refs = sorted(broker_conflicts | replay_conflicts)
    if broker_conflicts:
        check("BROKER_EVIDENCE_CONTRADICTS_ROLLBACK", "BLOCKED", broker_conflicts)
    else:
        check(
            "BROKER_DECISIVE_EVIDENCE_REQUIRED",
            "MET" if brokers else "MISSING",
            brokers,
        )
    matched = {
        ref
        for ref, replay in replays.items()
        if any(
            broker.identity == replay.identity
            and broker.source_version == replay.source_version
            and broker.payload_sha256 == replay.payload_sha256
            for broker in brokers.values()
        )
    }
    if replay_conflicts:
        check("DECODER_EVIDENCE_CONTRADICTS_ROLLBACK", "BLOCKED", replay_conflicts)
    else:
        check(
            "V1_V2_REPLAY_ON_BROKER_RECORD_REQUIRED",
            "MET" if matched else "MISSING",
            matched,
        )
    return analyses
