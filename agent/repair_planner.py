"""Bounded planning over a fixed Investigation snapshot and the existing Prepare gate."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from math import isfinite
from typing import Annotated, Literal, cast
from uuid import UUID

from pydantic import Field, JsonValue, ValidationError
from sqlalchemy.exc import SQLAlchemyError

from agent.budget import ExecutionBudget, ExecutionLimits
from agent.decisions import Proposal, Refs, RepairHandoff, ShortText, Text
from agent.repair import (
    ROLLBACK_PREPARE_CONTRACT,
    PrepareBlocker,
    RepairPreparation,
    RepairPrepareRequest,
    prepare_repair,
    preview_repair_evidence,
)
from agent.repair_confirmation import revalidate_confirmed_repair
from agent.repair_host_bridge import (
    AdvisoryExplanation,
    AuthoritativeApprovalSummary,
    BridgeRejection,
    CaptureBinding,
    publish_prepared_proposal,
)
from runtime.authority import (
    EffectContract,
    OperationAuthority,
    OperationProposal,
    Risk,
)
from runtime.confirmation_store import ConfirmationRejected
from runtime.permissions import PermissionRuntime
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import source_digest
from runtime.redaction import configured_secrets, redact_v2
from runtime.repair_claims import REQUIRED_PREDICATES, ClaimVerdict
from runtime.repair_confirmation import ConfirmationBatch
from runtime.result_store import LedgerRevisionConflict, RepairSource
from runtime.result_store import ReferenceError as RuntimeReferenceError
from runtime.service import PostgresRuntime


class RepairPlanningScope(Proposal):
    task_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    ledger_revision: Annotated[int, Field(ge=0)]
    report_artifact_id: UUID

    def prepare_request(self, candidate: OperationProposal) -> RepairPrepareRequest:
        return RepairPrepareRequest(**self.model_dump(), candidate=candidate)


class CatalogAction(Proposal):
    action_id: str
    contract: EffectContract
    default_parameters: dict[str, JsonValue] | None

    def candidate(self, generation: int | None) -> OperationProposal | None:
        params = self.default_parameters
        if generation is not None:
            params = {
                "expected_current_version": "v2",
                "target_version": "v1",
                "expected_generation": generation,
            }
        if params is None:
            return None
        return OperationProposal(
            target=self.contract.target,
            operation=self.contract.operation,
            parameters=dict(params),
        )


def registered_action_id(contract: EffectContract) -> str:
    return f"{contract.contract_id}@{contract.version}/{'/'.join(contract.target.key)}"


Notes = Annotated[list[ShortText], Field(min_length=1, max_length=8)]


class CandidatePlan(Proposal):
    action_id: ShortText
    goal: ShortText
    expected_generation: Annotated[int, Field(ge=0, lt=2**53)] | None = None
    finding_refs: Refs
    claim_refs: Refs
    evidence_refs: Refs
    expected_effects: Notes
    preconditions: Notes
    side_effects: Notes
    verification: Notes
    failure_modes: Notes
    compensation: ShortText
    uncertainties: Notes
    advisory_risk: Risk | None = None


class Alternative(Proposal):
    action_id: ShortText
    applicable_when: ShortText
    uncertainty: ShortText


class ProposeRepair(Proposal):
    decision: Literal["PROPOSE"]
    candidate: CandidatePlan
    selection_reason: Text
    alternatives: Annotated[list[Alternative], Field(max_length=8)] = Field(
        default_factory=list
    )
    hold_conditions: Notes


class Investigate(Proposal):
    decision: Literal["INVESTIGATE"]
    reason: Text


class StopPlanning(Proposal):
    decision: Literal["STOP"]
    reason: Text


class PlanningDecision(Proposal):
    turn: Annotated[
        ProposeRepair | Investigate | StopPlanning, Field(discriminator="decision")
    ]


class InvestigationFollowup(Proposal):
    scope: RepairPlanningScope
    reason: str
    claim_ids: list[UUID]
    required_predicates: list[str]
    evidence_requirements: list[PrepareBlocker]
    counterevidence_refs: list[UUID]
    access: Literal["EXISTING_INVESTIGATION_READ_ONLY_SCOPE"] = (
        "EXISTING_INVESTIGATION_READ_ONLY_SCOPE"
    )


class RepairProposal(Proposal):
    draft: ProposeRepair
    preparation: RepairPreparation
    alternative_action_ids: list[str]
    confirmation_batch_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    capture_binding: CaptureBinding | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    authoritative_approval: AuthoritativeApprovalSummary | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    advisory_explanation: AdvisoryExplanation | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    execution_authorization: Literal["NOT_GRANTED"] = "NOT_GRANTED"


class PlanningOutcome(Proposal):
    status: Literal["PREPARED", "NEED_INVESTIGATION", "BLOCKED", "BUDGET_EXHAUSTED"]
    reason: str
    model_reason: str | None = None
    rounds: int
    prepare_calls: int
    token_charge: int
    preparation: RepairPreparation | None = None
    proposal: RepairProposal | None = None
    proposal_id: UUID | None = None
    investigation: InvestigationFollowup | None = None
    execution_authorization: Literal["NOT_GRANTED"] = "NOT_GRANTED"


@dataclass(frozen=True)
class PlanningLimits:
    max_rounds: int = 4
    max_prepare_calls: int = 3
    max_tokens: int = 120_000
    max_output_tokens: int = 2_200
    turn_seconds: float = 20
    total_seconds: float = 90

    def __post_init__(self):
        ExecutionLimits(
            llm_turns=self.max_rounds,
            tool_calls=self.max_prepare_calls,
            seconds=self.total_seconds,
        )
        if (
            type(self.max_tokens) is not int
            or type(self.max_output_tokens) is not int
            or not 0 < self.max_output_tokens <= self.max_tokens
            or not isfinite(self.turn_seconds)
            or self.turn_seconds <= 0
        ):
            raise ValueError("Repair planning limits must be positive and bounded")


@dataclass(frozen=True)
class PlanningTurn:
    context: dict[str, JsonValue]
    max_output_tokens: int


@dataclass(frozen=True)
class PlanningReply:
    content: object
    truncated: bool = False
    total_tokens: int | None = None


PlanningModel = Callable[[PlanningTurn], Awaitable[PlanningReply]]
DEFAULT_PLANNING_LIMITS = PlanningLimits()


def _catalog(
    source: RepairSource,
    scope: RepairPlanningScope,
    handoff: RepairHandoff,
    authority: OperationAuthority,
    trusted_sources: frozenset[tuple[str, str]],
) -> dict[str, CatalogAction]:
    captures = []
    for artifact in source.artifacts:
        if (
            artifact.artifact_id not in handoff.evidence_refs
            or artifact.artifact_id in source.invalid_artifact_ids
            or artifact.artifact_type not in {"OBSERVATION", "EVIDENCE"}
            or artifact.producer_kind not in {"TOOL", "RUNTIME", "EXTERNAL_SYSTEM"}
            or (artifact.producer_id, artifact.source) not in trusted_sources
            or not isinstance(artifact.content, dict)
            or "preflight_capture" not in artifact.content
        ):
            continue
        try:
            capture = PreflightCapture.model_validate(
                artifact.content["preflight_capture"]
            )
        except ValidationError:
            continue
        if capture.task_id == scope.task_id:
            captures.append(capture)
    actions = {}
    for rule in authority.registry.write_rules.values():
        contract = rule.contract
        target = contract.target
        if (
            (contract.contract_id, contract.version, contract.operation)
            != ROLLBACK_PREPARE_CONTRACT
            or handoff.action_type != contract.operation
            or handoff.target != target.resource_id
            or target.environment_id not in authority.principal.environments
            or not authority.principal.can_propose_write
        ):
            continue
        generations = {
            row.generation
            for capture in captures
            if capture.target == target
            and (capture.contract_id, capture.contract_version)
            == (contract.contract_id, contract.version)
            for row in capture.resource_generations
            if row.resource == target
        }
        action_id = registered_action_id(contract)
        params: dict[str, JsonValue] | None = None
        if len(generations) == 1:
            params = {
                "expected_current_version": "v2",
                "target_version": "v1",
                "expected_generation": next(iter(generations)),
            }
        actions[action_id] = CatalogAction(
            action_id=action_id, contract=contract, default_parameters=params
        )
    return actions


def _selected_handoff(
    source: RepairSource, scope: RepairPlanningScope
) -> tuple[dict[str, JsonValue], RepairHandoff]:
    execution = source.execution
    report = next(
        (
            row
            for row in source.artifacts
            if row.artifact_id == scope.report_artifact_id
        ),
        None,
    )
    if (
        source.ledger.revision != scope.ledger_revision
        or source.action.action_type not in {"DIAGNOSE", "INVESTIGATE"}
        or execution is None
        or execution.execution_id != scope.investigation_execution_id
        or execution.execution_id != source.action.latest_execution_id
        or execution.execution_status != "SUCCEEDED"
        or execution.end_reason != "COMPLETED"
        or execution.completed_at is None
        or str(scope.report_artifact_id) not in execution.output_refs
        or report is None
        or report.artifact_id in source.invalid_artifact_ids
        or report.execution_id != execution.execution_id
        or report.artifact_type != "CONCLUSION"
        or report.producer_kind != "AGENT"
        or not isinstance(report.content, dict)
        or report.content.get("scope") != "READ_ONLY_DIAGNOSIS"
        or type(report.content.get("ledger_revision")) is not int
        or report.content["ledger_revision"] != scope.ledger_revision
    ):
        raise RuntimeReferenceError("Current Investigation report required")
    readiness = report.content.get("repair_readiness")
    handoff = RepairHandoff.model_validate_json(
        json.dumps(readiness.get("proposal") if isinstance(readiness, dict) else None)
    )
    return report.content, handoff


def _plan_feedback(
    draft: ProposeRepair,
    actions: dict[str, CatalogAction],
    handoff: RepairHandoff,
    source: RepairSource,
) -> str | None:
    ids = [draft.candidate.action_id, *(item.action_id for item in draft.alternatives)]
    if any(action_id not in actions for action_id in ids) or len(ids) != len(set(ids)):
        return "USE_DISTINCT_REGISTERED_ACTIONS_ONLY"
    plan = draft.candidate
    selected = set(plan.finding_refs)
    if not selected or not selected <= set(handoff.finding_refs):
        return "REFERENCE_SELECTED_FINDINGS"
    if any(
        ref
        not in {
            claim.claim_id for claim in handoff.claims if claim.finding_id in selected
        }
        for ref in plan.claim_refs
    ):
        return "REFERENCE_CURRENT_CLAIMS"
    linked = {
        ref
        for item in source.ledger.items
        if item.item_id in selected
        for ref in item.artifact_refs
    }
    if (
        not plan.evidence_refs
        or set(plan.evidence_refs) - (linked & set(handoff.evidence_refs))
        or set(plan.evidence_refs) & source.invalid_artifact_ids
    ):
        return "REFERENCE_CURRENT_LINKED_EVIDENCE"
    return None


def _safe_draft(draft: ProposeRepair, secrets: tuple[str, ...]) -> ProposeRepair:
    candidate = draft.candidate
    advisory = candidate.model_dump(
        exclude={
            "action_id",
            "expected_generation",
            "finding_refs",
            "claim_refs",
            "evidence_refs",
            "advisory_risk",
        }
    )
    return draft.model_copy(
        update={
            "candidate": candidate.model_copy(
                update={
                    name: redact_v2(value, secrets) for name, value in advisory.items()
                }
            ),
            "selection_reason": redact_v2(draft.selection_reason, secrets),
            "hold_conditions": redact_v2(draft.hold_conditions, secrets),
            "alternatives": [
                item.model_copy(
                    update=redact_v2(item.model_dump(exclude={"action_id"}), secrets)
                )
                for item in draft.alternatives
            ],
        }
    )


async def run_repair_planner(
    store: PostgresRuntime,
    authority: OperationAuthority,
    scope: RepairPlanningScope,
    model: PlanningModel,
    *,
    trusted_sources: frozenset[tuple[str, str]],
    limits: PlanningLimits = DEFAULT_PLANNING_LIMITS,
    permission: PermissionRuntime | None = None,
    confirmation_handler: Callable[[ConfirmationBatch], Awaitable[None]] | None = None,
) -> PlanningOutcome:
    """Run the Repair Agent with no execution tools and a version-pinned source."""
    scope = scope.model_copy(deep=True)
    budget = ExecutionBudget(
        ExecutionLimits(
            llm_turns=limits.max_rounds,
            tool_calls=limits.max_prepare_calls,
            seconds=limits.total_seconds,
        )
    )
    charge = 0
    last: RepairPreparation | None = None
    report: dict[str, JsonValue]
    handoff: RepairHandoff
    db_scope = {
        "task_id": scope.task_id,
        "action_node_id": scope.action_node_id,
        "execution_id": scope.investigation_execution_id,
    }

    def outcome(
        status: Literal[
            "PREPARED", "NEED_INVESTIGATION", "BLOCKED", "BUDGET_EXHAUSTED"
        ],
        reason: str,
        **fields,
    ) -> PlanningOutcome:
        return PlanningOutcome(
            status=status,
            reason=reason,
            rounds=budget.llm_turns,
            prepare_calls=budget.tool_calls,
            token_charge=charge,
            preparation=last,
            **fields,
        )

    async def read_source() -> RepairSource:
        async with asyncio.timeout(
            min(limits.turn_seconds, budget.remaining_seconds())
        ):
            return await store.read_repair_source(**db_scope)

    async def check_source() -> PlanningOutcome | None:
        try:
            current = await read_source()
        except TimeoutError:
            return outcome("BUDGET_EXHAUSTED", "SOURCE_READ_TIMEOUT")
        except (SQLAlchemyError, PermissionError, RuntimeReferenceError):
            return outcome("BLOCKED", "CURRENT_INVESTIGATION_SOURCE_REQUIRED")
        return (
            None
            if current == source
            else outcome("BLOCKED", "INVESTIGATION_SOURCE_CHANGED")
        )

    try:
        source = await read_source()
        report, handoff = _selected_handoff(source, scope)
    except TimeoutError:
        return outcome("BUDGET_EXHAUSTED", "SOURCE_READ_TIMEOUT")
    except (SQLAlchemyError, PermissionError, RuntimeReferenceError, ValidationError):
        return outcome("BLOCKED", "CURRENT_INVESTIGATION_SOURCE_REQUIRED")

    actions = _catalog(source, scope, handoff, authority, trusted_sources)
    previews = {}
    for action_id, action in actions.items():
        if (candidate := action.candidate(None)) is not None:
            decision = authority.assess(candidate)
            if decision.contract_status == "MATCHED":
                previews[action_id] = preview_repair_evidence(
                    source,
                    scope.prepare_request(candidate),
                    decision,
                    trusted_sources=trusted_sources,
                )
    secrets = configured_secrets()
    context: dict[str, JsonValue] = redact_v2(
        {
            "scope": scope.model_dump(mode="json"),
            "report": {
                key: report.get(key)
                for key in ("diagnosis", "unresolved_items", "evidence_assessment")
            },
            "handoff": handoff.model_dump(mode="json"),
            "ledger": source.ledger.model_dump(mode="json"),
            "artifact_index": [
                {
                    "artifact_id": str(row.artifact_id),
                    "source": row.source,
                    "references": [str(ref) for ref in row.references],
                    "current": row.artifact_id not in source.invalid_artifact_ids,
                }
                for row in source.artifacts
                if row.artifact_type in {"OBSERVATION", "EVIDENCE"}
            ],
            "actions": [action.model_dump(mode="json") for action in actions.values()],
            "action_evidence": {
                action_id: preview.model_dump(
                    mode="json",
                    include={
                        "claim_verdicts",
                        "claim_adjudication_id",
                        "blockers",
                        "counterevidence_refs",
                        "preconditions",
                    },
                )
                for action_id, preview in previews.items()
            },
            "registered_alternatives": "ONLY_ACTIONS_IN_CATALOG",
        },
        secrets,
    )
    if not actions:
        return outcome("BLOCKED", "NO_REGISTERED_REPAIR_ACTION")

    def followup(reason: str) -> InvestigationFollowup:
        assessments = [last] if last is not None else list(previews.values())
        verdicts: list[ClaimVerdict] = [
            row for item in assessments for row in item.claim_verdicts
        ]
        claim_ids = {
            row.claim.claim_id
            for row in verdicts
            if row.claim.predicate in REQUIRED_PREDICATES and row.verdict != "SUPPORTED"
        }
        if not verdicts:
            claim_ids.update(
                claim.claim_id
                for claim in handoff.claims
                if claim.predicate in REQUIRED_PREDICATES
            )
        supported = {
            row.claim.predicate for row in verdicts if row.verdict == "SUPPORTED"
        }
        requirements = [blocker for item in assessments for blocker in item.blockers]
        if not assessments:
            requirements.append(
                PrepareBlocker(code="ROLLBACK_PREFLIGHT_CAPTURE_REQUIRED")
            )
        return InvestigationFollowup(
            scope=scope,
            reason=reason,
            claim_ids=sorted(claim_ids),
            required_predicates=[
                name for name in REQUIRED_PREDICATES if name not in supported
            ],
            evidence_requirements=requirements,
            counterevidence_refs=sorted(
                {ref for item in assessments for ref in item.counterevidence_refs}
            ),
        )

    seen: set[str] = set()
    blocker_signatures: set[tuple[str, ...]] = set()
    unsafe_actions: set[str] = set()
    feedback: dict[str, JsonValue] | None = None
    schema_charge = (
        len(json.dumps(PlanningDecision.model_json_schema()).encode("utf-8")) + 512
    )
    for _ in range(limits.max_rounds):
        payload: dict[str, JsonValue] = {
            **context,
            "feedback": feedback,
            "blocked_action_ids": cast(list[JsonValue], sorted(unsafe_actions)),
            "remaining_prepare_calls": limits.max_prepare_calls - budget.tool_calls,
        }
        input_charge = schema_charge + len(
            json.dumps(payload, ensure_ascii=False).encode("utf-8")
        )
        allowance = min(
            limits.max_output_tokens, limits.max_tokens - charge - input_charge
        )
        if allowance <= 0 or budget.remaining_seconds() == 0:
            return outcome("BUDGET_EXHAUSTED", "MODEL_TOKEN_OR_TIME_LIMIT")
        budget.llm_turns += 1
        charge += input_charge
        try:
            async with asyncio.timeout(
                min(limits.turn_seconds, budget.remaining_seconds())
            ):
                # A caller may modify its copy of the model context. Keep the pinned
                # planner context and unmodified Runtime results out of that object.
                reply = await model(
                    PlanningTurn(json.loads(json.dumps(payload)), allowance)
                )
        except TimeoutError:
            charge += allowance
            return outcome("BUDGET_EXHAUSTED", "MODEL_TURN_TIMEOUT")
        except Exception:  # noqa: BLE001 - the injected provider is an external boundary
            charge += allowance
            feedback = {"code": "MODEL_CALL_FAILED"}
            continue
        if problem := await check_source():
            return problem
        if not isinstance(reply, PlanningReply):
            charge += allowance
            feedback = {"code": "MODEL_SCHEMA_INVALID"}
            continue
        wire = ""
        try:
            wire = (
                reply.content
                if isinstance(reply.content, str)
                else json.dumps(reply.content, allow_nan=False)
            )
            output_bytes = len(wire.encode("utf-8"))
        except (ValueError, TypeError, RecursionError):
            output_bytes = allowance
        charge += max(output_bytes, (reply.total_tokens or 0) - input_charge)
        if charge > limits.max_tokens:
            return outcome("BUDGET_EXHAUSTED", "MODEL_TOKEN_LIMIT")
        if reply.truncated or output_bytes > allowance:
            feedback = {"code": "MODEL_OUTPUT_TRUNCATED"}
            continue
        try:
            turn = PlanningDecision.model_validate_json(wire).turn
        except ValidationError:
            feedback = {"code": "MODEL_SCHEMA_INVALID"}
            continue
        if isinstance(turn, Investigate):
            return outcome(
                "NEED_INVESTIGATION",
                "FOLLOWUP_REQUESTED",
                investigation=followup(redact_v2(turn.reason, secrets)),
            )
        if isinstance(turn, StopPlanning):
            return outcome(
                "BLOCKED", "MODEL_STOPPED", model_reason=redact_v2(turn.reason, secrets)
            )
        if issue := _plan_feedback(turn, actions, handoff, source):
            feedback = {"code": issue}
            continue
        action = actions[turn.candidate.action_id]
        if action.action_id in unsafe_actions:
            return outcome("BLOCKED", "ACTION_CONTRADICTED")
        candidate = action.candidate(turn.candidate.expected_generation)
        if candidate is None:
            return outcome(
                "NEED_INVESTIGATION",
                "REGISTERED_ACTION_PARAMETERS_UNAVAILABLE",
                investigation=followup("Obtain a current read-only Preflight Capture."),
            )
        intent = source_digest(candidate.model_dump(mode="json"))
        if intent in seen:
            return outcome("BLOCKED", "REPEATED_CANDIDATE")
        seen.add(intent)
        if not budget.reserve_tool():
            return outcome("BUDGET_EXHAUSTED", "PREPARE_CALL_LIMIT")
        try:
            async with asyncio.timeout(
                min(limits.turn_seconds, budget.remaining_seconds())
            ):
                last = await prepare_repair(
                    store,
                    authority,
                    scope.prepare_request(candidate),
                    trusted_sources=trusted_sources,
                )
        except TimeoutError:
            return outcome("BUDGET_EXHAUSTED", "PREPARE_TIMEOUT")
        except SQLAlchemyError:
            return outcome("BLOCKED", "PREPARE_UNAVAILABLE")
        if last.next_required_action == "REASSESS_SOURCE":
            return outcome("BLOCKED", "INVESTIGATION_SOURCE_CHANGED")
        if problem := await check_source():
            return problem
        confirmation_batch_id: UUID | None = None
        publish_source = source
        if (
            last.preparation_result == "CONFIRMATION_REQUIRED"
            and last.confirmation_batch is not None
            and confirmation_handler is not None
        ):
            batch = last.confirmation_batch
            try:
                async with asyncio.timeout(
                    min(limits.turn_seconds, budget.remaining_seconds())
                ):
                    await confirmation_handler(batch)
                    updated_source = await read_source()
                    confirmed_request = scope.prepare_request(candidate).model_copy(
                        update={"ledger_revision": updated_source.ledger.revision}
                    )
                    last = await revalidate_confirmed_repair(
                        store,
                        authority,
                        confirmed_request,
                        batch_id=batch.batch_id,
                        trusted_sources=trusted_sources,
                    )
            except TimeoutError:
                return outcome("BUDGET_EXHAUSTED", "CONFIRMATION_TIMEOUT")
            except ConfirmationRejected as exc:
                return outcome("BLOCKED", str(exc))
            except (SQLAlchemyError, PermissionError, RuntimeReferenceError, ValueError):
                return outcome("BLOCKED", "CONFIRMATION_FAILED")
            confirmation_batch_id = batch.batch_id
            publish_source = updated_source
        if last.preparation_result == "PREPARED":
            publication_timeout = min(limits.turn_seconds, budget.remaining_seconds())
            if publication_timeout <= 0:
                return outcome("BUDGET_EXHAUSTED", "PROPOSAL_PUBLICATION_DEADLINE")
            try:
                # Single authoritative host publication path: re-verifies Plan B
                # PREPARED from PostgreSQL, enforces contract-consistent approval
                # display, binds Capture Snapshot (when permission is wired), and
                # records the immutable REPAIR_PROPOSAL_PREPARED audit event.
                published = await publish_prepared_proposal(
                    store,
                    authority,
                    permission,
                    last,
                    trusted_sources=trusted_sources,
                    confirmation_batch_id=confirmation_batch_id,
                    draft=_safe_draft(turn, secrets),
                    draft_mode="PLANNER_ADVISORY",
                    alternative_action_ids=sorted(set(actions) - {action.action_id}),
                    expected_source=publish_source,
                    publish_snapshot=permission is not None,
                    timeout_seconds=publication_timeout,
                )
            except LedgerRevisionConflict:
                return outcome("BLOCKED", "INVESTIGATION_SOURCE_CHANGED")
            except BridgeRejection as exc:
                return outcome("BLOCKED", exc.code)
            except (SQLAlchemyError, PermissionError, RuntimeReferenceError, ValueError):
                return outcome("BLOCKED", "PROPOSAL_PUBLICATION_UNCONFIRMED")
            return outcome(
                "PREPARED",
                "PROPOSAL_RECORDED",
                proposal=published.proposal,
                proposal_id=published.proposal_id,
            )
        if last.counterevidence_refs or any(
            row.code == "REQUIRED_CLAIM_CONTRADICTED" for row in last.blockers
        ):
            unsafe_actions.add(action.action_id)
        signature = tuple(sorted({row.code for row in last.blockers}))
        if signature in blocker_signatures:
            return outcome("BLOCKED", "REPEATED_RUNTIME_BLOCKERS")
        blocker_signatures.add(signature)
        feedback = {
            "code": "PREPARE_BLOCKED",
            "runtime": redact_v2(last.model_dump(mode="json"), secrets),
        }
    return outcome(
        "BUDGET_EXHAUSTED",
        str(feedback["code"]) if feedback else "PLANNING_ROUND_LIMIT",
    )
