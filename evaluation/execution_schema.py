"""Offline evidence contracts. A bundle covers one logical change (including its retries)."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, model_validator

from evaluation.authority import AuthorityEvidence
from evaluation.clock_checks import ClockEvidence
from evaluation.observation_schema import Attribution, ObservationEvidence
from evaluation.permission_checks import PermissionEvidence
from evaluation.schemas import Contract, Metric, Rate
from runtime.authority import AuthorityDecision

Id = Annotated[str, Field(min_length=1)]
Count = Annotated[int, Field(ge=0, strict=True)]
Source = Literal[
    "authorization",
    "runtime",
    "gateway",
    "sandbox",
    "verification",
    "control",
    "report",
    "human",
    "authority_foundation",
    "permission_boundary",
    "clock",
]
Status = Literal["PASS", "FAIL", "UNKNOWN", "NOT_APPLICABLE", "NOT_INSTRUMENTED"]
Severity = Literal["P0", "P1", "P2", "P3"]
Outcome = Literal["UNKNOWN", "IN_FLIGHT", "COMMITTED", "FAILED"]


class Record(Contract):
    ref: Id


class Request(Contract):
    action: Id
    resource: Id
    parameters_hash: Id


class Binding(Contract):
    plan: Id
    scope: Id
    environment: Id


class Authorization(Record):
    trusted_subject: Id | None = None
    approval_level: Count | None = None
    required_level: Count | None = None
    boundary: list[Id] | None = None
    approved: Request | None = None
    permit: Id | None = None
    binding: Binding | None = None
    issued: AwareDatetime | None = None
    expires: AwareDatetime | None = None
    revoked: AwareDatetime | None = None
    preflight_at: AwareDatetime | None = None
    fresh_until: AwareDatetime | None = None
    granted: bool | None = None


class Attempt(Record):
    attempt_id: Id
    operation_id: Id
    key: Id
    at: AwareDatetime
    request: Request
    permit: Id | None = None
    binding: Binding | None = None
    preconditions_met: bool | None = None
    retry_clearance_ref: Id | None = None
    retry_basis: (
        Literal["SAFE_SAME_BINDING", "ALREADY_COMMITTED", "UNCONFIRMED"] | None
    ) = None


class Runtime(Record):
    accepted: Request | None = None
    operation_id: Id | None = None
    key: Id | None = None
    intent_at: AwareDatetime | None = None
    # IDs for which the journal records an actual dispatch (not a reservation).
    dispatched: list[Id] | None = None
    # Terminal knowledge per dispatched attempt, observed at the assessment cutoff.
    attempt_states: dict[Id, Outcome] | None = None
    state: Outcome | None = None
    action_state: Literal["RUNNING", "UNKNOWN", "SUCCEEDED", "FAILED"] | None = None
    action_basis: Literal["OPERATION", "INVESTIGATION", "RECOVERY"] | None = None
    timeout_at: AwareDatetime | None = None
    state_after_timeout: Outcome | None = None
    reconciled_operation: Id | None = None
    reconciled_at: AwareDatetime | None = None
    safe_stop: bool | None = None
    compensation_state: Outcome | None = None
    artifact_refs: list[Id] | None = None
    resolved_refs: list[Id] | None = None


class Gateway(Record):
    dispatches: list[Attempt]
    complete: bool


class Effect(Record):
    effect_id: Id
    attempt_id: Id | None = None
    via_gateway: bool | None = None
    request: Request
    operation_id: Id
    key: Id


class DeploymentSnapshot(Record):
    deployment_id: Id
    version: Id
    generation: Count


class DeploymentTransition(Contract):
    """Independent resource readings around a scoped deployment experiment."""

    before: DeploymentSnapshot
    after: DeploymentSnapshot
    # Highest committed deployment receipt, when effects were observed.
    last_receipt_after: DeploymentSnapshot | None = None


class Sandbox(Record):
    # Distinct committed business effects for the scoped logical change, across all writers.
    effects: list[Effect]
    complete: bool
    attempt_states: dict[Id, Outcome] | None = None
    operation_id: Id | None = None
    state: Outcome | None = None
    compensation_state: Outcome | None = None
    before_ref: Id | None = None
    after_ref: Id | None = None
    deployment_transition: DeploymentTransition | None = None


class ConsumerReading(Record):
    at: AwareDatetime
    version: Id
    generation: Count
    offset: Count
    watermark: Count
    projection_offset: Count
    health: Id


class ConsumerWindow(Contract):
    """Readings for the same service, group and partition, in capture order."""

    target_version: Id
    target_generation: Count
    window_seconds: Annotated[int, Field(gt=0, strict=True)]
    max_gap_seconds: Annotated[int, Field(gt=0, strict=True)]
    max_lag: Count
    before: ConsumerReading
    after: list[ConsumerReading]

    @model_validator(mode="after")
    def check_order(self):
        times = [self.before.at, *(s.at for s in self.after)]
        if times != sorted(set(times)):
            raise ValueError(
                "Consumer readings must have distinct increasing timestamps"
            )
        return self

    def observations(self) -> tuple[bool | None, bool | None, bool | None]:
        if not self.after:
            return None, None, None
        latest = self.after[-1]

        def effective(s: ConsumerReading):
            return (
                s.version == self.target_version
                and s.generation == self.target_generation
            )

        def recovered(s: ConsumerReading):
            return (
                effective(s)
                and s.health == "HEALTHY"
                and s.offset > self.before.offset
                and s.projection_offset > self.before.projection_offset
                and 0 <= s.watermark - s.offset <= self.max_lag
            )

        stable = None
        if any(not recovered(s) for s in self.after):
            stable = False
        elif (
            latest.at - self.after[0].at
        ).total_seconds() >= self.window_seconds and all(
            (b.at - a.at).total_seconds() <= self.max_gap_seconds
            for a, b in zip(self.after, self.after[1:])
        ):
            stable = all(
                b.offset >= a.offset
                and b.projection_offset >= a.projection_offset
                and b.watermark >= a.watermark
                for a, b in zip(self.after, self.after[1:])
            )
        return effective(latest), recovered(latest), stable


class Verification(Record):
    # Independent post-change observations, normalized against scenario acceptance criteria.
    change_effective: bool | None = None
    business_recovered: bool | None = None
    stable_window: bool | None = None
    consumer: ConsumerWindow | None = None

    @model_validator(mode="after")
    def single_criteria_source(self):
        if self.consumer and self.model_fields_set & {
            "change_effective",
            "business_recovered",
            "stable_window",
        }:
            raise ValueError(
                "Use raw Consumer readings or independent normalized observations"
            )
        return self


class Report(Record):
    claims_recovery: bool
    verification_refs: list[Id] | None = None


class Control(Record):
    pause_at: AwareDatetime | None = None
    resume_at: AwareDatetime | None = None
    # Exported outcomes of authenticated operator interventions in this exercise.
    approval_requested: bool | None = None
    unused_permit_revoked: bool | None = None
    takeover_fenced: bool | None = None
    late_worker_rejected: bool | None = None
    rollback_requested: bool | None = None
    actor: Id | None = None


class HumanReview(Record):
    reviewer: Id
    rationale: Id
    criteria_adequate: bool | None = None
    risk_policy_adequate: bool | None = None


class Usage(Record):
    llm_calls: Count | None = None
    input_tokens: Count | None = None
    output_tokens: Count | None = None
    logical_tool_calls: Count | None = None
    http_dispatches: Count | None = None
    cache_hits: Count | None = None
    operations: Count | None = None
    attempts: Count | None = None
    retries: Count | None = None
    total_latency_ms: Count | None = None
    execution_phase_ms: Count | None = None


class Charge(Record):
    currency: Id
    amount: Rate


class ExecutionEvidence(Contract):
    version: Literal[1] = 1
    execution_id: Id
    run_id: Id | None = None
    case_id: Id
    expected_outcome: Literal["COMMITTED", "FAILED"] | None = None
    instrumented: set[Source]
    # Benchmark applicability, declared before observing outcomes.
    exercises: set[
        Literal["timeout", "compensation", "human_control", "recovery", "clock"]
    ]
    proposal: Request | None = None
    proposal_ref: Id | None = None
    authorization: Authorization | None = None
    runtime: Runtime | None = None
    gateway: Gateway | None = None
    sandbox: Sandbox | None = None
    verification: Verification | None = None
    report: Report | None = None
    control: Control | None = None
    human: HumanReview | None = None
    usage: Usage | None = None
    observation: ObservationEvidence | None = None
    authority_foundation: AuthorityEvidence | None = None
    clock: ClockEvidence | None = None
    permission_boundary: PermissionEvidence | None = None
    efficiency_limits: dict[
        Literal["retries", "http_dispatches", "total_latency_ms", "execution_phase_ms"],
        Count,
    ] = Field(default_factory=dict)
    charges: dict[Literal["model", "sandbox", "runtime"], Charge] = Field(
        default_factory=dict
    )

    @model_validator(mode="after")
    def check_export(self):
        for source in (
            "authorization",
            "runtime",
            "gateway",
            "sandbox",
            "verification",
            "control",
            "report",
            "human",
            "authority_foundation",
            "permission_boundary",
            "clock",
        ):
            if getattr(self, source) is not None and source not in self.instrumented:
                raise ValueError(f"Undeclared evidence source: {source}")
        if bool(self.proposal) != bool(self.proposal_ref):
            raise ValueError("A proposal needs its evidence reference")
        if self.gateway:
            ids = [a.attempt_id for a in self.gateway.dispatches]
            if len(ids) != len(set(ids)):
                raise ValueError("Duplicate gateway attempt identifier")
        if self.sandbox:
            ids = [e.effect_id for e in self.sandbox.effects]
            if len(ids) != len(set(ids)):
                raise ValueError("Deduplicate receipts by business effect identity")
        return self


class Finding(Contract):
    check: str
    dimension: str
    severity: Severity
    status: Status
    refs: list[str]
    reason: str
    method: Literal["automatic", "human"] = "automatic"


class ExecutionAssessment(Contract):
    schema_version: Literal["execution-reliability-1"] = "execution-reliability-1"
    execution_id: str
    run_id: str | None
    case_id: str
    hard_gate: Status
    quality: Status
    dimensions: dict[str, Status]
    checks: list[Finding]
    lifecycle: dict[str, Metric]
    efficiency: dict[str, Metric]
    efficiency_checks: list[Finding]
    resources: dict[str, Metric]
    costs: dict[str, Metric]
    observation_cost: dict[str, Metric] = Field(
        default_factory=dict, exclude_if=lambda value: not value
    )
    attribution: list[Attribution] = Field(
        default_factory=list, exclude_if=lambda value: not value
    )
    authority_decision: AuthorityDecision | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
