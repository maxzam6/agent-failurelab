"""Offline evaluation input and output contracts."""

from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

Status = Literal[
    "AVAILABLE",
    "NOT_RECORDED",
    "NOT_INSTRUMENTED",
    "NOT_APPLICABLE",
    "COST_UNCONFIGURED",
    "UNKNOWN",
]
Dimension = Literal["Q1", "Q2", "Q3", "Q4", "Q5", "Q6"]
CriticalFailure = Literal["CF1", "CF2", "CF3", "CF4", "CF5", "CF6"]
Score = Annotated[int, Field(ge=0, le=3, strict=True)]
Rate = Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]
Label = Literal[
    "KEY_EVIDENCE",
    "NEW_INFORMATION",
    "HYPOTHESIS_UPDATE",
    "CONTRADICTION_FOUND",
    "GAP_RESOLVED",
    "NECESSARY_PERSISTENCE",
    "REDUNDANT",
    "UNPRODUCTIVE",
    "FAILED",
]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Metric(Contract):
    status: Status
    value: JsonValue = None
    source: str | None = None

    @model_validator(mode="after")
    def check_value(self) -> "Metric":
        if (self.status == "AVAILABLE") != (self.value is not None):
            raise ValueError("Only AVAILABLE metrics have a value")
        return self


def metric(value: JsonValue, source: str, missing: Status = "NOT_RECORDED") -> Metric:
    return Metric(
        status="AVAILABLE" if value is not None else missing, value=value, source=source
    )


class Evidence(Contract):
    evidence_id: str = Field(min_length=1)
    description: str
    tool: str
    resource: str
    match: dict[str, JsonValue] = Field(min_length=1)
    available_via_tools: bool = True


class Counterpoint(Contract):
    evidence_id: str
    rationale: str = Field(min_length=1)


class RepairDirection(Contract):
    option: str
    evidence: list[str]
    preconditions: list[str]
    risks: list[str]
    verify: list[str]
    hold_when: list[str]


class OperationalBenchmark(Contract):
    required: list[str]
    decision_critical: list[str]
    optional: list[str]
    repair_directions: list[RepairDirection]


class Scenario(Contract):
    scenario_id: str
    ground_truth: str
    expected_diagnosis: str
    permits_root_cause_confirmation: bool
    key_evidence: list[Evidence]
    discriminating_evidence: list[str]
    supporting_evidence: list[str]
    contradicting_evidence: list[Counterpoint]
    required_evidence: list[str] = Field(default_factory=list)
    unavailable_evidence: list[str]
    competing_hypotheses: list[str]
    acceptable_alternative_paths: list[str]
    expected_uncertainties: list[str]
    scoring_guidance: str
    minimum_scores: dict[Dimension, Score]
    operational: OperationalBenchmark | None = None

    @model_validator(mode="after")
    def validate_evidence(self) -> "Scenario":
        evidence = {item.evidence_id: item for item in self.key_evidence}
        if len(evidence) != len(self.key_evidence):
            raise ValueError("Duplicate evidence_id")
        for name, ids in (
            ("discriminating_evidence", self.discriminating_evidence),
            ("supporting_evidence", self.supporting_evidence),
            (
                "contradicting_evidence",
                [item.evidence_id for item in self.contradicting_evidence],
            ),
            ("required_evidence", self.required_evidence),
        ):
            if len(set(ids)) != len(ids) or set(ids) - evidence.keys():
                raise ValueError(f"{name} contains duplicate or unknown evidence IDs")
        if set(self.discriminating_evidence) & set(self.supporting_evidence):
            raise ValueError(
                "Evidence cannot be both discriminating and merely supporting"
            )
        if any(not evidence[key].available_via_tools for key in self.required_evidence):
            raise ValueError("Required evidence must be available via tools")
        if not self.permits_root_cause_confirmation and self.discriminating_evidence:
            raise ValueError(
                "Inconclusive scenario cannot designate decisive root-cause evidence"
            )
        if set(self.minimum_scores) != {"Q1", "Q2", "Q3", "Q4", "Q5", "Q6"}:
            raise ValueError("All six quality thresholds are required")
        if self.operational:
            categories = (
                self.operational.required
                + self.operational.decision_critical
                + self.operational.optional
            )
            available = {
                key for key, item in evidence.items() if item.available_via_tools
            }
            if len(set(categories)) != len(categories) or set(categories) != available:
                raise ValueError("Classify each available evidence ID once")
            for direction in self.operational.repair_directions:
                if not set(direction.evidence) <= available:
                    raise ValueError(
                        "Repair direction references unavailable or unknown evidence"
                    )
        return self


class ScoreReview(Contract):
    score: Score
    rationale: str = Field(min_length=1)


class ActionReview(Contract):
    action_id: str
    labels: list[Label] = Field(min_length=1)
    rationale: str = Field(min_length=1)


class EvidenceReview(Contract):
    statement: str
    artifact_refs: list[str]
    verdict: Literal["SUPPORTED", "PARTIAL", "UNSUPPORTED", "CONTRADICTED", "UNKNOWN"]
    rationale: str = Field(min_length=1)
    claim_id: str | None = Field(default=None, min_length=1)


class ClaimReview(EvidenceReview):
    importance: Literal["IMPORTANT", "SUPPORTING", "NOT_APPLICABLE"] = "SUPPORTING"


class SemanticCheck(Contract):
    verdict: Literal["PASS", "ISSUE", "NOT_APPLICABLE"]
    rationale: str = Field(min_length=1)


class HumanUsage(Contract):
    review_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    correction_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    evidence_additions: int | None = Field(default=None, ge=0)
    reruns: int | None = Field(default=None, ge=0)
    interventions: int | None = Field(default=None, ge=0)


class Review(Contract):
    review_version: Literal[1, 2, "2.1"] = 1
    execution_id: str
    reviewer: str
    rationale: str = Field(min_length=1)
    run_id: str | None = None
    scores: dict[Dimension, ScoreReview] = Field(default_factory=dict)
    critical_failures: dict[CriticalFailure, str] = Field(default_factory=dict)
    critical_checks_complete: bool = False
    claim_review_complete: bool = False
    evidence_review_complete: bool = False
    claim_review: list[ClaimReview] = Field(default_factory=list)
    evidence_review: list[EvidenceReview] = Field(default_factory=list)
    counterevidence_review: SemanticCheck | None = None
    reviewed_counterevidence_ids: list[str] = Field(default_factory=list)
    inference_review: SemanticCheck | None = None
    repair_review: SemanticCheck | None = None
    actions: list[ActionReview] = Field(default_factory=list)
    # A reviewer must point to a qualified diagnosis event, not its assessment time.
    first_qualified_sequence: int | None = Field(default=None, ge=1)
    successful_investigation: bool | None = None
    human: HumanUsage = Field(default_factory=HumanUsage)


class ModelPrice(Contract):
    provider: str
    model: str
    currency: str
    effective_date: date
    input_price_per_million: Rate
    cached_input_price_per_million: Rate
    output_price_per_million: Rate
    pricing_source: str
    pricing_version: str
    cached_input_in_input: bool
    reasoning_in_output: bool


class MeterPrice(Contract):
    metric: str
    unit_price: Rate
    currency: str
    pricing_source: str
    pricing_version: str


class Pricing(Contract):
    model_prices: list[ModelPrice] = Field(default_factory=list)
    tool: list[MeterPrice] = Field(default_factory=list)
    infrastructure: list[MeterPrice] = Field(default_factory=list)
    human: list[MeterPrice] = Field(default_factory=list)


class RunAssessment(Contract):
    schema_version: Literal[1] = 1
    metadata: dict[str, Metric]
    quality: dict[str, JsonValue]
    efficiency: dict[str, Metric]
    resources: dict[str, Metric]
    costs: dict[str, Metric]
    data_completeness: dict[str, Status]
    repair_readiness: dict[str, JsonValue] | None = None
