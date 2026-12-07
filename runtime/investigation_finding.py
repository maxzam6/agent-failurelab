"""Bounded evidence protocol for otherwise unknown Preflight events."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationError,
)

from runtime.authority import ResourceIdentity
from runtime.preflight_review import EventReview

PROTOCOL = "event-finding-v1"
POLICY = "registered-dependency-v1"
Conclusion = Literal["RELEVANT", "IRRELEVANT", "INSUFFICIENT"]
Source = Literal["EVENT", "DEPENDENCY"]
Text = Annotated[str, Field(min_length=1, max_length=1600)]


class FindingRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Claim(FindingRecord):
    claim_id: Text
    assessment: Conclusion
    statement: Text
    related_event_ids: list[UUID] = Field(min_length=1, max_length=8)
    evidence_refs: list[UUID] = Field(min_length=1, max_length=12)
    reasoning: Text


class Citation(FindingRecord):
    artifact_id: UUID
    source_type: Source
    event_id: UUID
    field: Text
    fragment: JsonValue
    summary: Text
    claim_id: Text


class CounterEvidence(FindingRecord):
    artifact_id: UUID
    field: Text
    disposition: Literal["RESOLVED", "UNRESOLVED"]
    explanation: Text


class EvidenceRequest(FindingRecord):
    question: Text
    reason: Text
    sources: list[Text] = Field(min_length=1, max_length=8)
    expected_information: Text
    acceptance_condition: Text


class Finding(FindingRecord):
    conclusion: Conclusion
    claims: list[Claim] = Field(default_factory=list, max_length=8)
    evidence: list[Citation] = Field(default_factory=list, max_length=24)
    counter_evidence: list[CounterEvidence] = Field(default_factory=list, max_length=8)
    missing_evidence: list[Text] = Field(default_factory=list, max_length=8)
    investigation_request: EvidenceRequest | None = None
    confidence: Literal["LOW", "MEDIUM", "HIGH"] | None = None


class FindingSubmission(FindingRecord):
    request_id: UUID
    challenge_id: UUID
    event_finding: Finding


class Dependency(FindingRecord):
    resource: ResourceIdentity
    field: Text


class DependencyEvidence(FindingRecord):
    graph_complete: bool
    field: Text
    required_source_value: JsonValue
    active_links: list[Dependency] = Field(max_length=8)
    inactive_links: list[Dependency] = Field(max_length=8)


class EvidenceBinding(FindingRecord):
    schema_version: Literal["event-finding-v1"]
    task_id: UUID
    environment_id: str
    capture_ref: UUID
    operation_fingerprint: str
    start_cursor: int
    upper_cursor: int
    event_id: UUID
    event_digest: str
    observed_at: AwareDatetime
    source_type: Source
    fact: dict[str, JsonValue]


class Adjudication(FindingRecord):
    protocol: Literal["event-finding-v1"] = PROTOCOL
    policy: Literal["registered-dependency-v1"] = POLICY
    submitted: Conclusion
    adopted: Literal["RELEVANT", "IRRELEVANT"] | None = None
    reasons: list[str]
    verified_artifacts: dict[UUID, str] = Field(default_factory=dict)
    plan_conflict: bool = False
    unsupported_claims: list[str] = Field(default_factory=list)


class Attestation(FindingRecord):
    snapshot_id: UUID
    window_hash: str
    decision_ref: UUID
    verified_artifacts: dict[UUID, str]


def fragment_at(fact, field):
    """Return a JSON value at a dot-separated object/array path."""
    value = fact
    for part in field.split("."):
        if isinstance(value, dict) and part in value:
            value = value[part]
        elif (
            isinstance(value, list)
            and part.isascii()
            and part.isdecimal()
            and len(part) < 4
        ):
            value = value[int(part)]
        else:
            raise KeyError(field)
    return value


def adjudicate(
    finding: Finding,
    window: EventReview,
    artifacts: dict[UUID, EvidenceBinding],
    read_digests: dict[UUID, str],
    expected_digests: dict[UUID, str],
) -> Adjudication:
    """Check structured assertions against registered observations, without interpreting prose."""
    result = Adjudication(submitted=finding.conclusion, reasons=[])
    claims = {claim.claim_id: claim for claim in finding.claims}
    if len(claims) != len(finding.claims):
        result.reasons.append("DUPLICATE_CLAIM")
    unknown = {
        c.event_id for c in window.classifications if c.classification == "UNKNOWN"
    }
    quoted = set()
    for citation in finding.evidence:
        ref = citation.artifact_id
        artifact = artifacts.get(ref)
        claim = claims.get(citation.claim_id)
        if (
            artifact is None
            or ref not in expected_digests
            or read_digests.get(ref) != expected_digests[ref]
            or citation.source_type != artifact.source_type
            or citation.event_id != artifact.event_id
            or citation.event_id not in unknown
            or claim is None
            or citation.event_id not in claim.related_event_ids
            or ref not in claim.evidence_refs
        ):
            result.reasons.append("UNBOUND_OR_UNREAD_CITATION")
            continue
        try:
            actual = fragment_at(artifact.fact, citation.field)
        except (KeyError, IndexError):
            result.reasons.append("INVALID_EVIDENCE_FIELD")
            continue
        if type(actual) is not type(citation.fragment) or actual != citation.fragment:
            result.reasons.append("EVIDENCE_FRAGMENT_MISMATCH")
            continue
        quoted.add((ref, citation.field, citation.claim_id))
        result.verified_artifacts[ref] = expected_digests[ref]
    for claim in finding.claims:
        if (
            set(claim.evidence_refs)
            != {ref for ref, _, claim_id in quoted if claim_id == claim.claim_id}
            or not set(claim.related_event_ids) <= unknown
        ):
            result.unsupported_claims.append(claim.claim_id)
    if result.unsupported_claims:
        result.reasons.append("UNSUPPORTED_CLAIMS")
    for counter in finding.counter_evidence:
        if not any(
            (ref, field) == (counter.artifact_id, counter.field)
            for ref, field, _ in quoted
        ):
            result.reasons.append("UNVERIFIED_COUNTEREVIDENCE")
    if finding.conclusion == "INSUFFICIENT":
        result.reasons.append(
            "INVESTIGATION_FOLLOWUP_REQUIRED"
            if finding.investigation_request and finding.missing_evidence
            else "INVESTIGATION_FOLLOWUP_INVALID"
        )
        return result
    if (
        finding.missing_evidence
        or finding.investigation_request
        or any(c.disposition == "UNRESOLVED" for c in finding.counter_evidence)
    ):
        result.reasons.append("UNRESOLVED_EVIDENCE")
    if set(result.verified_artifacts) != set(artifacts) or set(artifacts) != set(
        expected_digests
    ):
        result.reasons.append("REQUIRED_EVIDENCE_OMITTED")
    derived = {}
    plan_conflicts = []
    for event_id in sorted(unknown):
        reason, relevant, plan_conflict = _event_assertion(
            event_id, window, artifacts, claims, quoted, finding
        )
        if reason:
            result.reasons.append(reason)
        else:
            derived[event_id] = relevant
            plan_conflicts.append(plan_conflict)
    if derived and finding.conclusion != (
        "RELEVANT" if any(derived.values()) else "IRRELEVANT"
    ):
        result.reasons.append("CONCLUSION_CONTRADICTS_OBSERVATIONS")
    if not result.reasons and unknown and set(derived) == unknown:
        result.adopted = finding.conclusion
        result.plan_conflict = any(plan_conflicts)
        result.reasons.append("BOUND_EVENT_AND_DEPENDENCY_EVIDENCE_VERIFIED")
    return result


def _event_assertion(event_id, window, artifacts, claims, quoted, finding):
    event = next(row for row in window.events if row.event_id == event_id)
    raw = [
        ref
        for ref, item in artifacts.items()
        if item.event_id == event_id and item.source_type == "EVENT"
    ]
    topology = [
        (ref, item)
        for ref, item in artifacts.items()
        if item.event_id == event_id and item.source_type == "DEPENDENCY"
    ]
    if len(raw) != 1 or len(topology) != 1:
        return "REQUIRED_EVENT_OR_TOPOLOGY_MISSING", False, False
    ref, item = topology[0]
    try:
        graph = DependencyEvidence.model_validate(item.fact)
    except ValidationError:
        return "INVALID_TOPOLOGY_EVIDENCE", False, False
    if (
        not graph.graph_complete
        or event.changed_fields != [graph.field]
        or any(
            link.resource.environment_id != item.environment_id
            for link in graph.active_links + graph.inactive_links
        )
        or any(link in graph.active_links for link in graph.inactive_links)
    ):
        return "TOPOLOGY_INCOMPLETE_OR_CONTRADICTORY", False, False
    watched = {
        (rule.resource, field) for rule in window.rules for field in rule.watched_fields
    }
    relevant = any(
        (link.resource, link.field) in watched for link in graph.active_links
    )
    if not any(event_id in claim.related_event_ids for claim in claims.values()):
        return "UNKNOWN_EVENT_NOT_ADDRESSED", False, False
    for claim in claims.values():
        if event_id not in claim.related_event_ids:
            continue
        if claim.assessment != ("RELEVANT" if relevant else "IRRELEVANT"):
            return "CLAIM_CONTRADICTS_OBSERVATIONS", False, False
        if (
            (raw[0], f"after_state.{graph.field}", claim.claim_id) not in quoted
            or (ref, "graph_complete", claim.claim_id) not in quoted
            or (ref, "active_links", claim.claim_id) not in quoted
            or relevant
            and (ref, "required_source_value", claim.claim_id) not in quoted
        ):
            return "DECISIVE_FIELDS_NOT_CITED", False, False
        if graph.inactive_links and (
            (ref, "inactive_links", claim.claim_id) not in quoted
            or not any(
                c.artifact_id == ref
                and c.field == "inactive_links"
                and c.disposition == "RESOLVED"
                for c in finding.counter_evidence
            )
        ):
            return "COUNTEREVIDENCE_OMITTED", False, False
    return (
        None,
        relevant,
        relevant and event.after_state[graph.field] != graph.required_source_value,
    )
