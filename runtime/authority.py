"""Stage 2.1 policy assessment bound to a trusted Runtime caller."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from runtime.effects import EffectKind

Id = Annotated[str, Field(min_length=1, max_length=160)]
Role = Literal[
    "INVESTIGATION_AGENT", "REPAIR_AGENT", "HUMAN_OPERATOR", "SYSTEM_SERVICE"
]
Risk = Literal["R0", "R1", "R2", "R3", "R4"]
Requirement = Literal[
    "NONE", "POLICY", "TECHNICAL_CONFIRMATION", "HUMAN_APPROVAL", "PROHIBITED"
]
Disposition = Literal[
    "ELIGIBLE", "REQUIRES_CONFIRMATION", "REQUIRES_HUMAN_APPROVAL", "DENIED"
]
ContractStatus = Literal["MATCHED", "VIOLATION", "UNKNOWN", "NOT_APPLICABLE"]
Coverage = Literal["COMPLETE_WITHIN_CONTRACT", "PARTIAL", "NOT_INSTRUMENTED"]
Criticality = Literal["LOW", "IMPORTANT", "CRITICAL"]
Access = Literal["READ", "WRITE"]
Scalar = str | int | bool | None
POLICY_VERSION = "authority-2.1"


class AuthorityRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Principal(AuthorityRecord):
    actor_id: Id
    role: Role
    environments: tuple[Id, ...]

    @property
    def can_propose_write(self) -> bool:
        return self.role in {"REPAIR_AGENT", "HUMAN_OPERATOR"}

    @property
    def can_approve(self) -> bool:
        return self.role == "HUMAN_OPERATOR"

    @property
    def can_execute(self) -> bool:
        return self.role == "SYSTEM_SERVICE"


class ResourceIdentity(AuthorityRecord):
    environment_id: Id
    resource_type: Id
    resource_id: Id

    @property
    def key(self) -> tuple[str, str, str]:
        return self.environment_id, self.resource_type, self.resource_id


class Capability(AuthorityRecord):
    operation: Id
    access: Access


class Resource(AuthorityRecord):
    identity: ResourceIdentity
    criticality: Criticality | None
    supported_operations: tuple[Capability, ...]
    observation_coverage: Coverage


class EffectField(AuthorityRecord):
    name: Id
    constraint: Literal[
        "EQUALS", "INCREASES", "DECREASES", "EXPECTED_GENERATION_PLUS_ONE"
    ]
    terminal_value: Scalar = None


class Effect(AuthorityRecord):
    kind: EffectKind
    resource: ResourceIdentity
    fields: tuple[EffectField, ...]


class EffectContract(AuthorityRecord):
    contract_id: Id
    version: Id
    operation: Id
    target: ResourceIdentity
    reversible: bool | None
    effects: tuple[Effect, ...]


class AdvisoryEffect(AuthorityRecord):
    kind: Literal["EXPECTED_DOWNSTREAM_EFFECT"]
    resource: ResourceIdentity
    state: dict[str, JsonValue]


class OperationProposal(AuthorityRecord):
    target: ResourceIdentity
    operation: Id
    parameters: dict[str, JsonValue] = Field(default_factory=dict)
    expected_effects: list[AdvisoryEffect] = Field(default_factory=list)


class Reason(AuthorityRecord):
    code: str
    resource: ResourceIdentity | None = None
    effect_kind: EffectKind | None = None


class AuthorityDecision(AuthorityRecord):
    policy_version: Literal["authority-2.1"] = POLICY_VERSION
    principal: Principal | None
    target: ResourceIdentity | None = None
    resource: Resource | None = None
    operation: str | None = None
    access: Access | None = None
    effect_contract: EffectContract | None = None
    contract_status: ContractStatus = "UNKNOWN"
    normalized_parameters: dict[str, JsonValue] | None = None
    payload_hash: str | None = None
    advisory_effect_count: int = 0
    risk: Risk
    required_authorization: Requirement
    disposition: Disposition
    reasons: tuple[Reason, ...]


@dataclass(frozen=True)
class ValidatedParameters:
    values: dict[str, JsonValue]
    payload_hash: str


@dataclass(frozen=True)
class WriteRule:
    contract: EffectContract
    validate: Callable[[OperationProposal], ValidatedParameters]


class ResourceRegistry:
    def __init__(self, resources: Iterable[Resource], rules: Iterable[WriteRule] = ()):
        entries = {}
        for resource in resources:
            if resource.identity.key in entries:
                raise ValueError("Duplicate resource identity")
            names = [c.operation for c in resource.supported_operations]
            if len(names) != len(set(names)):
                raise ValueError("Ambiguous operation capability")
            entries[resource.identity.key] = resource
        writes = {}
        for rule in rules:
            key = rule.contract.target.key, rule.contract.operation
            if key in writes:
                raise ValueError("Duplicate write rule")
            writes[key] = rule
        self.resources = MappingProxyType(entries)
        self.write_rules = MappingProxyType(writes)

    def get(self, identity: ResourceIdentity) -> Resource | None:
        return self.resources.get(identity.key)


def untrusted_decision() -> AuthorityDecision:
    return AuthorityDecision(
        principal=None,
        risk="R4",
        required_authorization="PROHIBITED",
        disposition="DENIED",
        reasons=(Reason(code="PRINCIPAL_UNTRUSTED"),),
    )


@dataclass(frozen=True)
class OperationAuthority:
    principal: Principal
    registry: ResourceRegistry

    def assess(self, payload: object) -> AuthorityDecision:
        try:
            proposal = OperationProposal.model_validate(payload)
        except ValidationError:
            return AuthorityDecision(
                principal=self.principal,
                risk="R4",
                required_authorization="PROHIBITED",
                disposition="DENIED",
                reasons=(Reason(code="INVALID_PROPOSAL"),),
            )

        target = proposal.target
        environment_allowed = target.environment_id in self.principal.environments
        resource = self.registry.get(target) if environment_allowed else None
        capability = (
            next(
                (
                    c
                    for c in resource.supported_operations
                    if c.operation == proposal.operation
                ),
                None,
            )
            if resource
            else None
        )
        access = capability.access if capability else None
        rule = self.registry.write_rules.get((target.key, proposal.operation))
        contract = rule.contract if access == "WRITE" and rule else None
        reasons: list[Reason] = []

        def decision(
            risk: Risk,
            requirement: Requirement,
            disposition: Disposition,
            status: ContractStatus,
            parameters: ValidatedParameters | None = None,
        ) -> AuthorityDecision:
            return AuthorityDecision(
                principal=self.principal,
                target=target,
                resource=resource,
                operation=proposal.operation,
                access=access,
                effect_contract=contract,
                contract_status=status,
                advisory_effect_count=len(proposal.expected_effects),
                normalized_parameters=parameters.values if parameters else None,
                payload_hash=parameters.payload_hash if parameters else None,
                risk=risk,
                required_authorization=requirement,
                disposition=disposition,
                reasons=tuple(reasons),
            )

        def deny(code: str, status: ContractStatus = "UNKNOWN") -> AuthorityDecision:
            reasons.append(Reason(code=code, resource=target))
            return decision("R4", "PROHIBITED", "DENIED", status)

        if not environment_allowed:
            return deny("ENVIRONMENT_OUT_OF_SCOPE")
        if resource is None:
            return deny("RESOURCE_NOT_REGISTERED")
        if capability is None:
            registered_write = any(
                op == proposal.operation for _, op in self.registry.write_rules
            )
            return deny(
                "WRITE_UNSUPPORTED_ON_RESOURCE"
                if registered_write
                else "OPERATION_NOT_SUPPORTED"
            )
        if access == "READ":
            if proposal.parameters or proposal.expected_effects:
                return deny("READ_PAYLOAD_NOT_SUPPORTED", "NOT_APPLICABLE")
            reasons.append(Reason(code="CONTROLLED_READ", resource=target))
            return decision("R0", "NONE", "ELIGIBLE", "NOT_APPLICABLE")
        if not self.principal.can_propose_write:
            return deny("PRINCIPAL_CANNOT_PROPOSE_WRITE")
        if rule is None or contract is None or contract.reversible is None:
            return deny("MISSING_WRITE_POLICY")
        try:
            parameters = rule.validate(proposal)
        except ValueError:
            return deny("PARAMETERS_VIOLATE_CONTRACT", "VIOLATION")

        if not contract.effects or not any(
            e.kind == "DIRECT_CHANGE" for e in contract.effects
        ):
            return deny("DIRECT_EFFECT_MISSING", "VIOLATION")
        risk: Risk = "R1"
        ranks: tuple[Risk, ...] = ("R0", "R1", "R2", "R3", "R4")

        def limit(minimum: Risk, code: str, effect: Effect | None = None) -> None:
            nonlocal risk
            if ranks.index(minimum) > ranks.index(risk):
                risk = minimum
            reasons.append(
                Reason(
                    code=code,
                    resource=effect.resource if effect else target,
                    effect_kind=effect.kind if effect else None,
                )
            )

        if not contract.reversible:
            limit("R3", "IRREVERSIBLE_OPERATION")
        fields: set[tuple[str, str, str, str]] = set()
        for effect in contract.effects:
            affected = self.registry.get(effect.resource)
            field_keys = {(*effect.resource.key, field.name) for field in effect.fields}
            if (
                not field_keys
                or len(field_keys) != len(effect.fields)
                or fields & field_keys
            ):
                return deny("EFFECT_FIELDS_INVALID", "VIOLATION")
            fields.update(field_keys)
            if (
                affected is None
                or effect.resource.environment_id != target.environment_id
            ):
                limit("R4", "EFFECT_RESOURCE_UNVERIFIED", effect)
                continue
            if effect.kind == "DIRECT_CHANGE" and effect.resource != target:
                limit("R4", "DIRECT_TARGET_OUT_OF_SCOPE", effect)
                continue
            if affected.criticality is None:
                limit("R4", "RESOURCE_CRITICALITY_UNKNOWN", effect)
            elif affected.criticality == "CRITICAL":
                limit("R3", "CRITICAL_RESOURCE_IMPACT", effect)
            elif affected.criticality == "IMPORTANT":
                limit("R2", "IMPORTANT_RESOURCE_IMPACT", effect)
            if affected.observation_coverage != "COMPLETE_WITHIN_CONTRACT":
                minimum = "R4" if effect.kind == "DIRECT_CHANGE" else "R3"
                limit(minimum, "EFFECT_COVERAGE_INCOMPLETE", effect)

        if risk == "R4":
            return decision(risk, "PROHIBITED", "DENIED", "VIOLATION")
        if risk == "R3":
            return decision(
                risk, "HUMAN_APPROVAL", "REQUIRES_HUMAN_APPROVAL", "MATCHED", parameters
            )
        if risk == "R2":
            return decision(
                risk,
                "TECHNICAL_CONFIRMATION",
                "REQUIRES_CONFIRMATION",
                "MATCHED",
                parameters,
            )
        reasons.append(Reason(code="REVERSIBLE_COVERED_CHANGE", resource=target))
        return decision(risk, "POLICY", "ELIGIBLE", "MATCHED", parameters)
