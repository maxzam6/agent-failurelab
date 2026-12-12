"""Register authority capabilities from the Sandbox scenario and coverage inventory."""

from collections.abc import Iterable
from typing import cast

from pydantic import JsonValue

from runtime.authority import (
    AuthorityDecision,
    Capability,
    Criticality,
    Effect,
    EffectContract,
    EffectField,
    OperationProposal,
    Resource,
    ResourceIdentity,
    ResourceRegistry,
    ValidatedParameters,
    WriteRule,
)
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
)
from sandbox.events import (
    BROKER_PARTITION,
    COVERAGE,
    DEPLOYMENT,
    OFFSET,
    PROCESS,
    PROJECT,
)
from sandbox.operations import BusinessRequest, CanaryBusinessRequest
from sandbox.scenario import BROKER, ORDER_API

ROLLBACK = "ROLLBACK_DEPLOYMENT"
READ_STATE = "READ_STATE"
CANARY_RESTORE_CONTRACT = (
    "sandbox.diagnostic-canary-restore",
    "2",
    RESTORE_CANARY_COLLECTION,
)


CANARY_PAUSE_CONTRACT = (
    "sandbox.diagnostic-canary-pause",
    "2",
    PAUSE_CANARY_COLLECTION,
)
CANARY_CONTRACTS = {
    RESTORE_CANARY_COLLECTION: CANARY_RESTORE_CONTRACT,
    PAUSE_CANARY_COLLECTION: CANARY_PAUSE_CONTRACT,
}


def is_canary_autonomous_decision(decision: AuthorityDecision) -> bool:
    contract = decision.effect_contract
    return bool(
        contract
        and (contract.contract_id, contract.version, contract.operation)
        == CANARY_CONTRACTS.get(contract.operation)
        and contract.reversible is True
        and (contract.target.resource_type, contract.target.resource_id)
        == CANARY_STATE[:2]
        and decision.target == contract.target
        and decision.operation == contract.operation
        and decision.risk == "R1"
        and decision.access == "WRITE"
        and decision.required_authorization == "POLICY"
        and decision.disposition == "ELIGIBLE"
        and decision.contract_status == "MATCHED"
    )


_CRITICALITY: dict[str, Criticality] = {
    "DEPLOYMENT": "IMPORTANT",
    "CONSUMER": "IMPORTANT",
    "CONSUMER_GROUP": "IMPORTANT",
    "PROJECTION": "CRITICAL",
    "BROKER_PARTITION": "CRITICAL",
    "POD": "IMPORTANT",
    "DATABASE": "CRITICAL",
    "SERVICE": "IMPORTANT",
}


def _validate_rollback(proposal: OperationProposal) -> ValidatedParameters:
    fields = {"expected_current_version", "expected_generation", "target_version"}
    if proposal.parameters.keys() != fields:
        raise ValueError("Expected version, generation and target version")
    request = BusinessRequest.model_validate(
        {
            **proposal.parameters,
            "environment_id": proposal.target.environment_id,
            "resource_id": proposal.target.resource_id,
            "action": proposal.operation,
        }
    )
    if request.expected_current_version != "v2" or request.target_version != "v1":
        raise ValueError("Only v2 to v1 is registered")
    return ValidatedParameters(
        cast(dict[str, JsonValue], request.model_dump(include=fields)),
        request.fingerprint(),
    )


def _resource(environment: str, kind: str, identifier: str) -> ResourceIdentity:
    return ResourceIdentity(
        environment_id=environment, resource_type=kind, resource_id=identifier
    )


def _rollback(environment: str) -> WriteRule:
    target = _resource(environment, *DEPLOYMENT[:2])
    contract = EffectContract(
        contract_id="sandbox.consumer-rollback",
        version="1",
        operation=ROLLBACK,
        target=target,
        reversible=False,
        effects=(
            Effect(
                kind="DIRECT_CHANGE",
                resource=target,
                fields=(
                    EffectField(
                        name="deployment_id",
                        constraint="EQUALS",
                        terminal_value="consumer-v1",
                    ),
                    EffectField(
                        name="version", constraint="EQUALS", terminal_value="v1"
                    ),
                    EffectField(
                        name="generation", constraint="EXPECTED_GENERATION_PLUS_ONE"
                    ),
                ),
            ),
            Effect(
                kind="EXPECTED_DOWNSTREAM_EFFECT",
                resource=_resource(environment, *PROCESS[:2]),
                fields=(
                    EffectField(
                        name="health", constraint="EQUALS", terminal_value="HEALTHY"
                    ),
                ),
            ),
            Effect(
                kind="EXPECTED_DOWNSTREAM_EFFECT",
                resource=_resource(environment, *OFFSET[:2]),
                fields=(
                    EffectField(name="offset", constraint="INCREASES"),
                    EffectField(name="lag", constraint="DECREASES"),
                ),
            ),
            Effect(
                kind="EXPECTED_DOWNSTREAM_EFFECT",
                resource=_resource(environment, *PROJECT[:2]),
                fields=(
                    EffectField(
                        name="health", constraint="EQUALS", terminal_value="HEALTHY"
                    ),
                    EffectField(name="projection_offset", constraint="INCREASES"),
                ),
            ),
        ),
    )
    return WriteRule(contract, _validate_rollback)


def _validate_canary(proposal: OperationProposal) -> ValidatedParameters:
    if set(proposal.parameters) != {"expected_generation"}:
        raise ValueError("Expected the canary generation")
    request = CanaryBusinessRequest.model_validate(
        {
            "environment_id": proposal.target.environment_id,
            "resource_id": proposal.target.resource_id,
            "action": proposal.operation,
            **proposal.parameters,
        }
    )
    return ValidatedParameters(
        {"expected_generation": request.expected_generation}, request.fingerprint()
    )


def _canary_contract(target: ResourceIdentity, *, restore: bool) -> WriteRule:
    action = RESTORE_CANARY_COLLECTION if restore else PAUSE_CANARY_COLLECTION
    contract = EffectContract(
        contract_id="sandbox.diagnostic-canary-restore"
        if restore
        else "sandbox.diagnostic-canary-pause",
        version="2",
        operation=action,
        target=target,
        reversible=True,
        effects=(
            Effect(
                kind="DIRECT_CHANGE",
                resource=target,
                fields=(
                    EffectField(
                        name="collection_enabled",
                        constraint="EQUALS",
                        terminal_value=restore,
                    ),
                    EffectField(
                        name="generation", constraint="EXPECTED_GENERATION_PLUS_ONE"
                    ),
                    EffectField(
                        name="pause_reason",
                        constraint="EQUALS",
                        terminal_value="NONE" if restore else "COMPENSATION",
                    ),
                ),
            ),
        ),
    )
    return WriteRule(contract, _validate_canary)


def sandbox_resource_registry(
    environments: Iterable[str], *, autonomous_canary: bool = False
) -> ResourceRegistry:
    resources = []
    rules = []
    readable = {DEPLOYMENT, PROCESS, OFFSET, PROJECT, BROKER_PARTITION}
    for environment in environments:
        for observation, _, coverage in COVERAGE:
            kind, identifier, _ = observation
            operations = (
                [Capability(operation=READ_STATE, access="READ")]
                if observation in readable
                else []
            )
            if observation == DEPLOYMENT:
                operations.append(Capability(operation=ROLLBACK, access="WRITE"))
            resources.append(
                Resource(
                    identity=_resource(environment, kind, identifier),
                    criticality=_CRITICALITY[kind],
                    supported_operations=tuple(operations),
                    observation_coverage=coverage,
                )
            )
        for identifier in (ORDER_API, BROKER):
            resources.append(
                Resource(
                    identity=_resource(environment, "SERVICE", identifier),
                    criticality="IMPORTANT",
                    supported_operations=(
                        Capability(operation=READ_STATE, access="READ"),
                    ),
                    observation_coverage="NOT_INSTRUMENTED",
                )
            )
        rules.append(_rollback(environment))
        if autonomous_canary:
            target = _resource(environment, *CANARY_STATE[:2])
            resources.append(
                Resource(
                    identity=target,
                    criticality="LOW",
                    supported_operations=(
                        Capability(operation=READ_STATE, access="READ"),
                        Capability(operation=RESTORE_CANARY_COLLECTION, access="WRITE"),
                        Capability(operation=PAUSE_CANARY_COLLECTION, access="WRITE"),
                    ),
                    observation_coverage="COMPLETE_WITHIN_CONTRACT",
                )
            )
            rules.extend(
                (
                    _canary_contract(target, restore=True),
                    _canary_contract(target, restore=False),
                )
            )
    return ResourceRegistry(resources, rules)
