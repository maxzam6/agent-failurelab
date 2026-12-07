"""Register authority capabilities from the Sandbox scenario and coverage inventory."""

from collections.abc import Iterable
from typing import cast

from pydantic import JsonValue

from runtime.authority import (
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
from sandbox.events import (
    BROKER_PARTITION,
    COVERAGE,
    DEPLOYMENT,
    OFFSET,
    PROCESS,
    PROJECT,
)
from sandbox.operations import BusinessRequest
from sandbox.scenario import BROKER, ORDER_API

ROLLBACK = "ROLLBACK_DEPLOYMENT"
READ_STATE = "READ_STATE"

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


def sandbox_resource_registry(environments: Iterable[str]) -> ResourceRegistry:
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
    return ResourceRegistry(resources, rules)
