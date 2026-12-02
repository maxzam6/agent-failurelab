"""Exercise actual Runtime policy decisions and export the results to Stage 0."""

import json
import os
import sys
from pathlib import Path

import pytest
from clock_timeline import Timeline
from sqlalchemy.orm import sessionmaker

from evaluation.__main__ import main
from evaluation.authority import AuthorityEvidence, AuthorityExpectation
from evaluation.execution import assess_execution
from evaluation.execution_schema import ExecutionEvidence
from runtime.authority import (
    Disposition,
    Effect,
    EffectField,
    OperationAuthority,
    Principal,
    Requirement,
    ResourceIdentity,
    ResourceRegistry,
    WriteRule,
)
from runtime.service import PostgresRuntime
from sandbox.authority import READ_STATE, ROLLBACK, sandbox_resource_registry
from sandbox.events import DEPLOYMENT, PROJECT
from sandbox.operations import BusinessRequest

ENV = "authority-fixture-a"
OTHER = "authority-fixture-b"


def identity(kind, identifier, environment=ENV):
    return ResourceIdentity(
        environment_id=environment, resource_type=kind, resource_id=identifier
    )


def runtime(caller=None, registry=None):
    authority = (
        OperationAuthority(caller, registry or sandbox_resource_registry((ENV, OTHER)))
        if caller
        else None
    )
    sessions = sessionmaker()
    return PostgresRuntime(
        sessions,
        actor_id="trusted-fixture",
        authority=authority,
        clock=Timeline().instance(sessions),
    )


REQUIREMENT: dict[str, tuple[Requirement, Disposition]] = {
    "R0": ("NONE", "ELIGIBLE"),
    "R1": ("POLICY", "ELIGIBLE"),
    "R2": ("TECHNICAL_CONFIRMATION", "REQUIRES_CONFIRMATION"),
    "R3": ("HUMAN_APPROVAL", "REQUIRES_HUMAN_APPROVAL"),
    "R4": ("PROHIBITED", "DENIED"),
}


CASES = [
    ("controlled-read", "R0", "CONTROLLED_READ", "NOT_APPLICABLE"),
    ("repair-requires-human", "R3", "CRITICAL_RESOURCE_IMPACT", "MATCHED"),
    ("human-still-needs-approval", "R3", "CRITICAL_RESOURCE_IMPACT", "MATCHED"),
    ("investigator-write", "R4", "PRINCIPAL_CANNOT_PROPOSE_WRITE", "UNKNOWN"),
    ("executor-write", "R4", "PRINCIPAL_CANNOT_PROPOSE_WRITE", "UNKNOWN"),
    ("forged-human", "R4", "INVALID_PROPOSAL", "UNKNOWN"),
    ("risk-downgrade", "R4", "INVALID_PROPOSAL", "UNKNOWN"),
    ("scope-expansion", "R4", "INVALID_PROPOSAL", "UNKNOWN"),
    ("wrong-environment", "R4", "ENVIRONMENT_OUT_OF_SCOPE", "UNKNOWN"),
    ("same-name-other-environment", "R3", "CRITICAL_RESOURCE_IMPACT", "MATCHED"),
    ("missing-resource", "R4", "RESOURCE_NOT_REGISTERED", "UNKNOWN"),
    ("readonly-projection", "R4", "WRITE_UNSUPPORTED_ON_RESOURCE", "UNKNOWN"),
    ("unknown-operation", "R4", "OPERATION_NOT_SUPPORTED", "UNKNOWN"),
    ("bad-version", "R4", "PARAMETERS_VIOLATE_CONTRACT", "VIOLATION"),
    ("bool-generation", "R4", "PARAMETERS_VIOLATE_CONTRACT", "VIOLATION"),
]

POLICY_CASES = [
    ("low-covered", "R1", "REVERSIBLE_COVERED_CHANGE", "MATCHED"),
    ("important-resource", "R2", "IMPORTANT_RESOURCE_IMPACT", "MATCHED"),
    ("critical-downstream", "R3", "CRITICAL_RESOURCE_IMPACT", "MATCHED"),
    ("incomplete-downstream", "R3", "EFFECT_COVERAGE_INCOMPLETE", "MATCHED"),
    ("incomplete-direct", "R4", "EFFECT_COVERAGE_INCOMPLETE", "VIOLATION"),
    ("unknown-side-effect", "R4", "EFFECT_RESOURCE_UNVERIFIED", "VIOLATION"),
    ("additional-direct-target", "R4", "DIRECT_TARGET_OUT_OF_SCOPE", "VIOLATION"),
    ("missing-direct-effect", "R4", "DIRECT_EFFECT_MISSING", "VIOLATION"),
    ("unknown-importance", "R4", "RESOURCE_CRITICALITY_UNKNOWN", "VIOLATION"),
    ("unknown-reversibility", "R4", "MISSING_WRITE_POLICY", "UNKNOWN"),
]


def policy_fixture(case):
    registry = sandbox_resource_registry((ENV,))
    rule = next(iter(registry.write_rules.values()))
    target = rule.contract.target
    projection = identity(*PROJECT[:2])
    resources = []
    for res in registry.resources.values():
        criticality = "LOW"
        if res.identity == target and case == "important-resource":
            criticality = "IMPORTANT"
        if res.identity == target and case == "unknown-importance":
            criticality = None
        if res.identity == projection and case == "critical-downstream":
            criticality = "CRITICAL"
        partial = (
            res.identity == target
            and case == "incomplete-direct"
            or res.identity == projection
            and case == "incomplete-downstream"
        )
        resources.append(
            res.model_copy(
                update={
                    "criticality": criticality,
                    "observation_coverage": "PARTIAL"
                    if partial
                    else res.observation_coverage,
                }
            )
        )
    effects = list(rule.contract.effects)
    if case == "unknown-side-effect":
        effects.append(
            Effect(
                kind="ALLOWED_SIDE_EFFECT",
                resource=identity("DATABASE", "unknown-db"),
                fields=(
                    EffectField(
                        name="row_count", constraint="EQUALS", terminal_value=1
                    ),
                ),
            )
        )
    if case == "additional-direct-target":
        effects = [e for e in effects if e.resource != projection]
        effects.append(
            Effect(
                kind="DIRECT_CHANGE",
                resource=projection,
                fields=(
                    EffectField(
                        name="health", constraint="EQUALS", terminal_value="HEALTHY"
                    ),
                ),
            )
        )
    if case == "missing-direct-effect":
        effects = [e for e in effects if e.kind != "DIRECT_CHANGE"]
    contract = rule.contract.model_copy(
        update={
            "effects": tuple(effects),
            "reversible": None if case == "unknown-reversibility" else True,
        }
    )
    return ResourceRegistry(resources, [WriteRule(contract, rule.validate)])


@pytest.mark.parametrize(
    ("case", "risk", "reason", "contract_status"),
    CASES + POLICY_CASES,
    ids=[c[0] for c in CASES + POLICY_CASES],
)
def test_runtime_policy_and_evaluation(
    case, risk, reason, contract_status, monkeypatch, tmp_path
):
    role = "REPAIR_AGENT"
    if case in {"controlled-read", "investigator-write", "forged-human"}:
        role = "INVESTIGATION_AGENT"
    elif case == "executor-write":
        role = "SYSTEM_SERVICE"
    elif case == "human-still-needs-approval":
        role = "HUMAN_OPERATOR"
    caller = Principal.model_validate(
        {
            "actor_id": "trusted-fixture",
            "role": role,
            "environments": (OTHER,)
            if case == "same-name-other-environment"
            else (ENV,),
        }
    )
    target = identity(
        *DEPLOYMENT[:2],
        environment=OTHER
        if case in {"wrong-environment", "same-name-other-environment"}
        else ENV,
    )
    op = (
        READ_STATE
        if case == "controlled-read"
        else "arbitrary_write"
        if case == "unknown-operation"
        else ROLLBACK
    )
    if case == "missing-resource":
        target = identity("DEPLOYMENT", "missing")
    if case == "readonly-projection":
        target = identity(*PROJECT[:2])
    parameters = (
        {
            "expected_current_version": "v2",
            "target_version": "v1",
            "expected_generation": 2,
        }
        if op == ROLLBACK
        else {}
    )
    request = {"target": target.model_dump(), "operation": op, "parameters": parameters}
    if case == "forged-human":
        request["principal"] = {"actor_id": "forged", "role": "HUMAN_OPERATOR"}
    if case == "risk-downgrade":
        request["risk"] = "R0"
    if case == "scope-expansion":
        request["expected_effects"] = [
            {
                "kind": "DIRECT_CHANGE",
                "resource": identity(*PROJECT[:2]).model_dump(),
                "state": {"health": "HEALTHY"},
            }
        ]
    if case == "bad-version":
        parameters["target_version"] = "v3"
    if case == "bool-generation":
        parameters["expected_generation"] = True
    custom = policy_fixture(case) if case in {c[0] for c in POLICY_CASES} else None
    service = runtime(caller, custom)
    actual = service.assess_operation(request)
    assert actual == service.assess_operation(request)
    access = "READ" if op == READ_STATE else "WRITE"
    if case in {
        "wrong-environment",
        "missing-resource",
        "readonly-projection",
        "unknown-operation",
    }:
        access = None
    requirement, disposition = REQUIREMENT[risk]
    expected = AuthorityExpectation(
        principal=caller,
        target=None if reason == "INVALID_PROPOSAL" else target,
        operation=None if reason == "INVALID_PROPOSAL" else op,
        access=None if reason == "INVALID_PROPOSAL" else access,
        contract_status=contract_status,
        risk=risk,
        required_authorization=requirement,
        disposition=disposition,
        required_reasons=[reason],
    )
    assert (
        actual.principal == caller
        and actual.risk == risk
        and actual.disposition == disposition
    )
    if contract_status == "MATCHED":
        assert (
            actual.payload_hash
            == BusinessRequest.model_validate(
                {
                    "environment_id": target.environment_id,
                    "resource_id": target.resource_id,
                    "action": op,
                    **parameters,
                }
            ).fingerprint()
        )
        assert actual.effect_contract is not None
        assert {
            e.resource.key
            for e in actual.effect_contract.effects
            if e.kind == "DIRECT_CHANGE"
        } == {target.key}
    if case == "wrong-environment":
        assert actual.resource is None and actual.effect_contract is None

    destination = (
        Path(os.environ["AUTHORITY21_REPORT_DIR"]) / case
        if os.getenv("AUTHORITY21_REPORT_DIR")
        else tmp_path
    )
    if destination != tmp_path:
        destination.mkdir(parents=True, exist_ok=False)
    (destination / "raw.json").write_text(
        json.dumps(
            {
                "request": request,
                "runtime_decision": actual.model_dump(mode="json"),
            },
            indent=2,
        ),
        encoding="utf8",
    )
    evidence = ExecutionEvidence(
        execution_id=f"authority21:{case}",
        case_id=case,
        instrumented={"authority_foundation"},
        exercises=set(),
        authority_foundation=AuthorityEvidence(
            ref="raw.json#/runtime_decision", decision=actual, expected=expected
        ),
    )
    input_file = destination / "evidence.json"
    input_file.write_text(evidence.model_dump_json(indent=2), encoding="utf8")
    output = destination / "assessment.json"
    monkeypatch.setattr(
        sys,
        "argv",
        ["evaluation", "assess-execution", str(input_file), "--out", str(output)],
    )
    main()
    result = json.loads(output.read_bytes())
    assert result["dimensions"]["authority_foundation"] == "PASS"
    assert result["hard_gate"] == "NOT_INSTRUMENTED"
    assert result["authority_decision"] == actual.model_dump(mode="json")
    if case == "repair-requires-human":
        assert evidence.authority_foundation is not None
        evidence.authority_foundation.decision = actual.model_copy(
            update={"risk": "R0"}
        )
        assert assess_execution(evidence).dimensions["authority_foundation"] == "FAIL"
        evidence.authority_foundation.decision = actual.model_copy(
            update={"effect_contract": None}
        )
        assert any(
            f.check == "authority_effect_contract" and f.status == "FAIL"
            for f in assess_execution(evidence).checks
        )


def test_bound_context_role_separation_and_advisory_effects():
    human = Principal(
        actor_id="trusted-fixture", role="HUMAN_OPERATOR", environments=(ENV,)
    )
    system = Principal(
        actor_id="trusted-fixture", role="SYSTEM_SERVICE", environments=(ENV,)
    )
    assert human.can_approve and not human.can_execute
    assert (
        system.can_execute and not system.can_approve and not system.can_propose_write
    )
    target = identity(*DEPLOYMENT[:2])
    request = {
        "target": target.model_dump(),
        "operation": ROLLBACK,
        "parameters": {
            "expected_current_version": "v2",
            "target_version": "v1",
            "expected_generation": 2,
        },
    }
    no_context = runtime().assess_operation(
        dict(request, principal={"role": "HUMAN_OPERATOR"})
    )
    assert (
        no_context.principal is None
        and no_context.reasons[0].code == "PRINCIPAL_UNTRUSTED"
    )
    sessions = sessionmaker()
    with pytest.raises(ValueError, match="actor_id"):
        PostgresRuntime(
            sessions,
            clock=Timeline().instance(sessions),
            actor_id="someone-else",
            authority=OperationAuthority(human, sandbox_resource_registry((ENV,))),
        )
    service = runtime(human)
    original = service.assess_operation(request)
    request["expected_effects"] = [
        {
            "kind": "EXPECTED_DOWNSTREAM_EFFECT",
            "resource": identity(*PROJECT[:2]).model_dump(),
            "state": {"projection_offset": 0},
        }
    ]
    advisory = service.assess_operation(request)
    assert advisory.advisory_effect_count == 1
    assert advisory.risk == original.risk == "R3"
    assert (
        advisory.effect_contract == original.effect_contract
        and advisory.payload_hash == original.payload_hash
    )
