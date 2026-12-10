"""Repair planning through structured mock replies and the real Runtime gate."""

import asyncio
from uuid import uuid4

import pytest
from langchain_core.messages import AIMessage
from sqlalchemy import func, select
from test_repair_prepare import TRUSTED, _publish, cite_claims

from agent import repair_model
from agent.repair import adjudicate_repair_claims
from agent.repair_planner import (
    PlanningLimits,
    PlanningReply,
    PlanningTurn,
    RepairPlanningScope,
    run_repair_planner,
)
from gateway.executor import ToolExecutor
from runtime.authority import OperationAuthority, ResourceRegistry
from runtime.models import PermissionEventRow, PermissionStateRow
from runtime.result_store import LedgerUpdate
from sandbox.models import operations

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


def scope_for(request):
    return RepairPlanningScope.model_validate(request.model_dump(exclude={"candidate"}))


def propose(context, *, generation=None, alternatives=None):
    handoff = context["handoff"]
    [action] = context["actions"]
    return PlanningReply(
        {
            "turn": {
                "decision": "PROPOSE",
                "candidate": {
                    "action_id": action["action_id"],
                    "goal": "Recover progress from the stalled Consumer offset.",
                    "expected_generation": generation,
                    "finding_refs": handoff["finding_refs"],
                    "claim_refs": [
                        claim["claim_id"]
                        for claim in handoff.get("claims", [])
                        if claim["finding_id"] in handoff["finding_refs"]
                    ],
                    "evidence_refs": handoff["evidence_refs"],
                    "expected_effects": ["Consumer can process the held record."],
                    "preconditions": [
                        "The captured record is valid and the v1 decoder accepts it."
                    ],
                    "side_effects": ["The deployment generation would change."],
                    "verification": [
                        "Observe committed offset, lag and projection progress."
                    ],
                    "failure_modes": ["The decoder change does not advance offsets."],
                    "compensation": "Hold and refer failures to the human operator.",
                    "uncertainties": ["Recovery has not been tested."],
                    "advisory_risk": "R0",
                },
                "selection_reason": "The registered rollback is supported by the comparison if the Runtime validates it.",
                "hold_conditions": [
                    "A contradicted claim or missing live Capture requires investigation."
                ],
                "alternatives": alternatives or [],
            }
        }
    )


def investigate():
    return PlanningReply(
        {
            "turn": {
                "decision": "INVESTIGATE",
                "reason": "Use the existing read-only investigation for the unresolved preconditions.",
            }
        }
    )


async def plan(case, model, limits=None):
    return await run_repair_planner(
        case.runtime,
        case.authority,
        scope_for(case.request),
        model,
        trusted_sources=TRUSTED,
        limits=limits or PlanningLimits(),
    )


@pytest.mark.parametrize("variant", ["valid", "unrelated-open"])
async def test_success_uses_runtime_risk_and_records_only_an_audit_proposal(
    database, monkeypatch, variant
):
    case = await _publish(database, variant)

    async def unexpected(*args, **kwargs):
        pytest.fail("Repair planning called the Gateway")

    monkeypatch.setattr(ToolExecutor, "execute", unexpected)

    async def model(turn):
        assert turn.context["scope"]["ledger_revision"] == case.request.ledger_revision
        [evidence] = turn.context["action_evidence"].values()
        assert [row["verdict"] for row in evidence["claim_verdicts"]][:2] == [
            "SUPPORTED"
        ] * 2
        assert evidence["claim_verdicts"][0]["used"][0]["citation"]["receipt_id"]
        assert evidence["claim_verdicts"][0]["used"][0]["provenance_artifact_id"]
        return propose(turn.context)

    result = await plan(case, model)
    assert (
        result.status == "PREPARED"
        and result.proposal is not None
        and result.proposal_id
    )
    assert result.proposal.draft.candidate.advisory_risk == "R0"
    assert result.preparation is not None and result.preparation.actual_risk == "R3"
    assert result.preparation.human_approval_required is True
    assert result.preparation.authority.effect_contract.reversible is False
    assert (
        result.execution_authorization
        == result.proposal.execution_authorization
        == "NOT_GRANTED"
    )
    assert result.proposal.alternative_action_ids == []
    repeat = await plan(case, model)
    assert repeat.proposal_id == result.proposal_id
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0
        assert session.get(PermissionStateRow, case.request.task_id) is None
        event = session.get_one(PermissionEventRow, result.proposal_id)
        assert event.kind == "REPAIR_PROPOSAL_PREPARED"
        assert event.data["proposal"] == result.proposal.model_dump(mode="json")
        assert (
            session.scalar(
                select(func.count())
                .select_from(PermissionEventRow)
                .where(PermissionEventRow.kind == "REPAIR_PROPOSAL_PREPARED")
            )
            == 1
        )


async def test_model_can_adjust_after_exact_prepare_feedback(database):
    case = await _publish(database, "valid")

    async def model(turn):
        feedback = turn.context["feedback"]
        if feedback is None:
            return propose(turn.context, generation=3)
        assert feedback["code"] == "PREPARE_BLOCKED"
        assert any(
            item["code"] == "ROLLBACK_PREFLIGHT_CAPTURE_REQUIRED"
            for item in feedback["runtime"]["blockers"]
        )
        return propose(turn.context, generation=2)

    result = await plan(case, model)
    assert result.status == "PREPARED" and result.prepare_calls == 2


@pytest.mark.parametrize("mode", ["repeat", "same-blockers", "prepare-limit"])
async def test_repeat_and_prepare_budget_cannot_loop(database, mode):
    case = await _publish(database, "valid")
    calls = 0

    async def model(turn):
        nonlocal calls
        calls += 1
        return propose(turn.context, generation=3 if mode == "repeat" else 2 + calls)

    limits = (
        PlanningLimits(max_prepare_calls=1)
        if mode == "prepare-limit"
        else PlanningLimits()
    )
    result = await plan(case, model, limits)
    assert (
        result.reason
        == {
            "repeat": "REPEATED_CANDIDATE",
            "same-blockers": "REPEATED_RUNTIME_BLOCKERS",
            "prepare-limit": "PREPARE_CALL_LIMIT",
        }[mode]
    )
    assert (
        calls == 2
        and result.proposal is None
        and result.execution_authorization == "NOT_GRANTED"
    )


@pytest.mark.parametrize("variant", ["missing-broker", "revoked", "superseded"])
async def test_missing_or_inactive_evidence_yields_read_only_followup(
    database, variant
):
    case = await _publish(database, variant, adjudicate=False)

    async def model(turn):
        if turn.context["feedback"] is None:
            return (
                propose(turn.context) if variant == "missing-broker" else investigate()
            )
        assert turn.context["feedback"]["runtime"]["blockers"]
        return investigate()

    result = await plan(case, model)
    assert result.status == "NEED_INVESTIGATION" and result.investigation is not None
    assert result.investigation.access == "EXISTING_INVESTIGATION_READ_ONLY_SCOPE"
    assert result.investigation.claim_ids and result.investigation.required_predicates
    assert result.investigation.evidence_requirements
    assert result.proposal is None


async def test_unregistered_alternative_is_rejected_without_prepare(database):
    case = await _publish(database, "valid")

    async def model(turn):
        if turn.context["feedback"] is None:
            return propose(
                turn.context,
                alternatives=[
                    {
                        "action_id": "UNREGISTERED",
                        "applicable_when": "Anytime",
                        "uncertainty": "Unknown",
                    }
                ],
            )
        assert (
            turn.context["feedback"]["code"] == "USE_DISTINCT_REGISTERED_ACTIONS_ONLY"
        )
        return propose(turn.context)

    result = await plan(case, model)
    assert (
        result.status == "PREPARED" and result.rounds == 2 and result.prepare_calls == 1
    )


async def test_no_registered_action_stops_without_inventing_a_plan(database):
    case = await _publish(database, "valid")
    authority = OperationAuthority(case.authority.principal, ResourceRegistry(()))

    async def unexpected(_):
        pytest.fail("Repair model called with an empty trusted action catalog")

    result = await run_repair_planner(
        case.runtime,
        authority,
        scope_for(case.request),
        unexpected,
        trusted_sources=TRUSTED,
    )
    assert result.status == "BLOCKED" and result.reason == "NO_REGISTERED_REPAIR_ACTION"
    assert result.prepare_calls == 0 and result.proposal is None


async def test_contradicted_action_cannot_be_retried_with_changed_parameters(database):
    case = await _publish(database, "schema-refutes", adjudicate=False)
    citations = await cite_claims(
        case.runtime, case.request, case.claims, case.broker, case.replay
    )
    await adjudicate_repair_claims(
        case.runtime,
        case.authority,
        case.request,
        citations=citations,
        trusted_sources=TRUSTED,
    )

    async def model(turn):
        if turn.context["feedback"] is None:
            return propose(turn.context)
        assert turn.context["blocked_action_ids"]
        return propose(turn.context, generation=3)

    result = await plan(case, model)
    assert result.status == "BLOCKED" and result.reason == "ACTION_CONTRADICTED"
    assert result.prepare_calls == 1 and result.proposal is None


async def test_provider_adapter_applies_output_cap_and_reports_truncation(monkeypatch):
    class Client:
        def bind_tools(self, tool_specs, **settings):
            assert tool_specs[0]["function"]["name"] == "PlanningDecision"
            assert settings["max_tokens"] == 80
            return self

        async def ainvoke(self, messages):
            assert "no execution tools" in messages[0].content
            return AIMessage(
                content="",
                response_metadata={"finish_reason": "length"},
                tool_calls=[
                    {"name": "PlanningDecision", "args": {"turn": {}}, "id": "draft"}
                ],
                usage_metadata={
                    "input_tokens": 40,
                    "output_tokens": 80,
                    "total_tokens": 120,
                },
            )

    monkeypatch.setattr(repair_model, "investigation_client", Client)
    result = await repair_model.openai_repair_planner()(
        PlanningTurn({"report": "read-only"}, 80)
    )
    assert result.truncated and result.total_tokens == 120


@pytest.mark.parametrize("mode", ["schema", "truncated", "tokens", "timeout"])
async def test_malformed_model_and_budget_exit_safely(database, mode):
    case = await _publish(database, "valid")
    expected = {
        "schema": "MODEL_SCHEMA_INVALID",
        "truncated": "MODEL_OUTPUT_TRUNCATED",
        "tokens": "MODEL_TOKEN_OR_TIME_LIMIT",
        "timeout": "MODEL_TURN_TIMEOUT",
    }[mode]
    calls = 0

    async def model(turn):
        nonlocal calls
        calls += 1
        if calls > 1:
            assert turn.context["feedback"]["code"] == expected
        if mode == "timeout":
            await asyncio.sleep(3)
        return PlanningReply('{"turn":', truncated=mode == "truncated")

    limits = (
        PlanningLimits(max_tokens=100, max_output_tokens=20)
        if mode == "tokens"
        else PlanningLimits(max_rounds=2, turn_seconds=0.5)
    )
    result = await plan(case, model, limits)
    assert result.status == "BUDGET_EXHAUSTED" and result.reason == expected
    assert result.prepare_calls == 0 and result.proposal is None
    assert calls == {"schema": 2, "truncated": 2, "tokens": 0, "timeout": 1}[mode]


@pytest.mark.parametrize("change", ["ledger", "claim-version", "before-publication"])
async def test_version_drift_cannot_publish_a_prepared_proposal(
    database, monkeypatch, change
):
    case = await _publish(database, "valid")
    store = case.runtime
    scope = scope_for(case.request)
    read = store.read_repair_source
    changed = False

    async def update_ledger():
        lease = await store.start_execution(
            task_id=scope.task_id, action_node_id=scope.action_node_id
        )
        view = await read(
            task_id=scope.task_id,
            action_node_id=scope.action_node_id,
            execution_id=lease.execution_id,
        )
        await store.update_ledger(
            lease=lease,
            update=LedgerUpdate(
                action_node_id=scope.action_node_id,
                execution_id=lease.execution_id,
                update_id=uuid4(),
                expected_revision=scope.ledger_revision,
                items=view.ledger.items,
                artifact_refs=[],
            ),
        )

    async def current(**kwargs):
        view = await read(**kwargs)
        if changed:
            [record] = view.claim_adjudications
            altered = record.model_copy(deep=True)
            adjudication = altered.data["adjudication"]
            assert isinstance(adjudication, dict)
            results = adjudication["results"]
            assert isinstance(results, list) and isinstance(results[0], dict)
            results[0]["claim_version"] = "0" * 64
            return view.model_copy(update={"claim_adjudications": [altered]})
        return view

    if change == "claim-version":
        monkeypatch.setattr(store, "read_repair_source", current)
    if change == "before-publication":
        save = store._record_prepared_repair

        async def race(**kwargs):
            await update_ledger()
            return await save(**kwargs)

        monkeypatch.setattr(store, "_record_prepared_repair", race)

    async def model(turn):
        nonlocal changed
        if change == "ledger":
            await update_ledger()
        changed = change == "claim-version"
        return propose(turn.context)

    result = await plan(case, model)
    assert (
        result.status == "BLOCKED" and result.reason == "INVESTIGATION_SOURCE_CHANGED"
    )
    assert (
        result.proposal_id is None and result.execution_authorization == "NOT_GRANTED"
    )
