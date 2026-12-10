import json
from pathlib import Path

from agent.model_context import model_context
from agent.review_constraints import ReviewConstraints
from agent.review_context import build, decision_state, timeline


def test_primary_golden():
    fixture = json.loads(
        (Path(__file__).parent / "fixtures/primary-context-m22.json").read_text(
            encoding="utf8"
        )
    )
    assert model_context(fixture["input"]) == fixture["expected"]
    assert model_context(
        fixture["input"] | {"reviewer_feedback": {"constraints": []}}
    ) == fixture["expected"] | {"reviewer_feedback": {"constraints": []}}


def test_full_index_and_relations():
    entries = [{"artifact_refs": [str(i)], "description": "read"} for i in range(42)]
    ctx = {
        "ledger": {"items": [{"item_id": "f", "artifact_refs": ["0"]}]},
        "budget": {},
        "investigation_progress": {},
    }
    view = build(ctx, entries, [], {"type": "COMPLETE"}, {})
    assert len(view["evidence"]) == 42 and view["evidence"]["0"]["findings"] == ["f"]
    assert view["manifest"]["omitted_details"]["0"] == "NOT_RECORDED"
    assert all(e["type"] == "DERIVED_FROM" for e in view["relations"])
    assert view["manifest"]["action_history_coverage"] == "PARTIAL"


def test_constraints():
    c = ReviewConstraints()
    proposal = {
        "type": "CALL_TOOL",
        "tool_name": "query_service_logs",
        "arguments": {"service_id": "a", "start": "yesterday"},
    }
    c.register(
        [
            {
                "type": "NO_REPEAT_WITHOUT_NEW_EVIDENCE",
                "reason": "same window",
                "evidence_refs": [],
            }
        ],
        "r",
        proposal,
        {"a"},
    )
    assert c.check(proposal, {"a"})
    assert not c.check(proposal | {"arguments": {"service_id": "b"}}, {"a"})
    assert not c.check(proposal, {"a", "b"})
    c.register(
        [
            {
                "type": "MUST_CONSIDER_EVIDENCE",
                "reason": "counterexample",
                "evidence_refs": ["a"],
            }
        ],
        "r",
        proposal,
        {"a"},
    )
    assert c.check({"type": "COMPLETE"}, {"a"})
    assert not c.check(
        {
            "type": "COMPLETE",
            "evidence_responses": [
                {"evidence_id": "a", "reason": "different partition"}
            ],
        },
        {"a"},
    )


def test_disposition_and_timeline():
    assert decision_state(
        {"type": "COMPLETE", "repair": {"readiness": "NOT_READY"}}
    ) == {
        "disposition": "DIAGNOSIS_ONLY",
        "repair_readiness": "NOT_READY",
        "proposal_valid": True,
        "recovery_verification": "NOT_STARTED",
    }
    assert not decision_state({"type": "COMPLETE", "disposition": "REPAIR_READY"})[
        "proposal_valid"
    ]
    rows = timeline(
        [
            {
                "event": "model_response",
                "sequence": 1,
                "turn": 1,
                "candidates": [{"action_type": "CALL_TOOL"}],
            },
            {"event": "tool_cache", "sequence": 2, "turn": 1, "status": "HIT"},
        ]
    )
    assert [r["kind"] for r in rows] == ["proposal", "tool_cache"]


async def exercise_idempotency(monkeypatch):
    from unittest.mock import AsyncMock

    from agent.reviewer import Reviewer

    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    monkeypatch.delenv("REVIEWER_MAX_CALLS", raising=False)
    answer = json.dumps(
        {
            "verdict": "APPROVE",
            "rationale": "ok",
            "concerns": [],
            "required_changes": [],
            "suggestions": [],
        }
    )
    client = AsyncMock(return_value=(answer, {}))
    r = Reviewer(invoke=client)
    for key in ("1", "1", "2", "3"):
        await r.inspect(
            {
                "proposal": {"type": "COMPLETE"},
                "review_event_id": key,
                "evidence": {},
                "remaining": {"seconds": 30},
            },
            "closure",
            lambda *a, **kw: None,
        )
    assert client.await_count == 3
    other = Reviewer(invoke=client)
    other.restore(json.loads(json.dumps(r.snapshot())))
    assert (
        await other.inspect({"review_event_id": "1"}, "closure", lambda *a, **kw: None)
    )[0] == "APPROVE"
    assert client.await_count == 3


def test_idempotent_default_budget(monkeypatch):
    import asyncio

    asyncio.run(exercise_idempotency(monkeypatch))


def test_historical_projection_guidance_and_tools():
    import hashlib

    from agent.decisions import ClosingEnvelope, DecisionEnvelope
    from agent.model import _decision_tool

    f = json.loads(
        (Path(__file__).parent / "fixtures/primary-context-m22.json").read_text(
            encoding="utf8"
        )
    )

    def digest(obj):
        return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()

    assert (
        digest(model_context(f["representative"]["input"]))
        == f["representative"]["expected_digest"]
    )
    for name in ("investigator", "operational"):
        path = Path(__file__).parents[1] / "agent" / "prompts" / f"{name}.md"
        assert (
            hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
            == f[name + "_guidance"]
        )
    for name, env in (("tools", DecisionEnvelope), ("closing", ClosingEnvelope)):
        assert digest(_decision_tool(env)) == f[name + "_digest"]


def test_health_rechecks_and_normalized_page():
    from agent.review_constraints import fingerprint

    p = {
        "type": "CALL_TOOL",
        "tool_name": "get_deployment_history",
        "arguments": {"service_id": "s"},
    }
    assert fingerprint(p) == fingerprint(
        p | {"arguments": {"service_id": "s", "limit": 20}}
    )
    health = p | {"tool_name": "get_service_health"}
    c = ReviewConstraints()
    c.register(
        [
            {
                "type": "NO_REPEAT_WITHOUT_NEW_EVIDENCE",
                "reason": "recheck",
                "evidence_refs": [],
            }
        ],
        "r",
        health,
        {},
    )
    assert not c.check(health, {})


def test_review_ready_requires_scope_and_mitigation():
    repair = {
        "readiness": "READY",
        "risk": "LOW_REVERSIBLE",
        "approval_required": False,
        "action_type": "bounded reconnect",
        "target": "sink",
        "evidence_refs": ["a"],
        "preconditions": [{"state": "MET", "evidence_refs": ["a"]}],
        "verification_plan": ["fresh write"],
        "expected_effects": ["reconnect"],
    }
    p = {
        "type": "COMPLETE",
        "repair": repair,
        "disposition": "REPAIR_READY",
        "operation_scope": "one sink",
        "mitigation": "restore previous connection",
    }
    assert decision_state(p)["proposal_valid"]
    assert decision_state(p)["recovery_verification"] == "NOT_STARTED"
    assert not decision_state(p | {"mitigation": None})["proposal_valid"]
    assert not decision_state(p | {"disposition": "DIAGNOSIS_ONLY"})["proposal_valid"]


def test_conflict_is_a_review_opinion():
    from agent.reviewer import Assessment

    opinion = Assessment(
        status="POTENTIAL",
        description="time mismatch",
        relation="REFUTES",
        evidence_refs=["a"],
    )
    assert opinion.status == "POTENTIAL"
