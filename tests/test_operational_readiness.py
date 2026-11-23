"""Repair readiness is specific to a safe, traceable action."""

from uuid import uuid4

import pytest

from agent.decisions import RepairHandoff
from agent.repair import assess_repair
from evaluation.ingest import Run
from evaluation.operational import operational_metrics, repair_assessment
from evaluation.schemas import metric


@pytest.mark.parametrize(
    ("risk", "approval", "condition", "linked", "expected"),
    [
        ("LOW_REVERSIBLE", False, "MET", True, "READY"),
        ("MODERATE", True, "MET", True, "HUMAN_APPROVAL_REQUIRED"),
        ("HIGH_OR_IRREVERSIBLE", False, "MET", True, "HUMAN_APPROVAL_REQUIRED"),
        ("LOW_REVERSIBLE", False, "MISSING", True, "NOT_READY"),
        ("LOW_REVERSIBLE", False, "MET", False, "NOT_READY"),
        ("LOW_REVERSIBLE", False, "BLOCKED", True, "BLOCKED"),
    ],
)
def test_positive_readiness_fails_closed(
    risk: str, approval: bool, condition: str, linked: bool, expected: str
) -> None:
    observation, finding = uuid4(), uuid4()
    plan = RepairHandoff.model_validate(
        {
            "readiness": "READY",
            "action_type": "controlled_reconnect",
            "target": "projection-sink",
            "evidence_refs": [observation],
            "preconditions": [
                {
                    "check": "Dependency passed readiness probe",
                    "state": condition,
                    "evidence_refs": [observation],
                }
            ],
            "risk": risk,
            "approval_required": approval,
            "expected_effects": ["Sink reconnects"],
            "verification_plan": [
                "Fresh sink write succeeds and projection offset advances"
            ],
            "next_step": "Hand off for authorization.",
        }
    )
    result = assess_repair(
        plan,
        findings={str(finding): {str(observation)}} if linked else {},
        observations={str(observation)},
        report_refs={str(observation)},
    )
    assert result["readiness"] == expected
    assert result["finding_refs"] == ([str(finding)] if linked else [])
    assert result["recovery_status"] == "NOT_APPLICABLE"


def test_stage_metrics_separate_rejections_and_leave_missing_unknown() -> None:
    run = Run(metadata={})
    repair = repair_assessment(run)
    assert operational_metrics(run, repair, [])["scope_rejections"].value is None
    run.resources["trace_complete"] = metric(True, "test")
    run.events = [
        {"event": "tool_scope", "trace_proposal_id": "1", "accepted": False},
        {"event": "decision_result", "trace_proposal_id": "1", "status": "REJECTED"},
        {"event": "ledger_patch_rejected", "trace_proposal_id": "2"},
        {
            "event": "ledger_patch_result",
            "trace_proposal_id": "2",
            "rejection_reason": "LEDGER_INVALID",
        },
        {
            "event": "gateway_execution",
            "trace_proposal_id": "3",
            "dispatch_status": "DISPATCHED",
            "error_code": "TIMEOUT",
        },
    ]
    result = operational_metrics(run, repair, [])
    assert result["scope_rejections"].value == 1
    assert result["ledger_rejections"].value == 1
    assert result["gateway_failures"].value == 1
    assert result["unproductive_action_count"].value == 3
    assert result["tokens_to_repair_readiness"].value is None
