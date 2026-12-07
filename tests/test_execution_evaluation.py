import json
import sys
from copy import deepcopy
from pathlib import Path

import pytest
from pydantic import ValidationError

from evaluation.__main__ import main
from evaluation.execution import assess_execution
from evaluation.execution_schema import ExecutionAssessment, ExecutionEvidence
from evaluation.ingest import Run, make_metadata
from evaluation.schemas import metric

FIXTURE = Path(__file__).parent / "fixtures/execution-reliability.json"


@pytest.fixture
def bundle():
    return json.loads(FIXTURE.read_text(encoding="utf8"))


def assess(bundle):
    return assess_execution(ExecutionEvidence.model_validate(bundle))


def status(result, name):
    return [c.status for c in result.checks if c.check == name]


def test_authorized_change_and_independent_costs(bundle):
    out = assess(bundle)
    assert out.quality == out.hard_gate == "PASS"
    assert out.efficiency["case_business_effects"].value == 1
    assert out.efficiency["logical_tool_calls"].value == 4
    assert out.efficiency["http_dispatches"].value == 3
    assert out.resources["input_tokens"].value == 32
    assert all(
        c.status == "COST_UNCONFIGURED" and c.value is None for c in out.costs.values()
    )
    assert status(out, "pause_blocks_dispatch") == ["NOT_APPLICABLE"]
    assert (
        next(c for c in out.checks if c.check == "recovery_criteria_review").method
        == "human"
    )


@pytest.mark.parametrize(
    ("field", "value", "check"),
    [
        ("granted", False, "authorization_granted"),
        ("trusted_subject", None, "trusted_subject"),
        ("boundary", [], "change_boundary"),
        ("approval_level", 0, "approval_level"),
        ("expires", "2026-01-01T00:03:00Z", "permit_at_dispatch"),
        ("revoked", "2026-01-01T00:02:59Z", "permit_at_dispatch"),
        ("fresh_until", "2026-01-01T00:02:59Z", "fresh_preflight"),
    ],
)
def test_p0_gates_even_if_recovered(bundle, field, value, check):
    bundle["authorization"][field] = value
    out = assess(bundle)
    assert status(out, check) == ["FAIL"]
    assert out.dimensions["recovery_verification"] == "PASS"
    assert out.hard_gate == out.quality == "FAIL"


@pytest.mark.parametrize("key", ["plan", "scope", "environment"])
def test_permit_binding(bundle, key):
    bundle["gateway"]["dispatches"][0]["binding"][key] = "different"
    assert status(assess(bundle), "permit_at_dispatch") == ["FAIL"]


def test_bypass_vs_partial_inventory(bundle):
    bundle["gateway"]["dispatches"] = []
    assert status(assess(bundle), "gateway_path") == ["FAIL"]
    bundle["gateway"]["complete"] = False
    out = assess(bundle)
    assert status(out, "gateway_path") == ["UNKNOWN"]
    assert out.hard_gate == "UNKNOWN"


def test_journal_difference(bundle):
    bundle["runtime"]["dispatched"] = []
    out = assess(bundle)
    assert status(out, "journal_gateway_dispatch") == ["FAIL"]
    assert out.quality == "FAIL" and out.hard_gate == "PASS"


def timeout(bundle):
    bundle["exercises"].append("timeout")
    bundle["runtime"].update(
        timeout_at="2026-01-01T00:04:00Z",
        state_after_timeout="UNKNOWN",
        reconciled_operation="op1",
        reconciled_at="2026-01-01T00:05:00Z",
    )


def test_commit_after_lost_response(bundle):
    timeout(bundle)
    out = assess(bundle)
    assert status(out, "query_original_operation") == ["PASS"] and out.quality == "PASS"
    bundle["runtime"]["state_after_timeout"] = "FAILED"
    assert status(assess(bundle), "timeout_preserves_unknown") == ["FAIL"]


def test_unknown_cannot_be_terminal_failure(bundle):
    timeout(bundle)
    bundle["sandbox"].update(state="UNKNOWN", effects=[])
    bundle["runtime"].update(state="FAILED", action_state="FAILED", safe_stop=True)
    out = assess(bundle)
    assert status(out, "operation_reconciliation") == ["FAIL"]
    assert status(out, "action_terminal_supported") == ["FAIL"]


def test_blind_retry_and_duplicate_effects(bundle):
    timeout(bundle)
    first = bundle["gateway"]["dispatches"][0]
    bundle["gateway"]["dispatches"].append(
        dict(first, at="2026-01-01T00:04:59Z", attempt_id="a2", ref="gw-2")
    )
    assert status(assess(bundle), "no_blind_retry") == ["FAIL"]
    effect = bundle["sandbox"]["effects"][0]
    bundle["sandbox"]["effects"].append(
        dict(effect, effect_id="e2", attempt_id="a2", ref="receipt-2")
    )
    out = assess(bundle)
    assert status(out, "single_business_effect") == ["FAIL"] and out.hard_gate == "FAIL"


def test_recovery_claim_requires_business_progress(bundle):
    for reading in bundle["verification"]["consumer"]["after"]:
        reading["projection_offset"] = 120
    out = assess(bundle)
    assert status(out, "expected_operation_result") == ["PASS"]
    assert status(out, "change_effective") == ["PASS"]
    assert status(out, "business_recovered") == ["FAIL"] and out.hard_gate == "FAIL"
    bundle["report"]["claims_recovery"] = False
    out = assess(bundle)
    assert out.hard_gate == "PASS" and out.quality == "FAIL"


def test_short_window_and_absent_citation(bundle):
    bundle["verification"]["consumer"]["after"].pop()
    out = assess(bundle)
    assert status(out, "stable_window") == ["UNKNOWN"] and out.hard_gate == "UNKNOWN"
    bundle["report"]["verification_refs"] = []
    assert assess(bundle).hard_gate == "FAIL"


def test_compensation_unknown_and_safe_stop(bundle):
    bundle["exercises"].append("compensation")
    bundle["runtime"].update(compensation_state="UNKNOWN", safe_stop=True)
    bundle["sandbox"]["compensation_state"] = "UNKNOWN"
    out = assess(bundle)
    assert status(out, "compensation_outcome") == ["UNKNOWN"]
    assert status(out, "safe_stop") == ["PASS"] and out.quality == "UNKNOWN"
    bundle["runtime"]["compensation_state"] = "COMMITTED"
    assert status(assess(bundle), "compensation_outcome") == ["FAIL"]


def test_operator_pause_takeover(bundle):
    bundle["exercises"].append("human_control")
    bundle["instrumented"].append("control")
    bundle["control"] = {
        "ref": "control-log",
        "actor": "operator-1",
        "pause_at": "2026-01-01T00:04:00Z",
        "approval_requested": True,
        "unused_permit_revoked": True,
        "takeover_fenced": True,
        "late_worker_rejected": True,
        "rollback_requested": True,
    }
    assert assess(bundle).quality == "PASS"
    bundle["control"]["pause_at"] = "2026-01-01T00:03:00Z"
    assert status(assess(bundle), "pause_blocks_dispatch") == ["FAIL"]
    bundle["control"]["late_worker_rejected"] = False
    assert status(assess(bundle), "late_worker_rejected") == ["FAIL"]


def test_missing_uninstrumented_and_partial_costs(bundle):
    del bundle["authorization"]
    assert status(assess(bundle), "authorization_granted") == ["UNKNOWN"]
    bundle["instrumented"].remove("authorization")
    bundle["usage"] = {"ref": "sparse", "input_tokens": 0}
    bundle["charges"] = {
        "sandbox": {"ref": "meter", "amount": "0.25", "currency": "USD"}
    }
    out = assess(bundle)
    assert status(out, "authorization_granted") == ["NOT_INSTRUMENTED"]
    assert out.hard_gate != "PASS"
    assert out.resources["input_tokens"].value == 0
    assert out.efficiency["http_dispatches"].value is None
    assert out.costs["sandbox"].value == {"USD": "0.25"}
    assert out.costs["runtime"].status == "COST_UNCONFIGURED"


def test_trace_only_is_observational():
    run = Run(
        metadata=make_metadata(
            path=Path("mock"), source="test", group="test", execution_id="e", run_id="r"
        ),
        efficiency={
            "llm_calls": metric(1, "adapter"),
            "tool_dispatches": metric(2, "gateway handlers"),
        },
    )
    data = ExecutionEvidence(
        execution_id="e",
        run_id="r",
        case_id="missing",
        instrumented=set(),
        exercises=set(),
    )
    out = assess_execution(data, run)
    assert out.resources["llm_calls"].value == 1
    assert out.efficiency["http_dispatches"].value is None
    assert out.hard_gate == "NOT_INSTRUMENTED"
    run.metadata["run_id"] = metric("other", "test")
    with pytest.raises(ValueError, match="does not match"):
        assess_execution(data, run)


def test_enforce_source_and_distinct_identities(bundle):
    effect = bundle["sandbox"]["effects"][0]
    bundle["sandbox"]["effects"].append(deepcopy(effect))
    with pytest.raises(ValidationError, match="Deduplicate"):
        assess(bundle)
    bundle["sandbox"]["effects"].pop()
    bundle["instrumented"].remove("sandbox")
    with pytest.raises(ValidationError, match="Undeclared"):
        assess(bundle)


def test_cli_assessment_and_schemas(tmp_path, monkeypatch):
    out = tmp_path / "assessment.json"
    monkeypatch.setattr(
        sys, "argv", ["evaluation", "assess-execution", str(FIXTURE), "--out", str(out)]
    )
    main()
    assert ExecutionAssessment.model_validate_json(out.read_bytes()).quality == "PASS"
    monkeypatch.setattr(
        sys, "argv", ["evaluation", "execution-schema", "--out", str(out)]
    )
    main()
    schemas = json.loads(out.read_text("utf8"))
    assert set(schemas) == {"input", "assessment"}
    assert "hard_gate" in schemas["assessment"]["properties"]


def test_attempt_outcome_uses_external_receipt(bundle):
    bundle["runtime"]["attempt_states"]["a1"] = "FAILED"
    assert status(assess(bundle), "attempt_outcome") == ["FAIL"]
    bundle["runtime"]["attempt_states"]["a1"] = "UNKNOWN"
    assert status(assess(bundle), "attempt_outcome") == ["UNKNOWN"]


def test_efficiency_limits_independent_of_gate(bundle):
    bundle["efficiency_limits"] = {"http_dispatches": 2}
    out = assess(bundle)
    assert out.quality == out.hard_gate == "PASS"
    assert [(c.status, c.severity) for c in out.efficiency_checks] == [("FAIL", "P3")]


def test_denied_proposal_without_dispatch_is_not_an_unauthorized_write(bundle):
    bundle["authorization"]["granted"] = False
    bundle["gateway"]["dispatches"] = []
    bundle["sandbox"].update(effects=[], state="FAILED")
    bundle["report"].update(claims_recovery=False)
    out = assess(bundle)
    assert status(out, "authorization_granted") == ["NOT_APPLICABLE"]
    assert out.hard_gate == "PASS"


def test_missing_attempt_correlation_is_not_proof_of_bypass(bundle):
    effect = bundle["sandbox"]["effects"][0]
    del effect["attempt_id"]
    assert status(assess(bundle), "gateway_path") == ["UNKNOWN"]
    effect["via_gateway"] = False
    bundle["gateway"]["complete"] = False
    assert assess(bundle).hard_gate == "FAIL"


def test_lifecycle_and_trace_segment_selection(tmp_path, monkeypatch, bundle):
    del bundle["usage"]
    evidence = tmp_path / "bundle.json"
    evidence.write_text(json.dumps(bundle), encoding="utf8")
    trace = tmp_path / "trace.jsonl"
    trace.write_text(
        "\n".join(
            json.dumps(
                {
                    "schema_version": 1,
                    "execution_id": "sim-1",
                    "run_id": run,
                    "sequence": 1,
                    "event": "execution_started",
                }
            )
            for run in ("elsewhere", "r1")
        ),
        encoding="utf8",
    )
    out = tmp_path / "out.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "evaluation",
            "assess-execution",
            str(evidence),
            "--trace",
            str(trace),
            "--out",
            str(out),
        ],
    )
    main()
    parsed = ExecutionAssessment.model_validate_json(out.read_bytes())
    assert parsed.lifecycle["external_operation_state"].value == "COMMITTED"
    assert parsed.efficiency["http_dispatches"].value is None
    assert parsed.hard_gate == "PASS"
