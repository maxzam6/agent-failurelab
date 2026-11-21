import json
from pathlib import Path

import pytest

from evaluation.assessment import assess
from evaluation.benchmark import load_scenario
from evaluation.ingest import load_history, load_trace
from evaluation.report import compare, markdown
from evaluation.schemas import Pricing, Review


def _trace(path: Path, *, partial: bool = False) -> Path:
    observation = {
        "service_id": "order-event-consumer",
        "items": [{"log_id": "sample-check", "error_code": "PARSER_COMPARISON"}],
    }
    events = [
        (
            "execution_started",
            {
                "scenario_label": "version_regression",
                "model": "fake",
                "commit_sha": "12345",
                "budget": {"llm_turns": 5},
            },
        ),
        ("model_request", {"model": "fake"}),
        (
            "provider_response_raw",
            {"usage": {"prompt_tokens": 100, "provider_field": "retained"}},
        ),
        (
            "model_response",
            {
                "candidates": [
                    {"action_type": "CALL_TOOL", "disposition": "accepted"},
                    {"action_type": "CALL_TOOL", "disposition": "discarded"},
                    {"action_type": "YIELD", "disposition": "discarded"},
                ],
                "usage": {
                    "input_tokens": 100,
                    "output_tokens": 20,
                    "total_tokens": 120,
                    "input_token_details": {"cache_read": 40},
                    "output_token_details": {"reasoning": 8},
                },
                "request_latency_ms": 250,
            },
        ),
        ("tool_cache", {"status": "MISS", "dispatched": True}),
        (
            "gateway_execution",
            {"dispatch_status": "DISPATCHED", "retry_count": 1, "latency_ms": 50},
        ),
        ("artifact_persisted", {"artifact_id": "a"}),
        (
            "tool_observation",
            {
                "artifact_id": "a",
                "status": "PERSISTED",
                "tool_name": "query_service_logs",
                "item_count": 1,
            },
        ),
        (
            "decision_result",
            {
                "decision_type": "CALL_TOOL",
                "output": {"artifact_ref": "a", "observation": observation},
            },
        ),
        ("tool_cache", {"status": "REUSE", "dispatched": False}),
        (
            "final_diagnosis",
            {
                "acceptance": "CONFIRMED",
                "claims": [{"artifact_refs": ["a"]}],
                "ledger_items": [{"artifact_refs": []}],
            },
        ),
        (
            "execution_finished",
            {
                "total_model_calls": 1,
                "total_tool_dispatches": 2,
                "total_latency_ms": 12000,
                "model_parameters": {},
                "status": "COMPLETE",
            },
        ),
    ]
    path.write_text(
        "\n".join(
            json.dumps(
                {
                    "schema_version": 1,
                    "execution_id": "e",
                    "run_id": "r",
                    "sequence": i,
                    "timestamp": f"2026-01-02T00:00:{i:02d}+00:00",
                    "event": event,
                    **values,
                }
            )
            for i, (event, values) in enumerate(events, 1)
            if not partial or i != 6
        ),
        encoding="utf-8",
    )
    return path


def _price() -> Pricing:
    return Pricing.model_validate(
        {
            "model_prices": [
                {
                    "provider": "mock",
                    "model": "fake",
                    "currency": "USD",
                    "effective_date": "2026-01-01",
                    "input_price_per_million": "2",
                    "cached_input_price_per_million": "0.5",
                    "output_price_per_million": "4",
                    "cached_input_in_input": True,
                    "reasoning_in_output": True,
                    "pricing_source": "synthetic",
                    "pricing_version": "test",
                }
            ],
            "tool": [
                {
                    "metric": "gateway_attempts",
                    "currency": "USD",
                    "unit_price": "0.01",
                    "pricing_source": "synthetic",
                    "pricing_version": "test",
                },
                {
                    "metric": "http_attempts",
                    "currency": "USD",
                    "unit_price": "0.01",
                    "pricing_source": "synthetic",
                    "pricing_version": "test",
                },
            ],
        }
    )


def _review(*, low: bool = False, cf: bool = False) -> Review:
    return Review.model_validate(
        {
            "execution_id": "e",
            "run_id": "r",
            "reviewer": "test",
            "rationale": "Review example",
            "scores": {
                f"Q{i}": {"score": 1 if low and i == 3 else 3, "rationale": "Reviewed"}
                for i in range(1, 7)
            },
            "critical_checks_complete": True,
            "critical_failures": {"CF3": "Disregarded recorded contradiction"}
            if cf
            else {},
            "first_qualified_sequence": 11,
            "actions": [
                {
                    "action_id": "event:9",
                    "labels": ["KEY_EVIDENCE", "NEW_INFORMATION"],
                    "rationale": "The comparison differentiates versions",
                }
            ],
        }
    )


def test_trace_and_cost_keep_attempts_usage_and_unknowns_separate(
    tmp_path: Path,
) -> None:
    [run] = load_trace(_trace(tmp_path / "run.jsonl"), "one", provider="mock")
    result = assess(
        run,
        scenario=load_scenario("version_regression"),
        review=_review(),
        pricing=_price(),
    )
    assert result.efficiency["tool_proposals"].value == 2
    assert result.efficiency["accepted_proposals"].value == 1
    assert result.efficiency["discarded_proposals"].value == 2
    assert result.efficiency["tool_dispatches"].value == 1
    assert result.efficiency["gateway_attempts"].value == 2
    assert result.efficiency["http_attempts"].status == "NOT_INSTRUMENTED"
    assert result.efficiency["cache_hits"].value == 1
    assert result.efficiency["useful_action_ratio"].value == 1
    assert result.efficiency["time_to_first_key_evidence_ms"].value == 6000
    assert result.efficiency["time_to_qualified_diagnosis_ms"].value == 10000
    assert result.resources["provider_usage"].value == [
        {"prompt_tokens": 100, "provider_field": "retained"}
    ]
    assert result.resources["total_tokens"].value == 120
    assert result.costs["model_cost"].value == {"USD": "0.00022"}
    assert result.costs["tool_cost"].status == "NOT_RECORDED"
    assert result.costs["known_direct_cost_subtotal"].value == {"USD": "0.02022"}
    assert result.costs["estimated_total_cost"].value is None
    assert result.costs["cost_per_successful_investigation"].status == "NOT_APPLICABLE"
    inventory = result.model_dump()["quality"]["evidence_inventory"]
    decisive = next(x for x in inventory if x["evidence_id"] == "sample-check")
    assert decisive["acquisition"]["value"] == decisive["report_cited_ids"] == ["a"]
    assert decisive["ledger_linked_ids"] == []
    assert "## Cost" in markdown(result)


@pytest.mark.parametrize("mode", ["no_review", "low", "critical", "partial"])
def test_quality_gate_and_incomplete_trace(tmp_path: Path, mode: str) -> None:
    [run] = load_trace(_trace(tmp_path / "run.jsonl", partial=mode == "partial"), "one")
    review = (
        _review(low=mode == "low", cf=mode == "critical")
        if mode in {"low", "critical"}
        else None
    )
    result = assess(run, scenario=load_scenario("version_regression"), review=review)
    expected = False if review else None
    assert result.quality == result.model_dump()["quality"]
    assert result.model_dump()["quality"]["qualified"]["value"] is expected
    if mode == "partial":
        assert result.resources["trace_complete"].value is False
        assert result.efficiency["tool_dispatches"].value is None
        assert result.resources["input_tokens"].value is None


def test_history_does_not_infer_http_or_raw_calls_from_snapshot(tmp_path: Path) -> None:
    file = tmp_path / "history.json"
    file.write_text(
        json.dumps(
            [
                {
                    "execution_id": "legacy",
                    "case": "inconclusive",
                    "run": 1,
                    "outcome": "COMPLETE",
                    "tool_calls": 4,
                    "trace": [{"turn": 1, "proposal": {"type": "CALL_TOOL"}}],
                    "turns": 3,
                    "usage_responses": 2,
                    "total_tokens": 100,
                }
            ]
        ),
        encoding="utf-8",
    )
    [run] = load_history(file, "first")
    result = assess(run, scenario=load_scenario("inconclusive"))
    assert result.efficiency["selected_tool_proposals"].value == 1
    assert result.efficiency["tool_proposals"].value is None
    assert result.efficiency["gateway_attempts"].value == 4
    assert result.efficiency["http_attempts"].value is None
    assert result.resources["total_tokens"].value is None
    assert result.model_dump()["quality"]["qualified"]["value"] is None


def test_comparison_blocks_cheaper_unqualified_run(tmp_path: Path) -> None:
    [run] = load_trace(_trace(tmp_path / "run.jsonl"), "a")
    scenario = load_scenario("version_regression")
    good = assess(run, scenario=scenario, review=_review())
    bad = assess(run, scenario=scenario, review=_review(low=True))
    bad.efficiency["total_latency_ms"] = bad.efficiency["total_latency_ms"].model_copy(
        update={"value": 1}
    )
    result = compare([good], [bad])["scenarios"]["version_regression"]
    assert result["right"]["qualified"] == 0
    assert result["quality_regression_with_efficiency_gain"] is True
    assert result["pareto"] == "QUALITY_GATE_OR_DATA_INCOMPLETE"
