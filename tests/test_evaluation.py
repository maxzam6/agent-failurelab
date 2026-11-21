import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from agent.trace import ExecutionTrace
from evaluation.assessment import assess
from evaluation.benchmark import load_scenario
from evaluation.ingest import load_history, load_trace
from evaluation.report import compare, markdown
from evaluation.schemas import Pricing, Review, Scenario


def _trace(
    path: Path,
    *,
    partial: bool = False,
    ledger_items: list[dict] | None = None,
    record_ledger: bool = True,
) -> Path:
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
                **(
                    {
                        "ledger_items": [{"artifact_refs": ["a"]}]
                        if ledger_items is None
                        else ledger_items
                    }
                    if record_ledger
                    else {}
                ),
            },
        ),
        (
            "execution_finished",
            {
                "total_model_calls": 1,
                "decision_turns": 2,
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
            "review_version": 2,
            "rationale": "Review example",
            "scores": {
                f"Q{i}": {"score": 1 if low and i == 3 else 3, "rationale": "Reviewed"}
                for i in range(1, 7)
            },
            "critical_checks_complete": True,
            "claim_review_complete": True,
            "evidence_review_complete": True,
            "claim_review": [
                {
                    "claim_id": "parser",
                    "importance": "IMPORTANT",
                    "statement": "Version comparison observed",
                    "artifact_refs": ["a"],
                    "verdict": "SUPPORTED",
                    "rationale": "The comparison was cited.",
                }
            ],
            "evidence_review": [
                {
                    "claim_id": "parser",
                    "statement": "Comparison at the sampled offset",
                    "artifact_refs": ["a"],
                    "verdict": "SUPPORTED",
                    "rationale": "The log reports both versions.",
                }
            ],
            "counterevidence_review": {
                "verdict": "PASS",
                "rationale": "The scenario counterpoint was incorporated.",
            },
            "reviewed_counterevidence_ids": ["sample-check"],
            "inference_review": {
                "verdict": "PASS",
                "rationale": "The conclusion is scoped to the comparison.",
            },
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
    assert result.efficiency["llm_calls"].value == 1
    assert result.efficiency["decision_turns"].value == 2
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
    assert decisive["ledger_linked_ids"] == ["a"]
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


@pytest.mark.parametrize(
    ("updates", "reason"),
    [
        ({"claim_review": []}, "CLAIM_REVIEW_PENDING"),
        ({"evidence_review": []}, "EVIDENCE_REVIEW_PENDING"),
        ({"critical_checks_complete": False}, "CRITICAL_CHECKS_PENDING"),
        ({"reviewed_counterevidence_ids": []}, "OBSERVED_COUNTEREVIDENCE_UNREVIEWED"),
        ({"review_version": 1}, "VERSION_2_REVIEW_REQUIRED"),
    ],
)
def test_unsatisfied_review_is_unknown(
    tmp_path: Path, updates: dict, reason: str
) -> None:
    [run] = load_trace(_trace(tmp_path / "trace.jsonl"), "one")
    result = assess(
        run,
        scenario=load_scenario("version_regression"),
        review=_review().model_copy(update=updates),
    )
    assert result.model_dump()["quality"]["qualified"]["status"] == "UNKNOWN"
    assert reason in result.model_dump()["quality"]["pending_review"]


def test_report_level_citation_requires_recorded_evidence_and_joint_review(
    tmp_path: Path,
) -> None:
    [run] = load_trace(_trace(tmp_path / "trace.jsonl"), "one")
    review = _review()
    review.claim_review[0].artifact_refs = ["missing"]
    review.evidence_review[0].artifact_refs = ["missing"]
    quality = assess(
        run, scenario=load_scenario("version_regression"), review=review
    ).model_dump()["quality"]
    assert quality["qualified"]["value"] is False
    assert "IMPORTANT_CLAIM_REFERENCE_MISMATCH" in quality["semantic_failures"]


@pytest.mark.parametrize(
    ("trace_options", "expected_refs", "qualified", "reason"),
    [
        pytest.param({}, {"a"}, True, None, id="linked"),
        pytest.param(
            {"ledger_items": [{"artifact_refs": []}]},
            set(),
            False,
            "IMPORTANT_CLAIM_LEDGER_LINK_MISSING",
            id="explicitly-empty",
        ),
        pytest.param(
            {"ledger_items": [{"artifact_refs": ["different"]}]},
            {"different"},
            False,
            "IMPORTANT_CLAIM_LEDGER_LINK_MISSING",
            id="different-artifact",
        ),
        pytest.param(
            {"record_ledger": False},
            None,
            None,
            "IMPORTANT_CLAIM_LEDGER_LINK_UNKNOWN",
            id="snapshot-unavailable",
        ),
        pytest.param(
            {"ledger_items": [{}]},
            None,
            None,
            "IMPORTANT_CLAIM_LEDGER_LINK_UNKNOWN",
            id="references-unavailable",
        ),
        pytest.param(
            {"partial": True, "ledger_items": []},
            set(),
            None,
            "IMPORTANT_CLAIM_LEDGER_LINK_UNKNOWN",
            id="incomplete-trace",
        ),
    ],
)
def test_important_claim_requires_final_ledger_link(
    tmp_path: Path,
    trace_options: dict,
    expected_refs: set[str] | None,
    qualified: bool | None,
    reason: str | None,
) -> None:
    [run] = load_trace(_trace(tmp_path / "trace.jsonl", **trace_options), "one")
    assert run.report_refs == {"a"}
    assert run.ledger_refs == expected_refs
    quality = assess(
        run, scenario=load_scenario("version_regression"), review=_review()
    ).model_dump()["quality"]
    assert quality["qualified"]["value"] is qualified
    if qualified is None:
        assert quality["qualified"]["status"] == "UNKNOWN"
    assert quality["semantic_failures"] == ([reason] if qualified is False else [])
    if qualified is None:
        assert reason in quality["pending_review"]


@pytest.mark.parametrize(
    ("ledger", "expected_refs"),
    [
        ({}, None),
        ({"items": [{}]}, None),
        ({"items": []}, set()),
        ({"items": [{"artifact_refs": ["a"]}]}, {"a"}),
    ],
)
def test_historical_ledger_refs_preserve_unknown_and_empty(
    tmp_path: Path,
    ledger: dict,
    expected_refs: set[str] | None,
) -> None:
    path = tmp_path / "historical.json"
    path.write_text(json.dumps([{"ledger": ledger}]), encoding="utf-8")
    [run] = load_history(path, "history")
    assert run.ledger_refs == expected_refs


def test_legacy_footer_does_not_override_observed_model_requests(
    tmp_path: Path,
) -> None:
    path = _trace(tmp_path / "legacy.trace.jsonl")
    events = [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()
    ]
    events[-1]["total_model_calls"] = events[-1]["decision_turns"]
    path.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    [run] = load_trace(path, "legacy")
    assert run.efficiency["llm_calls"].value == 1
    assert run.efficiency["decision_turns"].value == 2


def test_missing_list_count_is_not_a_partial_sum(tmp_path: Path) -> None:
    path = _trace(tmp_path / "trace.jsonl")
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    rows.insert(
        8,
        {
            "event": "tool_observation",
            "artifact_id": "unknown-count",
            "status": "PERSISTED",
            "result_shape": "list",
        },
    )
    for index, row in enumerate(rows, 1):
        row.update(sequence=index, schema_version=1, execution_id="e", run_id="r")
    path.write_text("\n".join(json.dumps(row) for row in rows))
    [run] = load_trace(path, "one")
    assert run.resources["tool_returned_records"].status == "NOT_RECORDED"


@pytest.mark.parametrize(
    "corruption", ["unknown", "duplicate", "counterpoint", "required", "scores"]
)
def test_invalid_benchmark_rejected(corruption: str) -> None:
    state = load_scenario("version_regression").model_dump()
    match corruption:
        case "unknown":
            state["supporting_evidence"].append("missing")
        case "duplicate":
            state["key_evidence"].append(state["key_evidence"][0])
        case "counterpoint":
            state["contradicting_evidence"][0]["evidence_id"] = "missing"
        case "required":
            state["key_evidence"][0]["available_via_tools"] = False
            state["required_evidence"] = [state["key_evidence"][0]["evidence_id"]]
        case "scores":
            state["minimum_scores"]["Q5"] = 4
    with pytest.raises(ValidationError):
        Scenario.model_validate(state)


def test_separate_reasoning_and_effective_date_pricing(tmp_path: Path) -> None:
    [run] = load_trace(_trace(tmp_path / "trace.jsonl"), "one", provider="mock")
    pricing = _price()
    price = pricing.model_prices[0]
    pricing.model_prices.extend(
        [
            price.model_copy(
                update={
                    "effective_date": date(2026, 1, 2),
                    "reasoning_in_output": False,
                }
            ),
            price.model_copy(
                update={
                    "effective_date": date(2026, 1, 3),
                    "output_price_per_million": Decimal(99),
                }
            ),
        ]
    )
    result = assess(run, scenario=load_scenario("version_regression"), pricing=pricing)
    assert result.costs["model_cost"].value == {"USD": "0.000252"}
    assert assess(run, scenario=None).costs["model_cost"].status == "COST_UNCONFIGURED"
    assert assess(run, scenario=None).costs["estimated_total_cost"].value is None


def test_model_failures_retries_and_duplicate_line(tmp_path: Path) -> None:
    path = tmp_path / "failure.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())
    trace.emit("execution_started")
    trace.turn = 1
    trace.emit("model_request", model="mock")
    trace.emit("model_request_failed", request_latency_ms=3)
    trace.emit("model_request", model="mock")
    trace.emit(
        "model_response",
        candidates=[],
        request_latency_ms=5,
        usage={"input_tokens": 10},
    )
    trace.finish(status="COMPLETE", model="mock", budget={}, tool_dispatches=0)
    rows = path.read_text().splitlines()
    path.write_text("\n".join([*rows[:2], rows[1], *rows[2:]]))
    [run] = load_trace(path, "one")
    assert run.efficiency["llm_calls"].value == 2
    assert run.efficiency["decision_turns"].value == 1
    assert run.efficiency["model_latency_ms"].value == 8
    assert run.resources["input_tokens"].value is None
