"""Benchmarks are loaded by offline evaluation only."""

from pathlib import Path

from evaluation.schemas import Scenario


def load_scenario(scenario_id: str) -> Scenario:
    if scenario_id not in {
        "version_regression",
        "upstream_event",
        "projection_writer",
        "inconclusive",
    }:
        raise ValueError(f"Unknown scenario: {scenario_id}")
    scenario = Scenario.model_validate_json(
        Path(__file__).with_name(f"{scenario_id}.json").read_text(encoding="utf-8")
    )
    if scenario.scenario_id != scenario_id:
        raise ValueError("Benchmark scenario ID does not match its filename")
    return scenario
