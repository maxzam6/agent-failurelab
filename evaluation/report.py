"""Render a single run and compare same-scenario experiment cohorts."""

from collections import Counter, defaultdict
from decimal import Decimal
from statistics import median
from typing import Any, cast

from evaluation.schemas import Metric, RunAssessment

DIMENSIONS = ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6")


def _quality(run: RunAssessment, key: str) -> Any:
    value = run.quality.get(key)
    return value.get("value") if isinstance(value, dict) else None


def _fmt(item: Metric | dict[str, Any]) -> str:
    row = item.model_dump(mode="json") if isinstance(item, Metric) else item
    if row["status"] != "AVAILABLE":
        return str(row["status"])
    value = row["value"]
    if isinstance(value, dict):
        return ", ".join(f"{key}={part}" for key, part in value.items())
    return str(value)


def markdown(run: RunAssessment) -> str:
    lines = [
        "# Run assessment",
        "",
        f"Execution `{_fmt(run.metadata['execution_id'])}` · scenario `{_fmt(run.metadata['scenario_id'])}`",
        "",
        "## Quality",
        "",
    ]
    scores = cast(dict, run.quality["scores"])
    lines += [f"- {key} {_fmt(scores[key])}" for key in DIMENSIONS]
    lines += [f"- Qualified · {_fmt(cast(dict, run.quality['qualified']))}"]
    critical = cast(dict, run.quality["critical_failures"])
    lines += [f"- {key} · {reason}" for key, reason in critical.items()]
    if not run.quality["critical_checks_complete"]:
        lines.append("- Critical checks pending review")
    review = run.quality.get("review")
    if isinstance(review, dict):
        lines += ["", f"Reviewer rationale · {review.get('rationale')}"]
    if run.repair_readiness is not None:
        repair = run.repair_readiness
        lines += [
            "",
            "## Read-only repair handoff",
            "",
            f"- Readiness · {repair['readiness']}",
            f"- Structural checks · {repair['checks']}",
            f"- Execution · {repair['execution_state']}",
            f"- Recovery · {repair['recovery_status']}",
        ]
        if isinstance(proposal := repair.get("proposal"), dict):
            lines += [
                f"- Proposed action · {proposal.get('action_type')} on {proposal.get('target')}",
                f"- Next step · {proposal.get('next_step')}",
            ]
    for heading, metrics in (
        ("Efficiency", run.efficiency),
        ("Resources", run.resources),
        ("Cost", run.costs),
    ):
        lines += ["", f"## {heading}", "", "| Metric | Value |", "| --- | --- |"]
        lines += [
            f"| {name} | {_fmt(value) if name != 'provider_usage' or value.value is None else 'See assessment JSON'} |"
            for name, value in metrics.items()
        ]
    return "\n".join(lines) + "\n"


def _stats(values: list[Any], size: int) -> dict[str, Any]:
    present = [Decimal(str(v)) for v in values if type(v) in (int, float, Decimal)]
    return {
        "n": len(present),
        "sample_size": size,
        "median": str(median(present)) if present else None,
        "min": str(min(present)) if present else None,
        "max": str(max(present)) if present else None,
    }


def _controls(runs: list[RunAssessment]) -> dict[str, str]:
    result = {}
    for key in (
        "provider",
        "model",
        "model_parameters",
        "budget_configuration",
        "sandbox_version",
        "tool_version",
    ):
        values = [run.metadata[key].value for run in runs]
        result[key] = (
            "UNVERIFIED"
            if None in values
            else "MATCH"
            if all(v == values[0] for v in values)
            else "DIFFERENT"
        )
    return result


def _cost_currency(run: RunAssessment, key: str) -> dict[str, Decimal]:
    amounts = run.costs[key].value
    return (
        {currency: Decimal(str(value)) for currency, value in amounts.items()}
        if isinstance(amounts, dict)
        else {}
    )


def _cohort_cost(runs: list[RunAssessment]) -> dict[str, Any]:
    amounts = [_cost_currency(run, "estimated_total_cost") for run in runs]
    currencies = set.intersection(*(set(amount) for amount in amounts))
    denominators = {
        "execution": [1] * len(runs),
        "quality_qualified_diagnosis": [_quality(run, "qualified") for run in runs],
        "successful_investigation": [
            _quality(run, "successful_investigation") for run in runs
        ],
        "key_evidence_acquired": [_quality(run, "key_evidence_count") for run in runs],
    }
    result: dict[str, Any] = {}
    for name, counts in denominators.items():
        denominator = sum(counts) if None not in counts else None
        result[name] = {
            "denominator": denominator,
            "estimated_cost": {
                currency: str(sum(row[currency] for row in amounts) / denominator)
                for currency in sorted(currencies)
            }
            if denominator and currencies
            else None,
        }
    return result


def _cohort(runs: list[RunAssessment]) -> dict[str, Any]:
    qualified = [run for run in runs if _quality(run, "qualified") is True]
    scores = {
        key: [cast(dict, run.quality["scores"])[key]["value"] for run in runs]
        for key in DIMENSIONS
    }
    views = {}
    numeric_metrics = {
        "decision_turns",
        "llm_calls",
        "tool_dispatches",
        "gateway_attempts",
        "http_attempts",
        "retries",
        "total_latency_ms",
        "model_latency_ms",
        "tool_latency_ms",
        "input_tokens",
        "output_tokens",
        "cached_input_tokens",
        "total_tokens",
        "human_interventions",
        "human_hours",
    }
    for label, subset in (("all", runs), ("qualified_only", qualified)):
        views[label] = {
            key: _stats(
                [(r.efficiency | r.resources)[key].value for r in subset], len(subset)
            )
            for key in sorted(numeric_metrics)
        }
        for cost_name in ("known_direct_cost_subtotal", "estimated_total_cost"):
            amounts = [_cost_currency(run, cost_name) for run in subset]
            for currency in sorted({currency for item in amounts for currency in item}):
                views[label][f"{cost_name}_{currency}"] = _stats(
                    [item.get(currency) for item in amounts], len(subset)
                )
    return {
        "n": len(runs),
        "quality_standard_versions": sorted(
            {str(run.quality.get("standard_version", 1)) for run in runs}
        ),
        "review_versions": sorted(
            {
                str(review.get("review_version", 1))
                for run in runs
                if isinstance(review := run.quality.get("review"), dict)
            }
        ),
        "qualified": len(qualified),
        "unqualified": sum(_quality(run, "qualified") is False for run in runs),
        "qualification_unknown": sum(
            _quality(run, "qualified") is None for run in runs
        ),
        "critical_failures": dict(
            Counter(
                cf
                for run in runs
                for cf in cast(dict, run.quality["critical_failures"])
            )
        ),
        "commits": sorted(
            {str(run.metadata["commit_sha"].value or "NOT_RECORDED") for run in runs}
        ),
        "quality": {key: _stats(values, len(runs)) for key, values in scores.items()},
        "metrics": views,
        "normalized_cohort_cost": _cohort_cost(runs),
    }


def _delta(
    a: dict[str, Any], b: dict[str, Any], *, require_complete: bool = False
) -> Decimal | None:
    if require_complete and (a["n"] != a["sample_size"] or b["n"] != b["sample_size"]):
        return None
    if a["median"] is None or b["median"] is None:
        return None
    return Decimal(b["median"]) - Decimal(a["median"])


def _compare(left: list[RunAssessment], right: list[RunAssessment]) -> dict[str, Any]:
    a, b = _cohort(left), _cohort(right)
    controls = _controls(left + right)
    standards_match = (
        len(a["quality_standard_versions"]) == len(a["review_versions"]) == 1
        and a["quality_standard_versions"] == b["quality_standard_versions"]
        and a["review_versions"] == b["review_versions"]
    )
    quality_delta = {
        key: _delta(a["quality"][key], b["quality"][key], require_complete=True)
        if standards_match
        else None
        for key in DIMENSIONS
    }
    left_views = a["metrics"]["qualified_only"]
    right_views = b["metrics"]["qualified_only"]
    qualified_delta = {
        key: _delta(left_views[key], right_views[key], require_complete=True)
        if standards_match
        else None
        for key in sorted(left_views.keys() & right_views.keys())
    }
    all_a, all_b = a["metrics"]["all"], b["metrics"]["all"]
    observed_delta = {
        key: _delta(all_a[key], all_b[key], require_complete=True)
        for key in sorted(all_a.keys() & all_b.keys())
    }
    all_pass = a["qualified"] == a["n"] and b["qualified"] == b["n"]
    recorded_commits = all(
        len(group["commits"]) == 1 and group["commits"] != ["NOT_RECORDED"]
        for group in (a, b)
    )
    verdict = "QUALITY_GATE_OR_DATA_INCOMPLETE"
    cost_keys = [
        key for key in qualified_delta if key.startswith("estimated_total_cost_")
    ]
    time = qualified_delta.get("total_latency_ms")
    if (
        all_pass
        and recorded_commits
        and all(v == "MATCH" for v in controls.values())
        and None not in quality_delta.values()
        and len(cost_keys) == 1
        and time is not None
    ):
        cost = qualified_delta[cost_keys[0]]
        if cost is not None:
            quality = [value for value in quality_delta.values() if value is not None]
            if (
                all(v >= 0 for v in quality)
                and time <= 0
                and cost <= 0
                and any(v > 0 for v in [*quality, -time, -cost])
            ):
                verdict = "RIGHT_DOMINATES"
            elif (
                all(v <= 0 for v in quality)
                and time >= 0
                and cost >= 0
                and any(v < 0 for v in [*quality, -time, -cost])
            ):
                verdict = "LEFT_DOMINATES"
            else:
                verdict = "TRADEOFF_OR_TIE"

    def stringify(values: dict[str, Decimal | None]) -> dict[str, str | None]:
        return {
            key: str(value) if value is not None else None
            for key, value in values.items()
        }

    return {
        "left": a,
        "right": b,
        "controls": controls,
        "quality_standards_match": standards_match,
        "right_minus_left_quality": stringify(quality_delta),
        "right_minus_left_all_observed": stringify(observed_delta),
        "right_minus_left_qualified": stringify(qualified_delta),
        "quality_regression_with_efficiency_gain": any(
            v is not None and v < 0 for v in quality_delta.values()
        )
        and any(
            (value := observed_delta.get(key)) is not None and value < 0
            for key in ("total_tokens", "total_latency_ms", "gateway_attempts")
        ),
        "pareto": verdict,
    }


def compare(left: list[RunAssessment], right: list[RunAssessment]) -> dict[str, Any]:
    def group(runs: list[RunAssessment]) -> dict[str, list[RunAssessment]]:
        by_scenario: dict[str, list[RunAssessment]] = defaultdict(list)
        for run in runs:
            scenario = run.metadata["scenario_id"].value
            if not isinstance(scenario, str):
                raise TypeError("A scenario ID is required to compare assessments")
            by_scenario[scenario].append(run)
        return by_scenario

    a, b = group(left), group(right)
    return {
        "method": "Descriptive median/range; small samples do not establish causality or significance.",
        "scenarios": {
            key: _compare(a[key], b[key]) for key in sorted(a.keys() & b.keys())
        },
        "only_left": sorted(a.keys() - b.keys()),
        "only_right": sorted(b.keys() - a.keys()),
    }
