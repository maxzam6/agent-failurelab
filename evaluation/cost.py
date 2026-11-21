"""Calculate configured costs with explicit token accounting and currency boundaries."""

from decimal import Decimal
from typing import cast

from evaluation.ingest import Run
from evaluation.schemas import MeterPrice, Metric, Pricing, metric

CATEGORIES = ("model", "tool", "infrastructure", "human")


def quantity(item: Metric | None) -> Decimal | None:
    if item and type(item.value) in (int, float):
        return Decimal(str(item.value))
    return None


def money(amounts: dict[str, Decimal], source: str) -> Metric:
    return metric(
        {currency: str(value) for currency, value in sorted(amounts.items())}, source
    )


def _model_cost(run: Run, pricing: Pricing) -> Metric:
    provider = run.metadata["provider"].value
    model = run.metadata["model"].value
    date = run.metadata["execution_date"].value
    rows = [
        row
        for row in pricing.model_prices
        if row.provider == provider and row.model == model
    ]
    if not rows:
        return metric(None, "No matching provider/model price", "COST_UNCONFIGURED")
    if not isinstance(date, str):
        return metric(None, "Execution date required to select effective price")
    applicable = [row for row in rows if row.effective_date.isoformat() <= date]
    if not applicable:
        return metric(None, "No price effective at execution date", "COST_UNCONFIGURED")
    active = max(row.effective_date for row in applicable)
    price, *duplicates = [row for row in applicable if row.effective_date == active]
    if duplicates:
        raise ValueError(f"Ambiguous price for {provider}/{model} on {active}")
    input_tokens, output, cached, reasoning = (
        quantity(run.resources.get(key))
        for key in (
            "input_tokens",
            "output_tokens",
            "cached_input_tokens",
            "reasoning_tokens",
        )
    )
    if input_tokens is None or output is None or cached is None:
        return metric(None, "Input, cached input, and output token counts are required")
    if price.cached_input_in_input and cached > input_tokens:
        raise ValueError("Cached input exceeds reported inclusive input")
    if price.reasoning_in_output and reasoning is not None and reasoning > output:
        raise ValueError("Reasoning tokens exceed reported inclusive output")
    if not price.reasoning_in_output:
        if reasoning is None:
            return metric(None, "Separate billable reasoning tokens are missing")
        output += reasoning
    ordinary = input_tokens - cached if price.cached_input_in_input else input_tokens
    amount = (
        ordinary * price.input_price_per_million
        + cached * price.cached_input_price_per_million
        + output * price.output_price_per_million
    ) / 1_000_000
    return money(
        {price.currency: amount},
        f"{price.pricing_source} ({price.pricing_version}, effective {active})",
    )


CATEGORY_METRICS = {
    "tool": {
        "tool_dispatches",
        "gateway_attempts",
        "http_attempts",
        "tool_returned_records",
        "tool_returned_bytes",
    },
    "infrastructure": {
        "db_queries",
        "db_reads",
        "db_writes",
        "artifact_count",
        "artifact_storage_bytes",
        "http_request_bytes",
        "http_response_bytes",
        "cpu_seconds",
        "peak_memory_bytes",
    },
    "human": {
        "human_hours",
        "human_review_seconds",
        "human_correction_seconds",
        "human_interventions",
        "human_evidence_additions",
        "human_reruns",
    },
}


def _meter_cost(
    entries: list[MeterPrice], meters: dict[str, Metric], category: str
) -> tuple[Metric, dict[str, Decimal]]:
    if not entries:
        return metric(None, f"No configured {category} meters", "COST_UNCONFIGURED"), {}
    seen = set()
    missing = []
    amounts: dict[str, Decimal] = {}
    for entry in entries:
        if entry.metric not in CATEGORY_METRICS[category] or entry.metric in seen:
            raise ValueError(f"Invalid or duplicate {category} meter: {entry.metric}")
        seen.add(entry.metric)
        value = quantity(meters.get(entry.metric))
        if value is None:
            missing.append(entry.metric)
        else:
            amounts[entry.currency] = (
                amounts.get(entry.currency, Decimal(0)) + value * entry.unit_price
            )
    sources = ", ".join(
        f"{entry.pricing_source} ({entry.pricing_version})" for entry in entries
    )
    result = (
        metric(None, f"Missing configured meters: {', '.join(missing)}")
        if missing
        else money(amounts, sources)
    )
    return result, amounts


def assess_cost(
    run: Run, pricing: Pricing, denominators: dict[str, int | None]
) -> dict[str, Metric]:
    model = _model_cost(run, pricing)
    known = {
        currency: Decimal(str(amount))
        for currency, amount in cast(dict, model.value or {}).items()
    }
    results = {"model_cost": model}
    for category in CATEGORIES[1:]:
        result, amounts = _meter_cost(
            getattr(pricing, category), run.efficiency | run.resources, category
        )
        results[f"{category}_cost"] = result
        for currency, amount in amounts.items():
            known[currency] = known.get(currency, Decimal(0)) + amount
    covered = sum(result.status == "AVAILABLE" for result in results.values())
    results["cost_completeness"] = metric(
        {"configured_categories_measured": covered, "categories": len(CATEGORIES)},
        "Only configured meters are in scope",
    )
    subtotal = (
        money(known, "Known priced components by currency")
        if known
        else metric(
            None,
            "No measured and priced component",
            "COST_UNCONFIGURED"
            if all(
                v.status == "COST_UNCONFIGURED"
                for k, v in results.items()
                if k.endswith("_cost")
            )
            else "NOT_RECORDED",
        )
    )
    results["known_direct_cost_subtotal"] = subtotal
    results["estimated_total_cost"] = (
        money(known, "All four categories measured under configured pricing scope")
        if covered == len(CATEGORIES)
        else metric(None, "Cost coverage is partial")
    )
    for name, denominator in denominators.items():
        key = f"cost_per_{name}"
        if denominator is None or denominator == 0:
            results[key] = metric(
                None, "N/A: missing or zero denominator", "NOT_APPLICABLE"
            )
        else:
            results[key] = (
                money(
                    {
                        currency: amount / denominator
                        for currency, amount in known.items()
                    },
                    "Known subtotal only; see cost completeness",
                )
                if known
                else subtotal
            )
    return results
