"""Normalize Task 015 trace segments and the historical evaluation export."""

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from evaluation.schemas import Metric, metric

Event = dict[str, Any]


@dataclass
class Run:
    metadata: dict[str, Metric]
    efficiency: dict[str, Metric] = field(default_factory=dict)
    resources: dict[str, Metric] = field(default_factory=dict)
    observations: dict[str, Event] = field(default_factory=dict)
    artifact_ids: set[str] = field(default_factory=set)
    report_refs: set[str] | None = None
    # References from the final Ledger snapshot. None means that snapshot or its
    # reference fields are unavailable; an empty set means they were recorded empty.
    ledger_refs: set[str] | None = None
    artifact_inventory_complete: bool = False
    events: list[Event] = field(default_factory=list)
    actions: list[dict[str, str]] = field(default_factory=list)


def make_metadata(
    *, path: Path, source: str, group: str, **values: Any
) -> dict[str, Metric]:
    return {
        **{
            key: metric(values.get(key), source)
            for key in (
                "execution_id",
                "run_id",
                "scenario_id",
                "commit_sha",
                "provider",
                "model",
                "model_parameters",
                "budget_configuration",
                "sample_number",
                "sandbox_version",
                "tool_version",
                "execution_date",
                "delivery_status",
            )
        },
        "trace_path": metric(str(path), "evaluation input"),
        "experiment_group": metric(group, "evaluation input"),
    }


def number(value: Any) -> int | float | None:
    if type(value) in (int, float) and 0 <= value < float("inf"):
        return value
    return None


def total(values: list[Any]) -> int | float | None:
    numbers = [number(value) for value in values]
    return (
        sum(value for value in numbers if value is not None)
        if None not in numbers
        else None
    )


def refs(items: list[Event], field_name: str) -> set[str]:
    return {
        ref
        for item in items
        for ref in item.get(field_name, [])
        if isinstance(ref, str)
    }


def recorded_refs(record: Event, key: str) -> set[str] | None:
    value = record.get(key)
    if isinstance(value, list) and all(isinstance(ref, str) and ref for ref in value):
        return set(value)
    return None


def item_refs(items: Any) -> set[str] | None:
    if not isinstance(items, list):
        return None
    references: set[str] = set()
    for item in items:
        if (
            not isinstance(item, dict)
            or (linked := recorded_refs(item, "artifact_refs")) is None
        ):
            return None
        references.update(linked)
    return references


def instant(event: Event) -> datetime | None:
    value = event.get("timestamp")
    if isinstance(value, str):
        try:
            timestamp = datetime.fromisoformat(value)
            return timestamp if timestamp.tzinfo else None
        except ValueError:
            pass
    return None


def elapsed_ms(start: Event, end: Event) -> int | None:
    left, right = instant(start), instant(end)
    return (
        round((right - left).total_seconds() * 1000)
        if left and right and right >= left
        else None
    )


def usage_tokens(usage: Event, raw: Event) -> dict[str, Any]:
    """Normalize known compatible fields while separately retaining provider usage."""
    input_detail = usage.get("input_token_details") or {}
    output_detail = usage.get("output_token_details") or {}
    raw_input = raw.get("prompt_tokens_details") or {}
    raw_output = raw.get("completion_tokens_details") or {}
    return {
        "input_tokens": usage.get("input_tokens", raw.get("prompt_tokens")),
        "output_tokens": usage.get("output_tokens", raw.get("completion_tokens")),
        "total_tokens": usage.get("total_tokens", raw.get("total_tokens")),
        "cached_input_tokens": input_detail.get(
            "cache_read",
            raw_input.get("cached_tokens", raw.get("prompt_cache_hit_tokens")),
        ),
        "reasoning_tokens": output_detail.get(
            "reasoning", raw_output.get("reasoning_tokens")
        ),
    }


def _model_exchanges(events: list[Event]) -> list[tuple[Event, Event]] | None:
    """Match terminal events to the request in progress, including repeat turns."""
    exchanges = []
    request = None
    raw: Event = {}
    seen_raw = False
    for row in events:
        kind = row["event"]
        if kind == "model_request":
            if request is not None:
                return None
            request, raw, seen_raw = row, {}, False
        elif kind in {
            "provider_response_raw",
            "model_response",
            "model_request_failed",
        }:
            if request is None or row.get("turn") != request.get("turn"):
                return None
            if kind == "provider_response_raw":
                if seen_raw:
                    return None
                raw, seen_raw = row.get("usage") or {}, True
            else:
                exchanges.append((row, raw))
                request = None
    return exchanges if request is None else None


def _record_count(row: Event) -> int | None:
    if row.get("result_shape") == "object":
        return 0  # The metric covers returned list rows only.
    count = row.get("item_count")
    return count if type(count) is int and count >= 0 else None


def load_trace(
    path: Path,
    group: str,
    *,
    scenario: str | None = None,
    provider: str | None = None,
    sample_number: int | None = None,
    tool_version: str | None = None,
    sandbox_version: str | None = None,
) -> list[Run]:
    segments: dict[tuple[str, str], dict[int, Event]] = defaultdict(dict)
    with path.open(encoding="utf-8-sig") as stream:
        for line_no, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                if line.endswith("\n") or not segments:
                    raise
                break
            if (
                not isinstance(row, dict)
                or row.get("schema_version") != 1
                or not all(
                    isinstance(row.get(k), str) and row[k]
                    for k in ("execution_id", "run_id", "event")
                )
                or type(row.get("sequence")) is not int
                or row["sequence"] < 1
            ):
                raise ValueError(f"{path}:{line_no}: invalid Task 015 event")
            segment = segments[row["execution_id"], row["run_id"]]
            sequence = row["sequence"]
            if sequence in segment and segment[sequence] != row:
                raise ValueError(f"{path}:{line_no}: conflicting duplicate sequence")
            segment[sequence] = row
    if not segments:
        raise ValueError(f"No trace events in {path}")
    return [
        _trace_run(
            path,
            group,
            [events[key] for key in sorted(events)],
            scenario=scenario,
            provider=provider,
            sample_number=sample_number,
            tool_version=tool_version,
            sandbox_version=sandbox_version,
        )
        for events in segments.values()
    ]


def _trace_run(path: Path, group: str, events: list[Event], **metadata: Any) -> Run:
    by_type: dict[str, list[Event]] = defaultdict(list)
    for event in events:
        by_type[event["event"]].append(event)
    identity = events[0]
    start = next(iter(by_type["execution_started"]), {})
    end = next(iter(by_type["execution_finished"]), {})
    final = by_type["final_diagnosis"][-1] if by_type["final_diagnosis"] else None
    complete = bool(
        start
        and end
        and len(by_type["execution_started"]) == len(by_type["execution_finished"]) == 1
        and not end.get("trace_error")
        and events[0] == start
        and events[-1] == end
        and [e["sequence"] for e in events] == list(range(1, len(events) + 1))
    )
    requests = by_type["model_request"]
    gateway = by_type["gateway_execution"]
    exchanges = _model_exchanges(events) if complete else None
    responses = [row for row, _ in exchanges or [] if row["event"] == "model_response"]
    candidates_complete = exchanges is not None and all(
        isinstance(row.get("candidates"), list) for row in responses
    )
    candidates = (
        [
            candidate
            for response in responses
            for candidate in response.get("candidates", [])
        ]
        if candidates_complete
        else []
    )
    decision_turns = end.get("decision_turns") if complete else None
    if type(decision_turns) is not int or decision_turns < 0:
        decision_turns = None
    gateway_attempts = number(end.get("total_tool_dispatches")) if complete else None
    retries = total([row.get("retry_count") for row in gateway])
    dispatched = sum(row.get("dispatch_status") == "DISPATCHED" for row in gateway)
    gateway_complete = (
        complete
        and retries is not None
        and dispatched + retries == gateway_attempts
        and all(
            row.get("dispatch_status") in {"DISPATCHED", "NOT_DISPATCHED"}
            for row in gateway
        )
    )
    timestamp = instant(start)
    label = metadata.pop("scenario")
    if label and start.get("scenario_label") and label != start["scenario_label"]:
        raise ValueError("Scenario override conflicts with trace")
    if requests and len({row.get("model") for row in requests}) != 1:
        raise ValueError("A trace segment must use one model for run-level pricing")
    run = Run(
        metadata=make_metadata(
            path=path,
            source="Task 015",
            group=group,
            **metadata,
            execution_id=identity["execution_id"],
            run_id=identity["run_id"],
            scenario_id=label or start.get("scenario_label"),
            commit_sha=start.get("commit_sha"),
            model=requests[0].get("model") if requests else start.get("model"),
            model_parameters=end.get("model_parameters"),
            budget_configuration=start.get("budget"),
            execution_date=timestamp.date().isoformat() if timestamp else None,
            delivery_status=end.get("status"),
        ),
        events=events,
        actions=[
            {
                "action_id": f"event:{row['sequence']}",
                "kind": row.get("decision_type", "UNKNOWN"),
            }
            for row in by_type["decision_result"]
        ],
    )
    run.efficiency = {
        "llm_calls": metric(
            len(exchanges) if exchanges is not None else None,
            "Adapter model_request, reconciled to its response or failure",
        ),
        "decision_turns": metric(
            decision_turns,
            "Graph decision-turn counter",
            "NOT_INSTRUMENTED"
            if complete and "decision_turns" not in end
            else "NOT_RECORDED",
        ),
        "tool_proposals": metric(
            sum(c.get("action_type") == "CALL_TOOL" for c in candidates)
            if candidates_complete
            else None,
            "parseable CALL_TOOL candidates, including discarded",
        ),
        **{
            f"{status}_proposals": metric(
                sum(c.get("disposition") == status for c in candidates)
                if candidates_complete
                else None,
                "model_response candidates",
            )
            for status in ("accepted", "discarded", "rejected")
        },
        "tool_dispatches": metric(
            dispatched if gateway_complete else None,
            "Gateway invocations with at least one handler attempt",
        ),
        "gateway_attempts": metric(
            gateway_attempts,
            "execution_finished counter counts reserved handler attempts",
        ),
        "http_attempts": metric(
            None, "Task 015 has no HTTP transport counter", "NOT_INSTRUMENTED"
        ),
        "retries": metric(
            retries if gateway_complete else None,
            "Gateway retry_count",
        ),
        "cache_hits": metric(
            sum(row.get("status") in {"HIT", "REUSE"} for row in by_type["tool_cache"])
            if complete
            else None,
            "tool_cache HIT or REUSE",
        ),
        "total_latency_ms": metric(
            end.get("total_latency_ms") if complete else None, "execution_finished"
        ),
        "model_latency_ms": metric(
            total([row.get("request_latency_ms") for row, _ in exchanges])
            if exchanges is not None
            else None,
            "model_response and model_request_failed",
        ),
        "tool_latency_ms": metric(
            total(
                [
                    row.get("latency_ms")
                    for row in gateway
                    if row.get("dispatch_status") == "DISPATCHED"
                ]
            )
            if gateway_complete
            else None,
            "Gateway elapsed including retries",
        ),
        "ledger_patches_proposed": metric(
            len(by_type["ledger_patch_proposed"]) if complete else None,
            "ledger_patch_proposed",
        ),
        "ledger_patches_committed": metric(
            len(by_type["ledger_patch_committed"]) if complete else None,
            "ledger_patch_committed",
        ),
    }
    raw_events = by_type["provider_response_raw"]
    normalized = [
        usage_tokens(row.get("usage") or {}, raw)
        for row, raw in exchanges or []
        if row["event"] == "model_response"
    ]
    for destination in (
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "cached_input_tokens",
        "reasoning_tokens",
    ):
        run.resources[destination] = metric(
            total([row[destination] for row in normalized])
            if exchanges is not None and len(normalized) == len(exchanges)
            else None,
            "Per-response adapter or compatible provider usage fields",
        )
    raw_usage = [row.get("usage") for row in raw_events]
    run.resources["provider_usage"] = metric(
        raw_usage if any(raw_usage) else None, "raw provider_response_raw usage"
    )
    run.resources["trace_complete"] = metric(
        complete, "start, end and contiguous sequence"
    )
    run.artifact_ids = {
        row["artifact_id"]
        for row in by_type["artifact_persisted"]
        if row.get("artifact_id")
    }
    run.artifact_inventory_complete = complete
    run.resources["artifact_count"] = metric(
        len(run.artifact_ids) if complete else None, "distinct artifact_persisted IDs"
    )
    observed = {
        row["artifact_id"]: row
        for row in by_type["tool_observation"]
        if row.get("artifact_id") and row.get("status") == "PERSISTED"
    }
    known_stages = all(isinstance(row.get("stage"), str) for row in gateway)
    observed_results_complete = not known_stages or sum(
        row["stage"] == "result" for row in gateway
    ) == len(observed)
    run.resources["tool_returned_records"] = metric(
        total([_record_count(row) for row in observed.values()])
        if gateway_complete and observed_results_complete
        else None,
        "Persisted list rows per distinct observation; scalar payloads excluded only when identified",
    )
    for row in by_type["decision_result"]:
        output = row.get("output")
        if isinstance(output, dict):
            aid = output.get("artifact_ref")
            detail = output.get("observation")
            if aid in observed and isinstance(detail, dict):
                run.observations[aid] = {
                    "source": observed[aid].get("tool_name"),
                    "content": detail,
                    "persisted": observed[aid],
                }
    run.resources["observation_payloads_complete"] = metric(
        complete and run.observations.keys() == observed.keys(),
        "Successful observation IDs matched to recorded decision payloads",
    )
    if final is not None:
        run.report_refs = (
            recorded_refs(final, "report_artifact_refs")
            if "report_artifact_refs" in final
            else item_refs(final.get("claims"))
        )
        run.ledger_refs = item_refs(final.get("ledger_items"))
    run.resources["structured_claims"] = metric(
        None,
        "Task 015 records the report text and report-level references",
        "NOT_INSTRUMENTED",
    )
    return run


def load_history(path: Path, group: str) -> list[Run]:
    rows = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Expected a nonempty historical export array")
    return [_history_run(path, group, row) for row in rows]


def _history_run(path: Path, group: str, row: Event) -> Run:
    run = Run(
        metadata=make_metadata(
            path=path,
            group=group,
            source="historical export",
            execution_id=row.get("execution_id"),
            scenario_id=row.get("case"),
            sample_number=row.get("run"),
            delivery_status=row.get("outcome"),
        )
    )
    trace = row.get("trace")
    run.actions = [
        {"action_id": f"turn:{entry['turn']}", "kind": proposal["type"]}
        for entry in trace or []
        if (proposal := entry.get("proposal")) and proposal.get("type")
    ]
    run.efficiency = {
        "llm_calls": metric(
            None, "response count is not an API-request counter", "NOT_INSTRUMENTED"
        ),
        "decision_turns": metric(row.get("turns"), "historical turns"),
        "selected_tool_proposals": metric(
            sum(action["kind"] == "CALL_TOOL" for action in run.actions)
            if trace is not None
            else None,
            "saved selected proposals only",
        ),
        "gateway_attempts": metric(
            row.get("tool_calls"), "historical budget.tool_calls, including retries"
        ),
        "total_latency_ms": metric(
            round(row["seconds"] * 1000)
            if number(row.get("seconds")) is not None
            else None,
            "historical seconds",
        ),
    }
    run.resources = {
        "sandbox_unchanged": metric(
            row.get("sandbox_equal"), "sandbox snapshot comparison"
        ),
        "historical_refs_present": metric(
            row.get("valid_refs"), "historical reference check"
        ),
        "usage_responses": metric(
            row.get("usage_responses"), "historical usage response count"
        ),
    }
    for metric_name, key in (
        ("input_tokens", "input_tokens"),
        ("output_tokens", "output_tokens"),
        ("cached_input_tokens", "cache_read"),
        ("total_tokens", "total_tokens"),
    ):
        # A partial sum is not a run total. Historical cache_read defaults absent reports to 0.
        value = (
            row.get(key)
            if row.get("turns") and row.get("turns") == row.get("usage_responses")
            else None
        )
        if key == "cache_read" and not value:
            value = None
        run.resources[metric_name] = metric(
            value, "historical aggregate; per-response usage absent"
        )
    if isinstance(artifacts := row.get("artifacts"), list):
        run.artifact_ids = {a["artifact_id"] for a in artifacts}
        run.artifact_inventory_complete = True
        run.resources["artifact_count"] = metric(
            len(run.artifact_ids), "historical Artifact snapshot"
        )
        run.observations = {
            a["artifact_id"]: a
            for a in artifacts
            if a.get("artifact_type") == "OBSERVATION"
            and a.get("producer_kind") == "TOOL"
            and "observed_at" in a.get("content", {})
        }
        run.resources["observation_payloads_complete"] = metric(
            True, "Historical export includes persisted Artifact payloads"
        )
        run.resources["tool_returned_records"] = metric(
            sum(
                len(a["content"]["items"])
                for a in run.observations.values()
                if isinstance(a["content"].get("items"), list)
            ),
            "persisted list results only",
        )
    if "outputs" in row:
        run.report_refs = refs(row["outputs"], "references")
    if isinstance(ledger := row.get("ledger"), dict):
        run.ledger_refs = item_refs(ledger.get("items"))
        run.efficiency["final_ledger_revision"] = metric(
            ledger.get("revision"), "historical Ledger snapshot"
        )
    return run
