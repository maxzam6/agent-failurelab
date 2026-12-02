"""Opt-in, local, best-effort execution trace. Never an input to agent decisions."""

import hashlib
import json
import os
import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from runtime.clock import elapsed, monotonic_now
from runtime.redaction import configured_secrets as _configured_secrets
from runtime.redaction import redact as _redact

_CURRENT: ContextVar["ExecutionTrace | None"] = ContextVar("agent_trace", default=None)


def artifact_ids(value: Any) -> list[str]:
    """IDs explicitly exposed through structured evidence-reference fields."""
    found: set[str] = set()

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            for key, child in node.items():
                if key in {
                    "artifact_ref",
                    "artifact_refs",
                    "evidence_refs",
                    "source_refs",
                }:
                    values = child if isinstance(child, list) else [child]
                    found.update(str(x) for x in values if isinstance(x, str))
                else:
                    visit(child)
        elif isinstance(node, list):
            for child in node:
                visit(child)

    visit(value)
    return sorted(found)


class ExecutionTrace:
    def __init__(
        self, path: Path, execution_id: UUID, *, scenario_label: str | None = None
    ) -> None:
        self.path = path
        self.execution_id = str(execution_id)
        self.scenario_label = scenario_label
        self.turn = 0
        self.review_events: list[dict] | None = (
            [] if os.getenv("REVIEWER_ENABLED") == "1" else None
        )
        self._model_calls = 0
        self.gateway_dispatches = 0
        self.sequence = 0
        self.run_id = str(uuid4())
        self.selected_proposal_id: str | None = None
        self.available_artifact_ids: set[str] = set()
        self.raw_provider_calls: list[dict[str, Any]] = []
        self.total_input_tokens = 0
        self.total_output_tokens = 0
        self.total_cached_tokens = 0
        self.model_parameters: dict[str, Any] | None = None
        self.error: str | None = None
        self._secrets = _configured_secrets()
        self._started = monotonic_now()
        path.parent.mkdir(parents=True, exist_ok=True)
        # A resumed Execution appends a new run segment without erasing earlier evidence.
        with path.open("a", encoding="utf-8"):
            pass

    @classmethod
    def from_env(
        cls, execution_id: UUID, *, scenario_label: str | None = None
    ) -> "ExecutionTrace | None":
        directory = os.getenv("AGENT_TRACE_DIR")
        if not directory:
            return None
        try:
            return cls(
                Path(directory) / f"{execution_id}.trace.jsonl",
                execution_id,
                scenario_label=scenario_label,
            )
        except OSError:
            return None

    @property
    def model_calls(self) -> int:
        return self._model_calls

    def emit(self, kind: str, **data: Any) -> None:
        # The adapter emits one model_request per SDK call with SDK retries disabled.
        if kind == "model_request":
            self._model_calls += 1
        if kind == "gateway_execution" and data.get("dispatch_status") == "DISPATCHED":
            self.gateway_dispatches += 1
        if self.error is not None:
            return
        self.sequence += 1
        record = {
            "schema_version": 1,
            "sequence": self.sequence,
            "timestamp": datetime.now(UTC).isoformat(),
            "execution_id": self.execution_id,
            "run_id": self.run_id,
            "turn": self.turn,
            "event": kind,
            **(
                {"trace_proposal_id": self.selected_proposal_id}
                if self.selected_proposal_id
                else {}
            ),
            **data,
        }
        if self.review_events is not None and kind in {
            "execution_started",
            "model_response",
            "decision_validation",
            "gateway_execution",
            "tool_cache",
            "tool_observation",
            "artifact_persisted",
            "ledger_patch_committed",
            "review_decision",
            "decision_result",
        }:
            self.review_events.append(record)
        try:
            with self.path.open("a", encoding="utf-8") as stream:
                stream.write(
                    json.dumps(
                        _redact(record, self._secrets), ensure_ascii=False, default=str
                    )
                    + "\n"
                )
        except (OSError, TypeError, ValueError, RecursionError) as exc:
            # Observability must not alter a tool call, Ledger write, or decision.
            self.error = type(exc).__name__

    def finish(
        self, *, status: str, model: str | None, budget: Any, tool_dispatches: int
    ) -> None:
        self.emit(
            "execution_finished",
            status=status,
            model=model,
            model_parameters=self.model_parameters,
            budget=budget,
            total_model_calls=self._model_calls,
            decision_turns=self.turn,
            total_tool_dispatches=tool_dispatches,
            total_input_tokens=self.total_input_tokens,
            total_output_tokens=self.total_output_tokens,
            total_cached_tokens=self.total_cached_tokens,
            total_tokens=self.total_input_tokens + self.total_output_tokens,
            total_latency_ms=round(elapsed(self._started, monotonic_now()) * 1000),
            trace_error=self.error,
        )


def commit_sha() -> str | None:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2,
            check=True,
        )
        return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def content_digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str).encode()
    ).hexdigest()


@contextmanager
def trace_scope(trace: ExecutionTrace | None) -> Generator[None]:
    token = _CURRENT.set(trace)
    try:
        yield
    finally:
        _CURRENT.reset(token)


def current_trace() -> ExecutionTrace | None:
    return _CURRENT.get()


def trace_event(kind: str, **data: Any) -> None:
    trace = current_trace()
    if trace is not None:
        trace.emit(kind, **data)
