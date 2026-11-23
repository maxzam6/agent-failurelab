"""Opt-in, local, best-effort execution trace. Never an input to agent decisions."""

import hashlib
import json
import os
import re
import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

_CURRENT: ContextVar["ExecutionTrace | None"] = ContextVar("agent_trace", default=None)
_SECRET_KEY = re.compile(
    r"(^|[_-])(authorization|api[_-]?key|token|password|passwd|secret|credential|cookie)$",
    re.IGNORECASE,
)
_BEARER = re.compile(r"(?i)Bearer\s+[^\s\"']+")
_URL_PASSWORD = re.compile(r"(://[^:/\s]+:)[^@/\s]+(@)")
_INLINE_SECRET = re.compile(
    r"""(?i)(\b(?:api[_-]?key|authorization|password|passwd|secret|token|cookie)["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:basic\s+)?[^\s&,;}]+)"""
)
_HEADER_SECRET = re.compile(
    r"(?im)^(\s*(?:authorization|proxy-authorization|cookie|set-cookie)\s*:\s*)[^\r\n]+"
)
_OPENAI_STYLE_KEY = re.compile(r"\bsk-[A-Za-z0-9_-]{12,}\b")


def _sensitive_key(key: str) -> bool:
    return bool(_SECRET_KEY.search(key)) or key.lower() in {
        "accesstoken",
        "refreshtoken",
        "clientsecret",
        "set-cookie",
        "pwd",
    }


def _configured_secrets() -> tuple[str, ...]:
    secrets = [
        os.getenv(name) or ""
        for name in ("OPENAI_API_KEY", "SANDBOX_READ_TOKEN", "PGPASSWORD")
    ]
    for name in (
        "DATABASE_URL",
        "RUNTIME_DATABASE_URL",
        "SANDBOX_DATABASE_URL",
        "RUNTIME_TEST_DATABASE_URL",
    ):
        try:
            password = urlsplit(os.getenv(name) or "").password
        except ValueError:
            continue
        if password:
            secrets.extend((password, unquote(password)))
    return tuple(sorted(set(filter(None, secrets)), key=len, reverse=True))


def _redact(value: Any, secrets: tuple[str, ...]) -> Any:
    if isinstance(value, dict):
        return {
            str(key): "[REDACTED]"
            if _sensitive_key(str(key))
            else _redact(item, secrets)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_redact(item, secrets) for item in value]
    if isinstance(value, str):
        if value.lstrip().startswith(("{", "[")):
            try:
                decoded = json.loads(value)
            except ValueError:
                pass
            else:
                safe = _redact(decoded, secrets)
                if safe != decoded:
                    return json.dumps(safe, ensure_ascii=False)
                return value
        for secret in secrets:
            value = value.replace(secret, "[REDACTED]")
        value = _HEADER_SECRET.sub(r"\1[REDACTED]", value)
        value = _BEARER.sub("Bearer [REDACTED]", value)
        value = _URL_PASSWORD.sub(r"\1[REDACTED]\2", value)
        value = _INLINE_SECRET.sub(r"\1[REDACTED]", value)
        return _OPENAI_STYLE_KEY.sub("[REDACTED]", value)
    return value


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
        self._model_calls = 0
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
        self._started = datetime.now(UTC)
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

    def emit(self, kind: str, **data: Any) -> None:
        # The adapter emits one model_request per SDK call with SDK retries disabled.
        if kind == "model_request":
            self._model_calls += 1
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
            total_latency_ms=round(
                (datetime.now(UTC) - self._started).total_seconds() * 1000
            ),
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
