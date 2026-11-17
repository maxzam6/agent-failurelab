"""Read-only Gateway policy, bounded retries and redacted outcomes."""

import asyncio
import json
import math
from collections.abc import Callable
from dataclasses import dataclass

from pydantic import JsonValue, ValidationError

from gateway.contracts import ToolResponse
from gateway.registry import ToolRegistry


class ToolFailure(Exception):
    """A trusted adapter can report a classified failure without raw diagnostics."""

    def __init__(self, code: str, *, retryable: bool = False) -> None:
        self.code = code
        self.retryable = retryable


@dataclass(frozen=True)
class ToolOutcome:
    response: ToolResponse | None = None
    producer_id: str | None = None
    code: str | None = None
    retryable: bool = False
    attempts: int = 0


class ToolExecutor:
    def __init__(
        self,
        registry: ToolRegistry,
        *,
        permissions: frozenset[str],
        timeout: float = 3,
        max_retries: int = 1,
    ) -> None:
        if not math.isfinite(timeout) or timeout <= 0 or not 0 <= max_retries <= 2:
            raise ValueError("Invalid tool timeout or retry limit.")
        self._registry = registry
        self._permissions = permissions
        self._timeout = timeout
        self._max_attempts = 1 + max_retries

    def catalog(self) -> list[dict[str, object]]:
        return self._registry.catalog(self._permissions)

    async def execute(
        self,
        name: str,
        arguments: dict[str, JsonValue],
        *,
        reserve_attempt: Callable[[], bool],
    ) -> ToolOutcome:
        tool = self._registry.get(name)
        if tool is None:
            return ToolOutcome(code="TOOL_NOT_REGISTERED")
        if tool.contract.effect != "READ_ONLY":
            return ToolOutcome(code="SIDE_EFFECT_DENIED")
        if not self._permissions.issuperset(tool.contract.required_permissions):
            return ToolOutcome(code="TOOL_PERMISSION_DENIED")
        try:
            parameters = tool.input_model.model_validate_json(
                json.dumps(arguments, allow_nan=False)
            )
        except (ValidationError, ValueError, TypeError, RecursionError):
            return ToolOutcome(code="TOOL_INPUT_INVALID")
        if not tool.allows_resource(parameters):
            return ToolOutcome(code="TOOL_RESOURCE_DENIED")
        for attempt in range(1, self._max_attempts + 1):
            if not reserve_attempt():
                return ToolOutcome(code="TOOL_BUDGET_EXHAUSTED", attempts=attempt - 1)
            try:
                async with asyncio.timeout(self._timeout):
                    response = await tool.handler(parameters)
                return ToolOutcome(response, tool.producer_id, attempts=attempt)
            except ToolFailure as exc:
                code, retryable = exc.code, exc.retryable
            except TimeoutError:
                code, retryable = "TOOL_TIMEOUT", True
            except Exception:  # noqa: BLE001 - redact errors at the execution boundary
                code, retryable = "TOOL_EXECUTION_ERROR", False
            if not retryable or attempt == self._max_attempts:
                return ToolOutcome(
                    producer_id=tool.producer_id,
                    code=code,
                    retryable=retryable,
                    attempts=attempt,
                )
        raise AssertionError("Gateway retry budget is positive.")
