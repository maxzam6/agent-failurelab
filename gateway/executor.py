"""Read-only Gateway policy, bounded retries and redacted outcomes."""

import asyncio
import json
import math
from collections.abc import Callable
from dataclasses import dataclass

from pydantic import JsonValue, ValidationError

from agent.trace import trace_event
from gateway.contracts import ToolResponse
from gateway.registry import ToolRegistry
from runtime.clock import elapsed, monotonic_now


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
    details: JsonValue = None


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
        started = monotonic_now()

        def observed(
            outcome: ToolOutcome,
            *,
            stage: str,
            normalized: dict[str, JsonValue] | None = None,
        ) -> ToolOutcome:
            trace_event(
                "gateway_execution",
                tool_name=name,
                original_arguments=arguments,
                normalized_arguments=normalized,
                service_id=(normalized or arguments).get("service_id"),
                policy_validation=(
                    "ACCEPTED"
                    if stage in {"dispatch", "result", "budget"}
                    else "NOT_REACHED"
                    if stage in {"registration", "argument_validation"}
                    else "REJECTED"
                ),
                stage=stage,
                dispatch_status="DISPATCHED" if outcome.attempts else "NOT_DISPATCHED",
                retry_count=max(0, outcome.attempts - 1),
                latency_ms=round(elapsed(started, monotonic_now()) * 1000),
                error_code=outcome.code,
                result_source=outcome.response.source if outcome.response else None,
            )
            return outcome

        tool = self._registry.get(name)
        if tool is None:
            return observed(
                ToolOutcome(code="TOOL_NOT_REGISTERED"), stage="registration"
            )
        if tool.contract.effect != "READ_ONLY":
            return observed(
                ToolOutcome(code="SIDE_EFFECT_DENIED"), stage="effect_policy"
            )
        if not self._permissions.issuperset(tool.contract.required_permissions):
            return observed(
                ToolOutcome(code="TOOL_PERMISSION_DENIED"), stage="permission_policy"
            )
        try:
            parameters = tool.input_model.model_validate_json(
                json.dumps(arguments, allow_nan=False)
            )
        except ValidationError as exc:
            fields = tool.input_model.model_fields
            return observed(
                ToolOutcome(
                    code="TOOL_INPUT_INVALID",
                    details={
                        "fields": [
                            {
                                "field": str(err["loc"][0])
                                if err["loc"] and err["loc"][0] in fields
                                else "arguments",
                                "rule": err["type"],
                            }
                            for err in exc.errors(
                                include_input=False,
                                include_context=False,
                                include_url=False,
                            )[:8]
                        ]
                    },
                ),
                stage="argument_validation",
            )
        except (ValueError, TypeError, RecursionError):
            return observed(
                ToolOutcome(code="TOOL_INPUT_INVALID"), stage="argument_validation"
            )
        normalized = parameters.model_dump(mode="json", exclude_none=True)
        if not tool.allows_resource(parameters):
            return observed(
                ToolOutcome(code="TOOL_RESOURCE_DENIED"),
                stage="resource_policy",
                normalized=normalized,
            )
        for attempt in range(1, self._max_attempts + 1):
            if not reserve_attempt():
                return observed(
                    ToolOutcome(code="TOOL_BUDGET_EXHAUSTED", attempts=attempt - 1),
                    stage="budget",
                    normalized=normalized,
                )
            try:
                async with asyncio.timeout(self._timeout):
                    response = await tool.handler(parameters)
                return observed(
                    ToolOutcome(response, tool.producer_id, attempts=attempt),
                    stage="result",
                    normalized=normalized,
                )
            except ToolFailure as exc:
                code, retryable = exc.code, exc.retryable
            except TimeoutError:
                code, retryable = "TOOL_TIMEOUT", True
            except Exception:  # noqa: BLE001 - redact errors at the execution boundary
                code, retryable = "TOOL_EXECUTION_ERROR", False
            if not retryable or attempt == self._max_attempts:
                return observed(
                    ToolOutcome(
                        producer_id=tool.producer_id,
                        code=code,
                        retryable=retryable,
                        attempts=attempt,
                    ),
                    stage="dispatch",
                    normalized=normalized,
                )
        raise AssertionError("Gateway retry budget is positive.")
