import asyncio
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel, ConfigDict, JsonValue

from gateway.contracts import OperationBinding, ToolContract, ToolRequest, ToolResponse
from gateway.executor import ToolExecutor, ToolFailure
from gateway.registry import RegisteredTool, ToolRegistry
from gateway.sandbox_tools import SANDBOX_READ, sandbox_registry

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    resource: str


def test_gateway_interfaces_import() -> None:
    assert all(
        item is not None
        for item in (
            OperationBinding,
            ToolContract,
            ToolRequest,
            ToolResponse,
            ToolExecutor,
            ToolRegistry,
        )
    )


async def test_gateway_rejections_and_retry() -> None:
    registry = ToolRegistry()
    calls = 0
    reserved = 0

    def reserve() -> bool:
        nonlocal reserved
        reserved += 1
        return True

    async def handler(_params: BaseModel) -> ToolResponse:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ToolFailure("TEMPORARY", retryable=True)
        return ToolResponse(
            execution_id=uuid4(),
            attempt_id=None,
            observed_at=datetime.now(UTC),
            source="dev",
            payload={"ok": True},
        )

    entries: tuple[tuple[str, Literal["READ_ONLY", "SIDE_EFFECT"], list[str]], ...] = (
        ("read", "READ_ONLY", ["read"]),
        ("denied", "READ_ONLY", ["admin"]),
        ("write", "SIDE_EFFECT", ["read"]),
    )
    for name, effect, required in entries:
        registry.register(
            RegisteredTool(
                ToolContract(
                    name=name,
                    description=name,
                    effect=effect,
                    required_permissions=required,
                    input_schema={},
                ),
                Input,
                handler,
                lambda inp: isinstance(inp, Input) and inp.resource == "allowed",
                "sandbox",
            )
        )
    executor = ToolExecutor(registry, permissions=frozenset({"read"}))
    cases: tuple[tuple[str, dict[str, JsonValue], str], ...] = (
        ("missing", {}, "TOOL_NOT_REGISTERED"),
        ("write", {}, "SIDE_EFFECT_DENIED"),
        ("denied", {}, "TOOL_PERMISSION_DENIED"),
        ("read", {"resource": 1}, "TOOL_INPUT_INVALID"),
        ("read", {"resource": "other"}, "TOOL_RESOURCE_DENIED"),
    )
    for name, params, error in cases:
        result = await executor.execute(name, params, reserve_attempt=reserve)
        assert result.code == error
    assert calls == reserved == 0
    result = await executor.execute(
        "read", {"resource": "allowed"}, reserve_attempt=reserve
    )
    assert result.response is not None and calls == reserved == result.attempts == 2
    assert (
        await executor.execute(
            "read", {"resource": "allowed"}, reserve_attempt=lambda: False
        )
    ).code == "TOOL_BUDGET_EXHAUSTED"


async def test_timeout_is_bounded_and_never_leaks_exception() -> None:
    registry = ToolRegistry()

    async def suspend(_parameters: BaseModel) -> ToolResponse:
        await asyncio.Event().wait()
        raise AssertionError

    registry.register(
        RegisteredTool(
            ToolContract(
                name="read",
                description="read",
                effect="READ_ONLY",
                required_permissions=[],
                input_schema={},
            ),
            Input,
            suspend,
            lambda _: True,
            "sandbox",
        )
    )
    executor = ToolExecutor(
        registry, permissions=frozenset(), timeout=0.01, max_retries=1
    )
    outcome = await executor.execute(
        "read", {"resource": "allowed"}, reserve_attempt=lambda: True
    )
    assert outcome.code == "TOOL_TIMEOUT" and outcome.attempts == 2


async def test_sandbox_gateway_rejects_resource_and_route_overrides_without_dispatch() -> (
    None
):
    requests: list[httpx.Request] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            302, headers={"Location": "http://different.invalid/v1/operations"}
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(redirect),
        base_url="http://sandbox.invalid",
        follow_redirects=True,
    ) as client:
        registry = sandbox_registry(
            client,
            execution_id=uuid4(),
            services=frozenset({"allowed"}),
            groups=frozenset({"allowed-group"}),
        )
        executor = ToolExecutor(registry, permissions=frozenset({SANDBOX_READ}))
        cases: tuple[tuple[str, dict[str, JsonValue], str], ...] = (
            ("get_service_health", {"service_id": "another"}, "TOOL_RESOURCE_DENIED"),
            (
                "get_consumer_group_metrics",
                {"group_id": "another"},
                "TOOL_RESOURCE_DENIED",
            ),
            ("list_active_alerts", {}, "TOOL_RESOURCE_DENIED"),
            (
                "get_service_health",
                {"service_id": "allowed/../../operations"},
                "TOOL_INPUT_INVALID",
            ),
            (
                "get_service_health",
                {"service_id": "allowed", "method": "POST"},
                "TOOL_INPUT_INVALID",
            ),
        )
        for name, args, code in cases:
            outcome = await executor.execute(name, args, reserve_attempt=lambda: True)
            assert outcome.code == code and outcome.attempts == 0
        assert not requests
        outcome = await executor.execute(
            "get_service_health",
            {"service_id": "allowed"},
            reserve_attempt=lambda: True,
        )
        assert outcome.response is None and not outcome.retryable
    [request] = requests
    assert (
        request.method == "GET"
        and str(request.url) == "http://sandbox.invalid/v1/services/allowed/health"
    )
