"""Fixed HTTP mappings and trusted resource scope for Sandbox tools."""

import json
from collections.abc import Callable
from typing import Annotated, Literal
from uuid import UUID

import httpx
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationError,
)

from gateway.contracts import ToolContract, ToolResponse
from gateway.executor import ToolFailure
from gateway.registry import RegisteredTool, ToolRegistry
from sandbox.broker_provenance import BROKER_RECORD_TOOL, read_broker_record

SANDBOX_PRODUCER = "exchange-infrastructure-sandbox"
SANDBOX_READ = "sandbox:read"
MAX_RESPONSE_BYTES = 65536
ResourceId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")]
Route = Callable[[BaseModel], tuple[str, dict[str, str]]]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class PageInput(Input):
    limit: Annotated[int, Field(strict=True, ge=1, le=50)] = 20
    cursor: Annotated[str, Field(max_length=400)] | None = None


class ServiceInput(Input):
    service_id: ResourceId


class ServicePage(PageInput, ServiceInput):
    pass


class AlertInput(PageInput):
    service_id: ResourceId | None = None


class LogsInput(ServicePage):
    start: AwareDatetime
    end: AwareDatetime
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] | None = None
    deployment_id: ResourceId | None = None


class MetricsInput(PageInput):
    group_id: ResourceId
    topic: ResourceId | None = None
    partition: Annotated[int, Field(strict=True, ge=0)] | None = None


class BrokerRecordInput(Input):
    service_id: Literal["broker-simulator"]
    topic: Literal["order-events"]
    partition: Annotated[int, Field(ge=0)]
    offset: Annotated[int, Field(ge=0, le=2**63 - 1)]


def metrics_query_key(arguments: dict[str, JsonValue]) -> str | None:
    """Normalize equivalent filters while preserving pagination and scope."""
    try:
        return MetricsInput.model_validate_json(
            json.dumps(arguments, allow_nan=False)
        ).model_dump_json()
    except (ValidationError, ValueError, TypeError, RecursionError):
        return None  # Leave rejection and error reporting to the Gateway.


class Observation(BaseModel):
    model_config = ConfigDict(extra="allow")

    source: Literal["exchange-infrastructure-sandbox"]
    observed_at: AwareDatetime
    completeness: Literal["COMPLETE", "PARTIAL"]


def _route(section: str) -> Route:
    def resolve(parameters: BaseModel) -> tuple[str, dict[str, str]]:
        data = parameters.model_dump(mode="json", exclude_none=True)
        if section == "alerts":
            data["status"] = "ACTIVE"
            return "/v1/alerts", {key: str(value) for key, value in data.items()}
        resource = data.pop("group_id" if section == "metrics" else "service_id")
        prefix = "consumer-groups" if section == "metrics" else "services"
        return f"/v1/{prefix}/{resource}/{section}", {
            key: str(value) for key, value in data.items()
        }

    return resolve


def sandbox_registry(
    client: httpx.AsyncClient,
    *,
    execution_id: UUID,
    services: frozenset[str],
    groups: frozenset[str],
) -> ToolRegistry:
    registry = ToolRegistry()

    def allowed(parameters: BaseModel) -> bool:
        if isinstance(parameters, (ServiceInput, BrokerRecordInput)):
            return parameters.service_id in services
        if isinstance(parameters, AlertInput):
            return parameters.service_id in services
        if isinstance(parameters, MetricsInput):
            return parameters.group_id in groups
        return False

    def handler(route: Route):
        async def fetch(parameters: BaseModel) -> ToolResponse:
            path, query = route(parameters)
            try:
                async with client.stream(
                    "GET", path, params=query, follow_redirects=False
                ) as response:
                    if response.status_code != 200:
                        code = {
                            401: "SANDBOX_UNAUTHORIZED",
                            403: "SANDBOX_UNAUTHORIZED",
                            404: "SANDBOX_RESOURCE_NOT_FOUND",
                            422: "SANDBOX_REQUEST_INVALID",
                        }.get(response.status_code, "SANDBOX_UNAVAILABLE")
                        raise ToolFailure(
                            code, retryable=response.status_code in {429, 502, 503, 504}
                        )
                    payload_bytes = bytearray()
                    async for chunk in response.aiter_bytes(chunk_size=8192):
                        payload_bytes.extend(chunk)
                        if len(payload_bytes) > MAX_RESPONSE_BYTES:
                            raise ToolFailure("SANDBOX_RESPONSE_TOO_LARGE")
            except httpx.TransportError:
                raise ToolFailure("SANDBOX_TRANSPORT_ERROR", retryable=True) from None
            try:
                envelope = Observation.model_validate_json(payload_bytes)
                payload: JsonValue = json.loads(payload_bytes)
                # The cache and database only accept finite JSON values.
                json.dumps(payload, allow_nan=False)
            except (ValidationError, ValueError, RecursionError):
                raise ToolFailure("SANDBOX_RESPONSE_INVALID") from None
            if isinstance(parameters, BrokerRecordInput):
                record = read_broker_record(payload)
                if record is None or (
                    record.identity.topic,
                    record.identity.partition,
                    record.identity.offset,
                ) != (parameters.topic, parameters.partition, parameters.offset):
                    raise ToolFailure("SANDBOX_BROKER_RECORD_MISMATCH")
            return ToolResponse(
                execution_id=execution_id,
                attempt_id=None,
                observed_at=envelope.observed_at,
                source=SANDBOX_PRODUCER,
                payload=payload,
            )

        return fetch

    for name, section, description, model in (
        (
            "list_active_alerts",
            "alerts",
            "Read active alerts for an authorized service. Provide service_id.",
            AlertInput,
        ),
        (
            "get_service_health",
            "health",
            "Read current health, deployment and projection progress.",
            ServiceInput,
        ),
        (
            "query_service_logs",
            "logs",
            "Read logs in a bounded timezone-aware time window.",
            LogsInput,
        ),
        (
            "get_deployment_history",
            "deployments",
            "Read deployment history and current deployment.",
            ServicePage,
        ),
        (
            BROKER_RECORD_TOOL,
            "broker-record",
            (
                "Read the original Broker record at the investigated offset and obtain independent "
                "Schema and parser evidence. Provide service_id, topic, partition and offset."
            ),
            BrokerRecordInput,
        ),
        (
            "get_consumer_group_metrics",
            "metrics",
            "Read watermarks, offsets and computed lag.",
            MetricsInput,
        ),
        (
            "get_service_dependencies",
            "dependencies",
            "Read direct upstream dependencies.",
            ServicePage,
        ),
    ):
        registry.register(
            RegisteredTool(
                contract=ToolContract(
                    name=name,
                    description=description,
                    input_schema=model.model_json_schema(),
                    effect="READ_ONLY",
                    required_permissions=[SANDBOX_READ],
                ),
                input_model=model,
                handler=handler(_route(section)),
                allows_resource=allowed,
                producer_id=SANDBOX_PRODUCER,
            )
        )
    return registry
