"""Versioned provenance for the Sandbox's original synthetic Broker bytes."""

from base64 import b64decode, b64encode
from hashlib import sha256
from json import dumps, loads
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from sandbox.scenario import BROKER
from sandbox.simulation import parses

BROKER_RECORD_TOOL = "read_broker_record"
BROKER_SCHEMA_SOURCE = "broker_schema_verification"
BROKER_PARSER_SOURCE = "broker_parser_comparison"
BROKER_ANALYSES = frozenset({BROKER_SCHEMA_SOURCE, BROKER_PARSER_SOURCE})
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Position = Annotated[int, Field(ge=0)]


class Provenance(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class BrokerSourceIdentity(Provenance):
    system: Literal["sandbox.stage1-broker"]
    environment_id: Annotated[str, Field(min_length=1, max_length=100)]
    topic: Annotated[str, Field(min_length=1, max_length=100)]
    partition: Position
    offset: Position


class BrokerRecord(Provenance):
    source_version: Literal["stage1-broker-record-v1"]
    identity: BrokerSourceIdentity
    payload_sha256: Digest
    payload_base64: Annotated[str, Field(max_length=4096)]
    operation_fingerprint: Digest

    @classmethod
    def capture(
        cls, identity: BrokerSourceIdentity, payload: bytes, fingerprint: str
    ) -> "BrokerRecord":
        return cls(
            source_version="stage1-broker-record-v1",
            identity=identity,
            payload_sha256=sha256(payload).hexdigest(),
            payload_base64=b64encode(payload).decode("ascii"),
            operation_fingerprint=fingerprint,
        )

    def verified_bytes(self) -> bytes:
        payload = b64decode(self.payload_base64, validate=True)
        if sha256(payload).hexdigest() != self.payload_sha256:
            raise ValueError("Broker record digest mismatch")
        return payload


class Analysis(Provenance):
    schema_version: Literal["broker-provenance-v1"]
    task_id: UUID
    execution_id: UUID
    source_artifact_id: UUID
    identity: BrokerSourceIdentity
    source_version: Literal["stage1-broker-record-v1"]
    payload_sha256: Digest
    operation_fingerprint: Digest


class SchemaVerification(Analysis):
    kind: Literal["BROKER_SCHEMA"]
    schema_id: Literal["sandbox.order-event-envelope-v1"]
    validator: Literal["sandbox.order-event-validator-v1"]
    schema_valid: bool


class ParserComparison(Analysis):
    kind: Literal["DECODER_COMPARISON"]
    v1_parser: Literal["sandbox.consumer-v1"]
    v2_parser: Literal["sandbox.consumer-v2"]
    v1_parses: bool
    v2_parses: bool


def read_broker_record(content: JsonValue) -> BrokerRecord | None:
    if (
        not isinstance(content, dict)
        or content.get("service_id") != BROKER
        or content.get("completeness") != "COMPLETE"
        or "broker_record" not in content
    ):
        return None
    try:
        record = BrokerRecord.model_validate(content["broker_record"])
        record.verified_bytes()
    except ValueError:
        return None
    return record


def analyze_broker_record(
    record: BrokerRecord, *, task_id: UUID, execution_id: UUID, source_artifact_id: UUID
) -> tuple[SchemaVerification, ParserComparison]:
    payload = record.verified_bytes()
    try:
        event = loads(payload)
    except (ValueError, UnicodeError, RecursionError):
        event = None
    # Broker validates the common envelope. Consumers validate their own quantity fields.
    schema_valid = (
        isinstance(event, dict)
        and isinstance(event.get("event_id"), str)
        and bool(event["event_id"])
        and any(
            type(value := event.get(field)) is int and value > 0
            for field in ("quantity", "qty")
        )
    )
    binding = Analysis(
        schema_version="broker-provenance-v1",
        task_id=task_id,
        execution_id=execution_id,
        source_artifact_id=source_artifact_id,
        identity=record.identity,
        source_version=record.source_version,
        payload_sha256=record.payload_sha256,
        operation_fingerprint=record.operation_fingerprint,
    )
    return (
        SchemaVerification.model_validate(
            {
                **binding.model_dump(),
                "kind": "BROKER_SCHEMA",
                "schema_id": "sandbox.order-event-envelope-v1",
                "validator": "sandbox.order-event-validator-v1",
                "schema_valid": schema_valid,
            }
        ),
        ParserComparison.model_validate(
            {
                **binding.model_dump(),
                "kind": "DECODER_COMPARISON",
                "v1_parser": "sandbox.consumer-v1",
                "v2_parser": "sandbox.consumer-v2",
                "v1_parses": parses("v1", payload),
                "v2_parses": parses("v2", payload),
            }
        ),
    )


def read_analysis(
    source: str, content: JsonValue
) -> SchemaVerification | ParserComparison | None:
    try:
        if source == BROKER_SCHEMA_SOURCE:
            return SchemaVerification.model_validate_json(dumps(content))
        if source == BROKER_PARSER_SOURCE:
            return ParserComparison.model_validate_json(dumps(content))
    except ValidationError:
        return None
    return None
