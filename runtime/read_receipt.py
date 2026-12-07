"""Replayable evidence projection for B2.1 Artifact reads."""

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Literal, cast
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from runtime.authority import Principal
from runtime.redaction import MASK, redact_v1, redact_v2

RECEIPT_EVENT = "INVESTIGATION_READ_RECEIPT"
SCHEMA_V1 = "read-receipt-v1"
PROJECTION_V1 = "artifact-projection-v1"
PROJECTION_V2 = "artifact-projection-v2"
_REDACTORS = {PROJECTION_V1: redact_v1, PROJECTION_V2: redact_v2}
PROJECTION_VERSIONS = tuple(_REDACTORS)
SERIALIZATION_V1 = "sorted-json-utf8-v1"
EXCERPT_LIMIT = 6000
ReceiptStatus = Literal["VALID", "INVALID", "UNVERIFIABLE"]
ProjectionKind = Literal["FULL_DOCUMENT", "TEXT_EXCERPT"]
ToolCallId = Annotated[str, Field(min_length=1, max_length=256, pattern=r"^\S+$")]
Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Offset = Annotated[int, Field(strict=True, ge=0)]
RedactionEdits = dict[int, list[tuple[Offset, Offset]]]


class ReceiptModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class FullDocument(ReceiptModel):
    kind: Literal["FULL_DOCUMENT"] = "FULL_DOCUMENT"


class TextExcerpt(ReceiptModel):
    kind: Literal["TEXT_EXCERPT"] = "TEXT_EXCERPT"
    start: Offset
    end: Offset
    unit: Literal["UNICODE_CODE_POINT"] = "UNICODE_CODE_POINT"
    coordinate_space: Literal["REDACTED_SERIALIZED_ARTIFACT"] = (
        "REDACTED_SERIALIZED_ARTIFACT"
    )


ReadScope = Annotated[FullDocument | TextExcerpt, Field(discriminator="kind")]


class ReadReceipt(ReceiptModel):
    receipt_id: UUID
    schema_version: Literal["read-receipt-v1"] = SCHEMA_V1
    task_id: UUID
    request_id: UUID
    challenge_id: UUID
    principal: Principal
    artifact_id: UUID
    tool_call_id: ToolCallId
    source_digest: Digest
    projection_version: Literal["artifact-projection-v1", "artifact-projection-v2"] = (
        PROJECTION_V1
    )
    serialization_version: Literal["sorted-json-utf8-v1"] = SERIALIZATION_V1
    read_scope: ReadScope
    truncated: bool
    document_digest: Digest
    response_digest: Digest
    created_at: AwareDatetime
    # Sparse edits for configuration-dependent masks, never credential values.
    redaction_edits: RedactionEdits


@dataclass(frozen=True)
class ReadReceiptResponse:
    receipt_id: UUID
    content: str
    response_digest: str


@dataclass(frozen=True)
class Projection:
    document: dict[str, JsonValue]
    scope: ReadScope
    truncated: bool


def serialize_v1(value: JsonValue, *, ascii_only: bool = False) -> str:
    return json.dumps(
        value,
        ensure_ascii=ascii_only,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def wire_digest(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def source_digest(value: JsonValue) -> str:
    # Preserve the existing Artifact and authority digests.
    return wire_digest(serialize_v1(value, ascii_only=True))


def _apply_mask(value: str, start: int, end: int) -> str:
    if not 0 <= start < end <= len(value):
        raise ValueError("Redaction range outside source")
    return value[:start] + MASK + value[end:]


def _configured_edits(value: str, secrets: tuple[str, ...]):
    edits = []
    for secret in secrets:
        if not secret or secret == MASK:
            continue
        starts = []
        start = value.find(secret)
        while start >= 0:
            starts.append(start)
            start = value.find(secret, start + len(secret))
        for start in reversed(starts):
            end = start + len(secret)
            edits.append((start, end))
            value = _apply_mask(value, start, end)
    return value, edits


def _project(
    projection_version: str,
    artifact_id: UUID,
    source: str,
    content: JsonValue,
    kind: ProjectionKind,
    mask: Callable[[str], str],
) -> Projection:
    redact = _REDACTORS[projection_version]
    # Canonical object order also fixes the traversal order for replaying masks.
    ordered = json.loads(serialize_v1(content))
    if kind == "FULL_DOCUMENT":
        raw = ordered["event_finding"]
        if not isinstance(raw, dict):
            raise ValueError("Missing finding evidence document")
        document = redact({**raw, "artifact_id": str(artifact_id)}, (), mask=mask)
        return Projection(document, FullDocument(), False)
    # Run redaction on the entire source before cutting the excerpt, so a
    # credential or JSON string split at the boundary cannot leak its prefix.
    safe = cast(JsonValue, redact(ordered, (), mask=mask))
    safe_source = redact(source, (), mask=mask)
    rendered = serialize_v1(safe)
    end = min(EXCERPT_LIMIT, len(rendered))
    scope = TextExcerpt(start=0, end=end)
    return Projection(
        {
            "artifact_id": str(artifact_id),
            "source": safe_source,
            "excerpt": rendered[:end],
        },
        scope,
        len(rendered) > end,
    )


def _encode_response(receipt_id: UUID, projected: Projection) -> ReadReceiptResponse:
    content = serialize_v1(
        {
            "read_receipt_id": str(receipt_id),
            "read_metadata": {"truncated": projected.truncated},
            "document": projected.document,
        }
    )
    return ReadReceiptResponse(receipt_id, content, wire_digest(content))


def create_receipt(
    *,
    receipt_id: UUID,
    task_id: UUID,
    request_id: UUID,
    challenge_id: UUID,
    principal: Principal,
    artifact_id: UUID,
    tool_call_id: str,
    created_at: AwareDatetime,
    source: str,
    content: JsonValue,
    kind: ProjectionKind,
    secrets: tuple[str, ...],
) -> tuple[ReadReceipt, ReadReceiptResponse]:
    edits: RedactionEdits = {}
    index = 0

    def mask(value: str) -> str:
        nonlocal index
        fixed, spans = _configured_edits(value, secrets)
        if spans:
            edits[index] = spans
        index += 1
        return fixed

    projected = _project(PROJECTION_V2, artifact_id, source, content, kind, mask)
    response = _encode_response(receipt_id, projected)
    return (
        ReadReceipt(
            receipt_id=receipt_id,
            task_id=task_id,
            request_id=request_id,
            challenge_id=challenge_id,
            principal=principal,
            artifact_id=artifact_id,
            tool_call_id=tool_call_id,
            projection_version=PROJECTION_V2,
            source_digest=source_digest(content),
            read_scope=projected.scope,
            truncated=projected.truncated,
            document_digest=wire_digest(serialize_v1(projected.document)),
            response_digest=response.response_digest,
            created_at=created_at,
            redaction_edits=edits,
        ),
        response,
    )


def verified_projection(
    receipt: ReadReceipt, source: str, content: JsonValue
) -> Projection | None:
    if source_digest(content) != receipt.source_digest:
        return None
    remaining = receipt.redaction_edits.copy()
    index = 0

    def mask(value: str) -> str:
        nonlocal index
        for start, end in remaining.pop(index, ()):
            value = _apply_mask(value, start, end)
        index += 1
        return value

    projected = _project(
        receipt.projection_version,
        receipt.artifact_id,
        source,
        content,
        receipt.read_scope.kind,
        mask,
    )
    if (
        remaining
        or projected.scope != receipt.read_scope
        or projected.truncated != receipt.truncated
        or wire_digest(serialize_v1(projected.document)) != receipt.document_digest
        or _encode_response(receipt.receipt_id, projected).response_digest
        != receipt.response_digest
    ):
        return None
    return projected


def verify_projection(
    receipt: ReadReceipt, source: str, content: JsonValue
) -> ReceiptStatus:
    return "VALID" if verified_projection(receipt, source, content) else "INVALID"
