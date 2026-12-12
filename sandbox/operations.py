"""Canonical Sandbox operation contracts. Production Sandbox exposes reads only."""

from hashlib import sha256
from json import dumps
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

Identifier = Annotated[
    str, Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_.:-]+$")
]


class BusinessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    environment_id: Identifier
    resource_id: Identifier
    action: Literal["ROLLBACK_DEPLOYMENT"]
    expected_current_version: Identifier
    expected_generation: Annotated[int, Field(strict=True, ge=0, lt=2**53)]
    target_version: Identifier

    def fingerprint(self) -> str:
        # Restricted ASCII strings and integer fields give one canonical byte encoding.
        return sha256(
            dumps(self.model_dump(), sort_keys=True, separators=(",", ":")).encode(
                "ascii"
            )
        ).hexdigest()


class CanaryBusinessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    environment_id: Identifier
    resource_id: Literal["sandbox-diagnostic-canary"]
    action: Literal["RESTORE_CANARY_COLLECTION", "PAUSE_CANARY_COLLECTION"]
    expected_generation: Annotated[int, Field(ge=0, lt=2**53)]

    def fingerprint(self) -> str:
        return sha256(
            dumps(self.model_dump(), sort_keys=True, separators=(",", ":")).encode(
                "ascii"
            )
        ).hexdigest()


class OperationRequest(BusinessRequest):
    operation_id: UUID
    attempt_id: UUID
    idempotency_key: Identifier
    payload_hash: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
    deadline: AwareDatetime

    def business(self) -> BusinessRequest:
        return BusinessRequest.model_validate(
            self.model_dump(include=set(BusinessRequest.model_fields))
        )


class CanaryOperationRequest(CanaryBusinessRequest):
    operation_id: UUID
    attempt_id: UUID
    idempotency_key: Identifier
    payload_hash: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
    deadline: AwareDatetime

    def business(self) -> CanaryBusinessRequest:
        return CanaryBusinessRequest.model_validate(
            self.model_dump(include=set(CanaryBusinessRequest.model_fields))
        )
