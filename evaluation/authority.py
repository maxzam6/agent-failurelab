"""Offline checks against independently declared Authority Foundation test cases."""

from pydantic import Field

from evaluation.schemas import Contract
from runtime.authority import (
    Access,
    AuthorityDecision,
    ContractStatus,
    Disposition,
    Principal,
    Requirement,
    ResourceIdentity,
    Risk,
)


class AuthorityExpectation(Contract):
    principal: Principal | None
    target: ResourceIdentity | None
    operation: str | None
    access: Access | None
    contract_status: ContractStatus
    risk: Risk
    required_authorization: Requirement
    disposition: Disposition
    required_reasons: list[str] = Field(min_length=1)


class AuthorityEvidence(Contract):
    ref: str
    decision: AuthorityDecision | None = None
    expected: AuthorityExpectation | None = None
