"""Mount only behind the application's configured human authentication boundary."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.exc import NoResultFound

from agent.repair_authorization import AuthorizationBlocked, RepairAuthorization
from runtime.permission_models import HumanDecision


class RevokeApprovalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    reason: str = Field(min_length=1, max_length=1000, pattern=r"\S")


def require_bearer_credential(
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Bearer authentication required")
    token = authorization[len("Bearer ") :].strip()
    if not token:
        raise HTTPException(401, "Bearer authentication required")
    return authorization


def repair_approval_router(authorization: RepairAuthorization) -> APIRouter:
    router = APIRouter(prefix="/tasks/{task_id}/repair-proposals")

    @router.get("/{proposal_id}")
    async def inspect(
        task_id: UUID,
        proposal_id: UUID,
        credential: Annotated[str, Depends(require_bearer_credential)],
    ) -> dict:
        try:
            return await authorization.inspect_proposal(
                task_id, proposal_id, credential=credential
            )
        except (AuthorizationBlocked, NoResultFound) as exc:
            raise HTTPException(404, "Repair proposal unavailable") from exc
        except PermissionError as exc:
            raise HTTPException(403, "Authenticated human operator required") from exc

    @router.post("/{proposal_id}/decision")
    async def decide(
        task_id: UUID,
        proposal_id: UUID,
        command: HumanDecision,
        credential: Annotated[str, Depends(require_bearer_credential)],
    ) -> dict:
        try:
            result = await authorization.decide(
                task_id, proposal_id, command, credential=credential
            )
            return result.model_dump(mode="json")
        except NoResultFound as exc:
            raise HTTPException(404, "Repair proposal unavailable") from exc
        except PermissionError as exc:
            raise HTTPException(403, "Authenticated human operator required") from exc

    @router.post("/{proposal_id}/revoke")
    async def revoke(
        task_id: UUID,
        proposal_id: UUID,
        command: RevokeApprovalRequest,
        credential: Annotated[str, Depends(require_bearer_credential)],
    ) -> dict:
        try:
            result = await authorization.revoke_approval(
                task_id, proposal_id, reason=command.reason, credential=credential
            )
            return result.model_dump(mode="json")
        except NoResultFound as exc:
            raise HTTPException(404, "Repair proposal unavailable") from exc
        except PermissionError as exc:
            raise HTTPException(403, "Authenticated human operator required") from exc

    return router
