"""Read-only projections of persisted Runtime data for the local operator UI."""

from datetime import UTC, datetime, timedelta
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import exists, select, text
from sqlalchemy.orm import Session, aliased

from agent.dashboard_lab import ContinueRun, DashboardLab, StartRun
from agent.repair_approval_routes import require_bearer_credential
from agent.repair_authorization import RepairAuthorization
from runtime.authority import Principal
from runtime.models import (
    ActionRow,
    ArtifactRow,
    ExecutionCheckpointRow,
    PermissionEventRow,
    PlanRow,
    ResultRow,
    TaskRow,
)
from runtime.permissions import PREPARED_PROPOSAL_EVENT
from runtime.redaction import configured_secrets, redact
from runtime.service import PostgresRuntime

PHASES = (
    "Investigation",
    "Prepare",
    "Confirmation",
    "Authorization",
    "Dispatch",
    "Recovery",
    "Verification",
)
EVENT_PHASES = {
    "REPAIR_CONFIRMATION_BATCH": ("Confirmation", "PENDING"),
    "REPAIR_CONFIRMATION_STARTED": ("Confirmation", "RUNNING"),
    "REPAIR_CONFIRMATION_ATTESTED": ("Confirmation", "COMPLETE"),
    "REPAIR_CONFIRMATION_FAILED": ("Confirmation", "FAILED"),
    PREPARED_PROPOSAL_EVENT: ("Prepare", "COMPLETE"),
    "PERMISSION_GRANTED": ("Authorization", "COMPLETE"),
    "EXECUTION_PERMIT_CONSUMED": ("Dispatch", "RUNNING"),
    "EXECUTION_RECEIPT_RECORDED": ("Dispatch", "COMPLETE"),
    "EXECUTION_RECOVERY_DECIDED": ("Recovery", "COMPLETE"),
}
CHECKPOINT_PHASES = {
    "PREPARED": ("Prepare", "COMPLETE"),
    "HUMAN_APPROVED": ("Authorization", "RUNNING"),
    "GRANTED": ("Authorization", "COMPLETE"),
    "PERMIT_VALIDATED": ("Dispatch", "PENDING"),
    "DISPATCH_READY": ("Dispatch", "PENDING"),
    "EXECUTION_PENDING": ("Dispatch", "PENDING"),
    "EXECUTING": ("Dispatch", "RUNNING"),
    "EXECUTION_RECEIPT_RECORDED": ("Dispatch", "COMPLETE"),
    "RETRY_PENDING": ("Recovery", "PENDING"),
    "RECOVERY_PENDING": ("Recovery", "RUNNING"),
    "UNKNOWN_OUTCOME": ("Recovery", "BLOCKED"),
    "MANUAL_ESCALATION": ("Recovery", "BLOCKED"),
    "VERIFICATION_PENDING": ("Verification", "RUNNING"),
    "VERIFIED": ("Verification", "VERIFIED"),
}


def _dict(value):
    return value if isinstance(value, dict) else {}


def _scoped_tasks(environments: tuple[str, ...]):
    # Tasks have no environment column. Require a persisted scope on every
    # action, including historical actions, before exposing task-wide records.
    node = aliased(ActionRow)
    plan = aliased(PlanRow)
    environment = node.required_state["repair_candidate"]["target"][
        "environment_id"
    ].astext
    actions = (
        select(node.action_node_id)
        .join(plan, node.plan_version_id == plan.plan_version_id)
        .where(plan.task_id == TaskRow.task_id)
    )
    return select(TaskRow).where(
        exists(actions.where(environment.in_(environments))),
        ~exists(actions.where(environment.is_(None) | ~environment.in_(environments))),
    )


def _event_record(row: PermissionEventRow):
    data = _dict(row.data)
    nested = _dict(data.get("receipt")) or _dict(data.get("decision"))
    return {
        "id": str(row.event_id),
        "at": row.occurred_at,
        "kind": row.kind,
        "actor": _dict(data.get("actor")).get("actor_id"),
        "detail": {
            key: value
            for key in (
                "reason",
                "outcome",
                "verdict",
                "stage",
                "status",
                "classification",
                "outcome_status",
                "decision",
                "action",
                "infrastructure_status",
                "receipt_id",
                "verification_id",
            )
            if isinstance(value := data.get(key, nested.get(key)), str)
        },
    }


def _view(
    session: Session,
    task: TaskRow,
    proposal_seconds: int,
    *,
    expanded=False,
):
    checkpoint = session.scalar(
        select(ExecutionCheckpointRow)
        .where(ExecutionCheckpointRow.task_id == task.task_id)
        .order_by(ExecutionCheckpointRow.updated_at.desc())
        .limit(1)
    )
    investigation = session.scalar(
        select(ResultRow)
        .join(ActionRow, ResultRow.action_node_id == ActionRow.action_node_id)
        .join(PlanRow, ActionRow.plan_version_id == PlanRow.plan_version_id)
        .where(PlanRow.task_id == task.task_id)
        .order_by(ResultRow.started_at.desc())
        .limit(1)
    )
    events = session.scalars(
        select(PermissionEventRow)
        .where(PermissionEventRow.task_id == task.task_id)
        .order_by(PermissionEventRow.sequence.desc())
        .limit(150)
    ).all()
    status = {phase: "PENDING" for phase in PHASES}
    actor = None
    if investigation:
        actor = session.scalar(
            select(ArtifactRow.producer_id)
            .where(
                ArtifactRow.execution_id == investigation.execution_id,
                ArtifactRow.producer_kind == "AGENT",
            )
            .order_by(ArtifactRow.created_at.desc(), ArtifactRow.artifact_id)
            .limit(1)
        )
    updated = task.created_at
    if investigation:
        status["Investigation"] = (
            "COMPLETE"
            if investigation.end_reason == "COMPLETED"
            and investigation.execution_status == "SUCCEEDED"
            else "RUNNING"
            if investigation.execution_status == "RUNNING"
            else "FAILED"
            if investigation.execution_status == "FAILED"
            else "BLOCKED"
        )
        updated = investigation.completed_at or investigation.started_at
    for event in reversed(events):
        if stage := EVENT_PHASES.get(event.kind):
            status[stage[0]] = stage[1]
        if (
            event.kind == "HUMAN_REPAIR_APPROVAL_DECIDED"
            and event.data.get("decision") == "REJECTED"
        ):
            status["Authorization"] = "BLOCKED"
        updated = max(updated, event.occurred_at)
    proposal = next((e for e in events if e.kind == PREPARED_PROPOSAL_EVENT), None)
    approval = None
    if proposal:
        payload = _dict(proposal.data.get("proposal"))
        operation = _dict(payload.get("authoritative_approval"))
        if operation.get("required_authorization") == "HUMAN_APPROVAL":
            expiry = proposal.occurred_at + timedelta(seconds=proposal_seconds)
            decision = next(
                (
                    e
                    for e in events
                    if _dict(e.data.get("proposal")).get("proposal_id")
                    == str(proposal.event_id)
                    and e.kind
                    in {"HUMAN_REPAIR_APPROVAL_DECIDED", "REPAIR_PROPOSAL_INVALIDATED"}
                ),
                None,
            )
            if decision is not None:
                state = str(decision.data.get("decision", "INVALIDATED"))
            else:
                state = "PENDING" if expiry > datetime.now(UTC) else "EXPIRED"
            approval = {
                "proposal_id": str(proposal.event_id),
                "status": state,
                "expires_at": expiry,
            }
            if state == "APPROVED":
                status["Authorization"] = "COMPLETE"
            elif state in {"REJECTED", "EXPIRED", "INVALIDATED"}:
                status["Authorization"] = "BLOCKED"
    phase = next(
        (name for name in reversed(PHASES) if status[name] != "PENDING"),
        "Investigation",
    )
    if checkpoint and (proposal is None or checkpoint.proposal_id == proposal.event_id):
        if stage := CHECKPOINT_PHASES.get(checkpoint.stage):
            if approval and stage[0] == "Prepare":
                stage = ("Authorization", status["Authorization"])
            phase, state = stage
            status[phase] = state
        elif checkpoint.stage in {"BLOCKED", "FAILED"}:
            status[phase] = checkpoint.stage
        updated = max(updated, checkpoint.updated_at)
    result = {
        "task_id": str(task.task_id),
        "agent": actor or "—",
        "phase": phase,
        "status": status[phase],
        "updated_at": updated,
        "approval": approval,
        "timeline": [
            {"phase": name, "status": state} for name, state in status.items()
        ],
    }
    if expanded:
        activity = [_event_record(event) for event in events]
        if investigation:
            activity.append(
                {
                    "id": str(investigation.execution_id),
                    "at": investigation.completed_at or investigation.started_at,
                    "kind": "INVESTIGATION",
                    "detail": {
                        "outcome": status["Investigation"],
                        "reason": investigation.status_summary,
                    },
                }
            )
            rows = session.scalars(
                select(ArtifactRow)
                .where(
                    ArtifactRow.execution_id == investigation.execution_id,
                    ArtifactRow.artifact_type.in_(
                        ("OBSERVATION", "TOOL_INVOCATION", "CONCLUSION", "DECISION")
                    ),
                )
                .order_by(ArtifactRow.created_at.desc())
                .limit(80)
            ).all()
            for row in rows:
                content = _dict(row.content)
                activity.append(
                    {
                        "id": str(row.artifact_id),
                        "at": row.created_at,
                        "kind": row.source,
                        "actor": row.producer_id,
                        "detail": {
                            "code": content.get("error_code") or content.get("status"),
                            "reason": content.get("reason")
                            if isinstance(content.get("reason"), str)
                            else None,
                        },
                    }
                )
        if checkpoint and checkpoint.last_reason:
            activity.append(
                {
                    "id": str(checkpoint.checkpoint_id),
                    "at": checkpoint.updated_at,
                    "kind": "CHECKPOINT",
                    "detail": {
                        "stage": checkpoint.stage,
                        "reason": checkpoint.last_reason,
                    },
                }
            )
        result["activity"] = sorted(activity, key=lambda item: item["at"], reverse=True)
    return redact(result, configured_secrets())


def dashboard_router(
    store: PostgresRuntime, authorization: RepairAuthorization, *, proposal_seconds: int
):
    router = APIRouter(prefix="/dashboard")
    lab = DashboardLab(store)

    async def operator(credential: Annotated[str, Depends(require_bearer_credential)]):
        try:
            return await authorization._operator(credential)
        except PermissionError as exc:
            raise HTTPException(403, "Authenticated human operator required") from exc

    def require_local(request: Request) -> None:
        if request.client is None or request.client.host not in {"127.0.0.1", "::1"}:
            raise HTTPException(403, "Local Sandbox Host required")

    @router.get("/lab")
    async def lab_status(
        response: Response,
        principal: Annotated[Principal, Depends(operator)],
        _: Annotated[None, Depends(require_local)],
    ):
        response.headers["Cache-Control"] = "no-store"
        return await lab.status(principal.environments)

    @router.post("/lab/start", status_code=202)
    async def lab_start(
        command: StartRun,
        principal: Annotated[Principal, Depends(operator)],
        _: Annotated[None, Depends(require_local)],
    ):
        return await lab.start(command, principal.environments)

    @router.post("/lab/continue", status_code=202)
    async def lab_continue(
        command: ContinueRun,
        principal: Annotated[Principal, Depends(operator)],
        credential: Annotated[str, Depends(require_bearer_credential)],
        _: Annotated[None, Depends(require_local)],
    ):
        async def inspect(task_id, proposal_id):
            return await authorization.inspect_proposal(
                task_id, proposal_id, credential=credential
            )

        return await lab.continue_run(command, principal.environments, inspect=inspect)

    @router.get("/tasks")
    async def tasks(
        response: Response, principal: Annotated[Principal, Depends(operator)]
    ):
        response.headers["Cache-Control"] = "no-store"

        def query(session: Session):
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            tasks = session.scalars(
                _scoped_tasks(principal.environments)
                .order_by(TaskRow.created_at.desc())
                .limit(20)
            )
            return [_view(session, task, proposal_seconds) for task in tasks]

        return await store._run(query)

    @router.get("/tasks/{task_id}")
    async def task_detail(
        task_id: UUID, principal: Annotated[Principal, Depends(operator)]
    ):
        def query(session: Session):
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            task = session.scalar(
                _scoped_tasks(principal.environments).where(TaskRow.task_id == task_id)
            )
            if task is None:
                raise HTTPException(404, "Task unavailable")
            return _view(session, task, proposal_seconds, expanded=True)

        return await store._run(query)

    return router
