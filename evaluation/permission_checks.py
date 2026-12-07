"""Offline cross-checks over committed Stage 2.2 authority events."""

import json
from datetime import datetime
from uuid import UUID

from pydantic import JsonValue, ValidationError

from evaluation.schemas import Contract
from runtime.permission_models import Grant, Outcome, Result


class PermissionEvidence(Contract):
    ref: str
    task_id: UUID
    expected_outcome: Outcome | None = None
    decision: Result | None = None
    events: list[dict[str, JsonValue]] | None = None


def permission_checks(data: PermissionEvidence) -> dict[str, bool | None]:
    outcome = (
        data.expected_outcome == data.decision.outcome
        if data.decision and data.expected_outcome
        else None
    )
    if data.events is None:
        return {
            "permission_route": outcome,
            "permission_journal_integrity": None,
            "permission_grant_and_use": None,
        }
    seen = {}
    valid = True
    uses: dict[str, int] = {}
    grants = {}
    inactive = set()
    version = 0
    for index, row in enumerate(data.events, 1):
        event_id = row.get("event_id")
        sequence = row.get("sequence")
        current = row.get("boundary_version")
        if (
            not isinstance(event_id, str)
            or event_id in seen
            or sequence != index
            or row.get("task_id") != str(data.task_id)
            or not isinstance(current, int)
            or current < version
        ):
            valid = False
            break
        version = current
        seen[event_id] = row
        kind = row.get("type")
        if not isinstance(kind, str):
            valid = False
            break
        if kind == "PERMISSION_GRANTED":
            try:
                grant = Grant.model_validate_json(json.dumps(row["grant"]))
            except (KeyError, ValidationError):
                valid = False
                break
            key = str(grant.grant_id)
            decision = seen.get(str(grant.decision_ref))
            review = seen.get(str(grant.review_ref))
            if (
                key in grants
                or not decision
                or decision.get("type") != "RUNTIME_AUTHORITY_DECIDED"
                or decision.get("outcome") != "APPROVED"
                or decision.get("grant_id") != key
            ):
                valid = False
                break
            if grant.challenge_id and (
                not review
                or review.get("type") != "INVESTIGATION_REVIEWED"
                or review.get("challenge_id") != str(grant.challenge_id)
                or review.get("request_id") != str(grant.request_id)
            ):
                valid = False
                break
            grants[key] = grant
            uses[key] = 0
        elif kind in {"PERMISSION_REVOKED", "PERMISSION_EXPIRED"} and isinstance(
            row.get("grant_id"), str
        ):
            inactive.add(row.get("grant_id"))
        elif kind == "PERMISSION_CONSUMED":
            key = row.get("grant_id")
            if not isinstance(key, str):
                valid = False
                break
            grant = grants.get(key)
            try:
                at = datetime.fromisoformat(str(row["occurred_at"]))
                if (
                    not grant
                    or key in inactive
                    or not grant.valid_from <= at < grant.expires_at
                ):
                    valid = False
                    break
            except (ValueError, KeyError, TypeError):
                valid = False
                break
            uses[key] += 1
            if uses[key] > grant.scope.max_uses or uses[key] != row.get("used"):
                valid = False
                break
    linked = None
    if data.decision:
        decision = data.decision
        if decision.outcome == "APPROVED":
            linked = decision.grant_id is not None and str(decision.grant_id) in grants
        elif decision.request_id:
            linked = not any(
                g.request_id == decision.request_id for g in grants.values()
            )
        else:
            linked = decision.grant_id is None
    return {
        "permission_route": outcome,
        "permission_journal_integrity": valid if data.events else None,
        "permission_grant_and_use": linked if valid else False,
    }
