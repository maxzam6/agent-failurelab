"""Deterministic evidence floor for the first read-only diagnosis."""

from collections.abc import Collection
from datetime import datetime

from pydantic import JsonValue

from runtime.result_store import Artifact


def verify_consumer_regression(
    evidence: list[Artifact],
    service_id: str,
    tool_producers: Collection[str],
) -> bool:
    deployments: dict[str, datetime] = {}
    errors: list[tuple[str, datetime]] = []
    for artifact in evidence:
        content = artifact.content
        if (
            artifact.artifact_type != "OBSERVATION"
            or artifact.producer_kind != "TOOL"
            or artifact.producer_id not in tool_producers
            or not isinstance(content, dict)
            or content.get("service_id") != service_id
        ):
            continue
        items = content.get("items")
        if not isinstance(items, list):
            continue
        for row in items:
            if isinstance(row, dict):
                _collect(artifact.source, row, deployments, errors)
    # These are positive rows. A paginated result can substantiate a row, not a claim of absence.
    return any(
        deployment in deployments and at >= deployments[deployment]
        for deployment, at in errors
    )


def _collect(
    source: str,
    row: dict[str, JsonValue],
    deployments: dict[str, datetime],
    errors: list[tuple[str, datetime]],
) -> None:
    deployment = row.get("deployment_id")
    if not isinstance(deployment, str):
        return
    if source == "get_deployment_history" and row.get("version") == "v2":
        deployed_at = _source_time(row.get("deployed_at"))
        if deployed_at is not None:
            deployments[deployment] = deployed_at
    if source == "query_service_logs" and row.get("error_code") == "EVENT_PARSE_ERROR":
        occurred_at = _source_time(row.get("occurred_at"))
        if occurred_at is not None:
            errors.append((deployment, occurred_at))


def _source_time(value: JsonValue) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return timestamp if timestamp.tzinfo is not None else None
