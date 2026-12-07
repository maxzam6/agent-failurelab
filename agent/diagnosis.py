"""Deterministic evidence floor for the first read-only diagnosis."""

from collections.abc import Collection
from datetime import datetime
from uuid import UUID

from pydantic import JsonValue

from runtime.result_store import Artifact


def verify_consumer_regression(
    evidence: list[Artifact],
    service_id: str,
    tool_producers: Collection[str],
) -> bool:
    return consumer_regression_match(evidence, service_id, tool_producers) is not None


def consumer_regression_match(
    evidence: list[Artifact],
    service_id: str,
    tool_producers: Collection[str],
) -> dict[str, JsonValue] | None:
    deployments: dict[str, tuple[datetime, UUID]] = {}
    errors: list[tuple[str, datetime, UUID, str | None]] = []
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
                _collect(artifact, row, deployments, errors)
    # These are positive rows. A paginated result can substantiate a row, not a claim of absence.
    ordered_errors = sorted(errors, key=lambda error: error[1])
    for deployment, at, error_ref, message in ordered_errors:
        match = deployments.get(deployment)
        if match is not None and at >= match[0]:
            deployed_at, deployment_ref = match
            return {
                "deployment_id": deployment,
                "deployed_at": deployed_at.isoformat(),
                "matched_error_at": at.isoformat(),
                "matched_error_message": message,
                "deployment_to_error_seconds": (at - deployed_at).total_seconds(),
                "matched_log_sample_errors_after_deploy_seconds": [
                    (time - deployed_at).total_seconds()
                    for dep, time, ref, _ in ordered_errors
                    if dep == deployment and ref == error_ref and time >= deployed_at
                ],
                "evidence_refs": [str(deployment_ref), str(error_ref)],
            }
    return None


def summarize_current_deployment(
    observations: list[Artifact], service_id: str
) -> dict[str, JsonValue] | None:
    for artifact in reversed(observations):
        payload = artifact.content
        if (
            artifact.source != "get_deployment_history"
            or not isinstance(payload, dict)
            or payload.get("service_id") != service_id
        ):
            continue
        deployment_id = payload.get("current_deployment_id")
        items = payload.get("items")
        if not isinstance(deployment_id, str) or not isinstance(items, list):
            return None
        for row in items:
            if isinstance(row, dict) and row.get("deployment_id") == deployment_id:
                deployed_at = _source_time(row.get("deployed_at"))
                return {
                    "artifact_ref": str(artifact.artifact_id),
                    "deployment_id": deployment_id,
                    "version": row.get("version"),
                    "deployed_at": deployed_at.isoformat() if deployed_at else None,
                }
        return None
    return None


def summarize_consumer_metrics(artifact: Artifact) -> dict[str, JsonValue]:
    payload = artifact.content if isinstance(artifact.content, dict) else {}
    items = payload.get("items")
    snapshots: list[JsonValue] = []
    if isinstance(items, list):
        for row in items[:3]:
            if not isinstance(row, dict):
                continue
            # Sandbox exposes the consumer_offsets row timestamp as updated_at.
            offset_at = _source_time(row.get("updated_at"))
            watermark_at = _source_time(row.get("watermark_updated_at"))
            snapshots.append(
                {
                    key: row.get(key)
                    for key in (
                        "topic",
                        "partition",
                        "committed_offset",
                        "high_watermark",
                        "lag",
                        "watermark_updated_at",
                    )
                }
                | {
                    "offset_updated_at": row.get("updated_at"),
                    "offset_to_watermark_update_seconds": (
                        (watermark_at - offset_at).total_seconds()
                        if offset_at is not None and watermark_at is not None
                        else None
                    ),
                }
            )
    return {
        "artifact_ref": str(artifact.artifact_id),
        "group_id": payload.get("group_id"),
        "snapshots": snapshots,
        "completeness": payload.get("completeness"),
    }


def _collect(
    artifact: Artifact,
    row: dict[str, JsonValue],
    deployments: dict[str, tuple[datetime, UUID]],
    errors: list[tuple[str, datetime, UUID, str | None]],
) -> None:
    deployment = row.get("deployment_id")
    if not isinstance(deployment, str):
        return
    if artifact.source == "get_deployment_history" and row.get("version") == "v2":
        deployed_at = _source_time(row.get("deployed_at"))
        if deployed_at is not None:
            deployments[deployment] = (deployed_at, artifact.artifact_id)
    if (
        artifact.source == "query_service_logs"
        and row.get("error_code") == "EVENT_PARSE_ERROR"
    ):
        occurred_at = _source_time(row.get("occurred_at"))
        if occurred_at is not None:
            message = row.get("message")
            errors.append(
                (
                    deployment,
                    occurred_at,
                    artifact.artifact_id,
                    message[:300] if isinstance(message, str) else None,
                )
            )


def _source_time(value: JsonValue) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return timestamp if timestamp.tzinfo is not None else None
