"""Bounded working context for the provider; Runtime retains complete records."""

LOG_MESSAGE_PREVIEW = 512


def log_message_preview(value: object) -> dict[str, str | bool]:
    if not isinstance(value, str):
        return {}
    if len(value) <= LOG_MESSAGE_PREVIEW:
        return {"message": value}
    return {"message": value[:LOG_MESSAGE_PREVIEW], "message_truncated": True}


def _mapping(value: object) -> dict[str, object]:
    return value if isinstance(value, dict) else {}


def _rows(value: object) -> list[dict[str, object]]:
    return (
        [row for row in value if isinstance(row, dict)]
        if isinstance(value, list)
        else []
    )


def _pick(data: dict[str, object], *keys: str) -> dict[str, object]:
    return {key: data[key] for key in keys if key in data and data[key] is not None}


def _tool_catalog(value: object) -> list[dict[str, object]]:
    catalog: list[dict[str, object]] = []
    for tool in _rows(value):
        schema = _mapping(tool.get("input_schema"))
        properties = _mapping(schema.get("properties"))
        required = schema.get("required")
        constraints = {
            field: limits
            for field, definition in properties.items()
            if (
                limits := _pick(
                    _mapping(definition),
                    "minimum",
                    "maximum",
                    "format",
                    "enum",
                    "const",
                )
            )
        }
        catalog.append(
            {
                **_pick(tool, "name", "description"),
                "required": required or [],
                "optional": [
                    field
                    for field in properties
                    if not isinstance(required, list) or field not in required
                ],
                **({"constraints": constraints} if constraints else {}),
            }
        )
    return catalog


def _last_result(value: object) -> dict[str, object] | None:
    result = _mapping(value)
    if not result:
        return None
    if result.get("decision_type") != "CALL_TOOL" or result.get("error") is not None:
        return result
    output = _mapping(result.get("output"))
    observation = _mapping(output.get("observation"))
    summary = _pick(
        observation,
        "service_id",
        "group_id",
        "health",
        "projection_offset",
        "projection_updated_at",
        "current_deployment_id",
        "completeness",
        "next_cursor",
        "start",
        "end",
        "data_as_of",
    )
    if isinstance(observation.get("items"), list):
        rows = _rows(observation["items"])
        summary["items"] = [
            {
                **_pick(
                    row,
                    "deployment_id",
                    "version",
                    "deployed_at",
                    "occurred_at",
                    "error_code",
                    "topic",
                    "partition",
                    "lag",
                    "committed_offset",
                    "high_watermark",
                    "updated_at",
                    "watermark_updated_at",
                    "depends_on_service_id",
                    "rule",
                    "triggered_at",
                ),
                **log_message_preview(row.get("message")),
            }
            for row in rows[:6]
        ]
        summary["item_count"] = len(rows)
        if len(rows) > 6:
            summary["items_truncated"] = True
    return {
        **_pick(result, "decision_type", "status", "summary"),
        "output": {
            **_pick(
                output, "artifact_ref", "cache_ref", "reused", "analysis_artifacts"
            ),
            "observation": summary,
        },
    }


def model_context(context: dict[str, object]) -> dict[str, object]:
    ledger = _mapping(context.get("ledger"))
    progress = _mapping(context.get("investigation_progress"))
    closing = context.get("closing")
    skill = _mapping(context.get("selected_skill"))
    logs = _rows(progress.get("log_coverage"))
    action = _mapping(context.get("action"))
    required_state = _mapping(action.get("required_state"))
    candidate = _mapping(required_state.get("repair_candidate"))
    operation = candidate.get("operation")
    target = _pick(
        _mapping(candidate.get("target")),
        "resource_type",
        "resource_id",
        "environment_id",
    )
    if "repair_candidate" in required_state:
        action = {
            **action,
            "required_state": {
                key: value
                for key, value in required_state.items()
                if key != "repair_candidate"
            },
        }
    return {
        **({"action": action} if context.get("action") is not None else {}),
        **(
            {"repair_candidate": {"operation": operation, "target": target}}
            if isinstance(operation, str)
            and operation
            and len(target) == 3
            and all(isinstance(value, str) and value for value in target.values())
            else {}
        ),
        **_pick(
            context,
            "task_goal",
            "now",
            "budget",
            "constraints",
            "closing",
            "baseline_capture",
            "pending_ledger_repair",
            "schema_feedback",
            "reviewer_feedback",
            "authorized_service_ids",
            "authorized_group_ids",
        ),
        **(
            {
                "evidence_rules": "Compare the Capture with investigation_progress.canary_observation. "
                "Only the latter records a successful tool read. Preserve conflicts and missing evidence."
            }
            if progress.get("completion_policy") == "CANARY_REPORT"
            else _pick(context, "evidence_rules")
        ),
        **({"tools": _tool_catalog(context.get("tools"))} if not closing else {}),
        **(
            {"skills": context.get("skills")}
            if not skill and not closing and context.get("skills")
            else {}
        ),
        **(
            {"selected_skill": _pick(skill, "name", "version", "method", "completion")}
            if skill
            else {}
        ),
        "ledger": {
            "revision": ledger.get("revision"),
            "items": [
                {
                    **_pick(
                        item,
                        "item_id",
                        "question",
                        "status",
                        "priority",
                        "artifact_refs",
                    ),
                    **(
                        {"finding": str(item.get("finding", ""))[:260]}
                        if item.get("status") not in {"RESOLVED", "OBSOLETE"}
                        else {}
                    ),
                }
                for item in _rows(ledger.get("items"))
            ],
        },
        "context_index": [
            _pick(row, "description", "cache_ref", "artifact_refs")
            for row in _rows(context.get("context_index"))
        ],
        "investigation_progress": {
            **_pick(
                progress,
                "report_ready",
                "completion_policy",
                "evidence_floor",
                "match",
                "current_deployment",
                "service_health",
                "deployments_seen",
                "consumer_metrics",
                "scope",
                "unresolved_item_ids",
                "broker_evidence_refs",
                "canary_observation",
            ),
            "log_coverage": [
                entry
                if index >= len(logs) - 2
                else _pick(entry, "query", "artifact_ref", "completeness")
                for index, entry in enumerate(logs)
            ],
        },
        "last_result": _last_result(context.get("last_result")),
    }
