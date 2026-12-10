import json
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import ValidationError

from agent.trace import content_digest
from gateway.sandbox_tools import (
    AlertInput,
    LogsInput,
    MetricsInput,
    ServiceInput,
    ServicePage,
)


def fingerprint(proposal):
    name = proposal.get("tool_name")
    args = proposal.get("arguments", {})
    schema = {
        "list_active_alerts": AlertInput,
        "get_service_health": ServiceInput,
        "get_deployment_history": ServicePage,
        "get_service_dependencies": ServicePage,
        "query_service_logs": LogsInput,
        "get_consumer_group_metrics": MetricsInput,
    }.get(name)
    if schema:
        try:
            args = schema.model_validate_json(json.dumps(args)).model_dump(mode="json")
        except ValidationError:
            pass
    return content_digest([name, args])


class ReviewConstraints:
    def __init__(self):
        self.rows = []

    def register(self, suggestions, source, proposal, evidence):
        for spec in suggestions:
            refs = spec["evidence_refs"]
            kind = spec["type"]
            if not set(refs) <= set(evidence):
                raise ValueError("Unknown constraint reference")
            if kind == "MUST_CONSIDER_EVIDENCE" and not refs:
                continue
            if (
                kind == "NO_REPEAT_WITHOUT_NEW_EVIDENCE"
                and proposal["type"] != "CALL_TOOL"
            ):
                continue
            self.rows.append(
                {
                    "id": str(uuid4()),
                    "type": kind,
                    "source_review": source,
                    "reason": spec["reason"],
                    "evidence_refs": refs,
                    "scope": fingerprint(proposal)
                    if kind.startswith("NO_REPEAT")
                    else "next_terminal",
                    "release_condition": "new evidence, scope, purpose or freshness"
                    if kind.startswith("NO_REPEAT")
                    else "explicit evidence disposition",
                    "status": "ACTIVE",
                    "created_at": datetime.now(UTC).isoformat(),
                    "known_evidence": sorted(evidence),
                    "purpose": proposal.get("expansion"),
                }
            )

    def check(self, proposal, evidence, *, commit=True):
        blocked = []
        for c in self.rows:
            if c["status"] != "ACTIVE":
                continue
            if c["type"] == "MUST_CONSIDER_EVIDENCE":
                if proposal["type"] not in {"COMPLETE", "YIELD"}:
                    continue
                considered = set(proposal.get("evidence_refs", [])) | {
                    x["evidence_id"]
                    for x in proposal.get("evidence_responses", [])
                    if x.get("reason")
                }
                if set(c["evidence_refs"]) <= considered:
                    if commit:
                        c["status"] = "SATISFIED"
                else:
                    blocked.append(c["id"])
            elif proposal["type"] == "CALL_TOOL" and c["scope"] == fingerprint(
                proposal
            ):
                if (
                    set(evidence) - set(c["known_evidence"])
                    or proposal.get("refresh_reason")
                    or proposal.get("expansion") != c["purpose"]
                ):
                    c["status"] = "RELEASED"
                elif proposal["tool_name"] in {
                    "get_service_health",
                    "get_consumer_group_metrics",
                    "list_active_alerts",
                }:
                    # Freshness is owned by the existing cache and Gateway.
                    continue
                else:
                    blocked.append(c["id"])
        return blocked
