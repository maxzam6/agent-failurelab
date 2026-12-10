"""Execution-scoped, read-only projection for operational review."""

import json
from pathlib import Path

from agent.trace import _configured_secrets, _redact, content_digest


def decision_state(proposal):
    repair = proposal.get("repair") or {}
    intended = proposal.get("disposition")
    ready = repair.get("readiness") == "READY"
    requirements = [
        "action_type",
        "target",
        "preconditions",
        "evidence_refs",
        "verification_plan",
        "expected_effects",
    ]
    valid = (
        all(repair.get(k) for k in requirements)
        and all(
            p.get("state") == "MET" and p.get("evidence_refs")
            for p in repair.get("preconditions", [])
        )
        and repair.get("risk") not in {None, "UNKNOWN"}
        and repair.get("approval_required") is False
        and not repair.get("unresolved_risks")
        and bool(proposal.get("mitigation"))
        and bool(proposal.get("operation_scope"))
    )
    disposition = intended or {"YIELD": "ESCALATE", "COMPLETE": "DIAGNOSIS_ONLY"}.get(
        proposal["type"], "CONTINUE"
    )
    if ready and valid and not intended:
        disposition = "REPAIR_READY"
    consistent = not (
        disposition == "CONTINUE" and proposal["type"] in {"COMPLETE", "YIELD"}
    ) and not (ready and disposition != "REPAIR_READY")
    return {
        "disposition": disposition,
        "repair_readiness": "READY"
        if ready and valid
        else "NOT_READY"
        if repair or intended == "REPAIR_READY"
        else "NOT_ASSESSED",
        "recovery_verification": "NOT_STARTED",
        "proposal_valid": consistent
        and (not (ready or intended == "REPAIR_READY") or bool(valid and ready)),
    }


def timeline(events):
    rows = []
    for e in events:
        kind = e["event"]
        base = {"seq": e["sequence"], "turn": e["turn"]}
        if kind == "model_response":
            rows.extend(
                {
                    **base,
                    "kind": "proposal",
                    "action": c.get("action_type"),
                    "tool": c.get("tool_name"),
                    "selection": c.get("disposition"),
                }
                for c in e["candidates"]
            )
        elif kind == "decision_validation":
            rows.append(
                {
                    **base,
                    "kind": "validation",
                    "accepted": e["accepted"],
                    "action": e.get("decision", {}).get("type"),
                }
            )
        elif kind == "gateway_execution":
            rows.append(
                {
                    **base,
                    "kind": "gateway",
                    "dispatch": e["dispatch_status"],
                    "tool": e["tool_name"],
                    "args": e["normalized_arguments"],
                    "retry": e["retry_count"],
                    "error": e["error_code"],
                }
            )
        elif kind in {
            "tool_cache",
            "tool_observation",
            "artifact_persisted",
            "ledger_patch_committed",
            "review_decision",
            "decision_result",
        }:
            rows.append(
                {
                    **base,
                    "kind": kind,
                    **{
                        k: e[k]
                        for k in (
                            "status",
                            "artifact_id",
                            "tool_name",
                            "after_revision",
                            "verdict",
                            "decision_type",
                        )
                        if k in e
                    },
                }
            )
    return rows


def build(
    context, index, history, proposal, usage, *, events=(), artifacts=(), constraints=()
):
    ledger = context["ledger"]
    evidence = {}
    details = {}
    edges = []
    for e in events:
        if e["event"] == "artifact_persisted":
            evidence[e["artifact_id"]] = {
                "type": e["artifact_type"],
                "source": e["source"],
                "node": context.get("node_id"),
            }
            edges.extend(
                {
                    "from": e["artifact_id"],
                    "to": r,
                    "type": "DERIVED_FROM",
                    "origin": "recorded_reference",
                }
                for r in e.get("references", [])
            )
        elif e["event"] == "tool_observation":
            entry = evidence.setdefault(e["artifact_id"], {})
            entry.update(
                observed_at=e.get("observed_at"),
                target=e.get("result_summary"),
                validity=e.get("completeness"),
                source=e.get("tool_name"),
            )
    for entry in index:
        for ref in entry.get("artifact_refs", []):
            evidence.setdefault(ref, {}).update(
                source=entry.get("description"),
                observed_at=entry.get("observed_at"),
                validity=entry.get("completeness"),
            )
    for artifact in artifacts:
        ref = artifact["artifact_id"]
        body = artifact.get("content")
        evidence.setdefault(ref, {}).update(
            type=artifact["artifact_type"],
            source=artifact["source"],
            node=artifact["node"],
        )
        if isinstance(body, dict):
            details[ref] = {
                k: body[k]
                for k in (
                    "service_id",
                    "group_id",
                    "items",
                    "health",
                    "observed_at",
                    "completeness",
                    "dependencies",
                )
                if k in body
            }
            evidence[ref].update(
                target=body.get("service_id") or body.get("group_id"),
                observed_at=body.get("observed_at"),
                validity=body.get("completeness"),
            )
    progress = context["investigation_progress"]
    for row in [
        *progress.get("service_health", []),
        *progress.get("deployments_seen", []),
        progress.get("consumer_metrics") or {},
    ]:
        ref = row.get("artifact_ref")
        if ref in evidence:
            details[ref] = row
    for row in progress.get("log_coverage", []):
        ref = row.get("artifact_ref")
        if ref in evidence:
            evidence[ref]["query"] = row.get("query")
            if "rows" in row:
                details[ref] = row["rows"]
    for item in ledger["items"]:
        edges.extend(
            {
                "from": item["item_id"],
                "to": r,
                "type": "DERIVED_FROM",
                "origin": "ledger_link",
            }
            for r in item.get("artifact_refs", [])
        )
    claims = proposal.get("key_claims", [])
    for i, c in enumerate(claims):
        edges.extend(
            {"from": i, "to": r, "type": "SUPPORTS", "origin": "primary_declared"}
            for r in c["evidence_refs"]
        )
    cited = set(proposal.get("evidence_refs", [])) | {
        ref for c in claims for ref in c["evidence_refs"]
    }
    chosen = {}
    omitted = {}

    def rank(ref):
        payload = str(details.get(ref, "")).lower()
        return (
            not any(w in payload for w in ("error", "fail", "reject")),
            ref not in cited,
            not evidence[ref].get("findings"),
            ref,
        )

    budget = 11500
    for ref, row in evidence.items():
        row["findings"] = [
            i["item_id"] for i in ledger["items"] if ref in i.get("artifact_refs", [])
        ]
        row["proposal_cited"] = ref in cited
        row["detail_available"] = bool(details.get(ref))
        row["freshness"] = "UNKNOWN"
        row.setdefault("type", "UNKNOWN")
        row.setdefault("node", context.get("node_id"))
        row.setdefault("target", None)
        row.setdefault("observed_at", None)
        row.setdefault("query", None)
        row["summary"] = (
            json.dumps(details[ref], ensure_ascii=False)[:160]
            if details.get(ref)
            else None
        )
    for ref in sorted(evidence, key=rank):
        body = json.dumps(details.get(ref), ensure_ascii=False)
        if not details.get(ref) or budget <= 0:
            omitted[ref] = "NOT_RECORDED" if not details.get(ref) else "DETAIL_BUDGET"
        else:
            chosen[ref] = body[: min(1800, budget)]
            budget -= len(chosen[ref])
        evidence[ref]["truncated"] = ref in omitted or len(chosen.get(ref, "")) < len(
            body
        )
    path = Path(__file__).parent / "prompts/operational.md"
    knowledge = path.read_text(encoding="utf8")
    result = {
        "version": 2,
        "incident": context.get("task_goal"),
        "scope": progress.get("scope"),
        "goal_uncertainty": "unspecified beyond task objective",
        "phase": "closing" if context.get("closing") else "investigation",
        "node": context.get("action"),
        "other_nodes_and_edges": context.get("plan_graph"),
        "knowledge": {
            "guidance": knowledge,
            "constraints": context.get("constraints"),
            "dependencies": "see acquired dependency observations",
        },
        "ledger": ledger,
        "evidence": evidence,
        "details": chosen,
        "relations": edges,
        "reasoning_map": {
            "claim_coverage": "PARTIAL" if claims else "UNAVAILABLE",
            "claims": claims,
            "hypotheses": [
                i for i in ledger["items"] if i.get("status") == "HYPOTHESIS"
            ],
            "unknowns": [
                i.get("question")
                for i in ledger["items"]
                if i.get("status") in {"OPEN", "PARTIAL"}
            ],
            "reviewer_relations": "potential until independently verified",
        },
        "global_progress": {
            "unresolved_items": progress.get("unresolved_item_ids"),
            "report_ready": progress.get("report_ready"),
            "justification_for_next_action": proposal.get("expansion")
            or proposal.get("reason"),
        },
        "potential_conflicts": "UNKNOWN until compared with observations",
        "timeline": timeline(events),
        "history": history if not events else None,
        "remaining": context["budget"],
        "usage": usage,
        "proposal": proposal,
        "decision_state": decision_state(proposal),
        "constraints": list(constraints),
        "manifest": {
            "index_count": len(evidence),
            "included": list(evidence),
            "detailed": list(chosen),
            "omitted_details": omitted,
            "truncated": any(r["truncated"] for r in evidence.values()),
            "relation_coverage": "PARTIAL" if edges else "UNAVAILABLE",
            "action_history_coverage": "COMPLETE"
            if events and events[0]["event"] == "execution_started"
            else "PARTIAL",
            "knowledge_sources": {
                "agent/prompts/operational.md": content_digest(knowledge)
            },
        },
    }
    result["manifest"]["estimated_input_tokens"] = (
        len(json.dumps(result, ensure_ascii=False).encode()) // 4
    )
    return _redact(result, _configured_secrets())
