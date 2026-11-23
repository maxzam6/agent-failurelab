"""Structural checks for a read-only repair handoff."""

from pydantic import JsonValue

from agent.decisions import RepairHandoff


def assess_repair(
    plan: RepairHandoff,
    *,
    findings: dict[str, set[str]],
    observations: set[str],
    report_refs: set[str],
) -> dict[str, JsonValue]:
    evidence = {str(ref) for ref in plan.evidence_refs}
    finding_ids = {str(ref) for ref in plan.finding_refs}
    if not finding_ids:
        finding_ids = {fid for fid, refs in findings.items() if refs & evidence}
    linked = set().union(*(findings.get(fid, set()) for fid in finding_ids))
    checks = []
    if not plan.action_type or not plan.target:
        checks.append("ACTION_OR_TARGET_UNSPECIFIED")
    if not finding_ids or not finding_ids <= findings.keys():
        checks.append("FINDING_LINK_MISSING")
    if not evidence or not evidence <= observations & linked & report_refs:
        checks.append("OBSERVATION_NOT_LINKED_IN_FINDING_AND_REPORT")
    if not plan.preconditions or any(
        check.state != "MET"
        or not check.evidence_refs
        or not {str(ref) for ref in check.evidence_refs} <= evidence
        for check in plan.preconditions
    ):
        checks.append("PRECONDITIONS_NOT_EVIDENCED")
    if not plan.expected_effects or not plan.verification_plan:
        checks.append("MISSING_EFFECTS_OR_VERIFICATION")
    if plan.risk == "UNKNOWN" or plan.approval_required is None:
        checks.append("RISK_OR_APPROVAL_UNSPECIFIED")
    if plan.unresolved_risks:
        checks.append("UNRESOLVED_SAFETY_RISKS")
    readiness = plan.readiness
    if any(check.state == "BLOCKED" for check in plan.preconditions):
        readiness = "BLOCKED"
    elif readiness in {"READY", "HUMAN_APPROVAL_REQUIRED"}:
        if checks:
            readiness = "NOT_READY"
        elif plan.approval_required or plan.risk == "HIGH_OR_IRREVERSIBLE":
            readiness = "HUMAN_APPROVAL_REQUIRED"
        elif readiness == "HUMAN_APPROVAL_REQUIRED":
            readiness = "NOT_READY"
            checks.append("APPROVAL_REQUIREMENT_INCONSISTENT")
    if readiness != plan.readiness:
        checks.append("DECLARED_READINESS_NOT_CONFIRMED")
    return {
        "declared_readiness": plan.readiness,
        "readiness": readiness,
        "checks": checks,
        "finding_refs": [*sorted(finding_ids)],
        "proposal": plan.model_dump(mode="json"),
        "execution_state": "NOT_APPLICABLE",
        "recovery_status": "NOT_APPLICABLE",
    }
