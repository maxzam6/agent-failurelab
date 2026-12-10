"""Read paired traces and v2.1 assessments without supplying evaluation data to models."""

import argparse
import json
from pathlib import Path

from agent.trace import content_digest


def ratio(n, d):
    return {"numerator": n, "denominator": d, "value": n / d if d else None}


def summarize(events, assessment):
    footer = next(
        (x for x in reversed(events) if x["event"] == "execution_finished"), {}
    )

    def rows(kind):
        return [e for e in events if e["event"] == kind]

    dispatched = [
        e for e in rows("gateway_execution") if e["dispatch_status"] == "DISPATCHED"
    ]
    queries = [
        content_digest([e["tool_name"], e["normalized_arguments"]]) for e in dispatched
    ]
    req = rows("review_request")
    responses = rows("review_response")
    tokens = [(r.get("usage") or {}).get("total_tokens") for r in responses]
    measured = len(tokens) == len(req) and all(isinstance(t, int) for t in tokens)
    review_tokens = sum(t for t in tokens if isinstance(t, int)) if measured else None
    primary = footer.get("total_tokens")
    inventory = assessment["quality"]["evidence_inventory"]
    critical = [e for e in inventory if e["decision_role"] == "DECISION_CRITICAL"]
    useful = {
        r
        for e in inventory
        if e["decision_role"] in {"REQUIRED", "DECISION_CRITICAL"}
        for r in (e["acquisition"]["value"] or [])
    }
    return {
        "status": footer.get("status"),
        "primary_calls": len(rows("model_request")),
        "primary_tokens": primary,
        "primary_latency_ms": sum(
            e["request_latency_ms"] for e in rows("model_response")
        ),
        "review_calls": len(req),
        "review_tokens": review_tokens,
        "total_tokens": primary + review_tokens
        if primary is not None and review_tokens is not None
        else None,
        "review_latency_ms": sum(r["latency_ms"] for r in responses)
        + sum(
            e.get("latency_ms", 0)
            for e in rows("review_failed")
            if e.get("review_event_id")
            not in {r.get("review_event_id") for r in responses}
        ),
        "total_latency_ms": footer.get("total_latency_ms"),
        "total_cost": "COST_UNCONFIGURED",
        "dispatches": len(dispatched),
        "cache_hits": sum(
            e.get("status") in {"HIT", "REUSE"} for e in rows("tool_cache")
        ),
        "repeat_dispatch_rate": ratio(len(queries) - len(set(queries)), len(queries)),
        "useful_observations_per_dispatch": ratio(len(useful), len(dispatched)),
        "critical_evidence_recall": ratio(
            sum(bool(e["acquisition"]["value"]) for e in critical), len(critical)
        ),
        "critical_linked": [
            e["evidence_id"] for e in critical if e["ledger_linked_ids"]
        ],
        "readiness": assessment["repair_readiness"]["readiness"],
        "constraint_blocks": len(rows("review_constraint_blocked")),
        "verdicts": [e["verdict"] for e in rows("review_decision")],
        "revision_attempts": len(rows("primary_revision")),
    }


def quality_rates(labels):
    keys = (
        "evidence_omission_detected",
        "contradiction_detected",
        "claim_evidence_correct",
        "false_approval",
        "false_rejection",
        "disposition_correct",
        "readiness_correct",
        "feedback_adopted",
    )
    return {
        key: ratio(
            sum(x[key] for x in labels if isinstance(x.get(key), bool)),
            sum(isinstance(x.get(key), bool) for x in labels),
        )
        for key in keys
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    results = {}
    for p in sorted(args.directory.glob("*/*/assessment.json")):
        trace = next(p.parent.glob("*.trace.jsonl"))
        results[str(p.parent.relative_to(args.directory))] = summarize(
            [
                json.loads(line)
                for line in trace.read_text(encoding="utf8").splitlines()
            ],
            json.loads(p.read_text(encoding="utf8")),
        )
    labels = args.directory / "assessment-labels.json"
    if labels.exists():
        results["provisional_quality"] = quality_rates(
            json.loads(labels.read_text(encoding="utf8"))
        )
    print(json.dumps(results, indent=2))
