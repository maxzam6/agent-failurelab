"""Offline reviewer cohort metrics. Labels are supplied independently of model output."""

import json
from pathlib import Path


def reviewer_metrics(labels, active, baseline):
    def rate(hits, eligible):
        return {
            "hits": hits,
            "eligible": eligible,
            "rate": hits / eligible if eligible else None,
        }

    issues = [x for x in labels if x.get("issue") is True]
    clean = [x for x in labels if x.get("issue") is False]
    omissions = [x for x in issues if x.get("critical_omission")]
    revisions = [x for x in labels if isinstance(x.get("revision_adopted"), bool)]
    a = next((e for e in reversed(active) if e["event"] == "execution_finished"), {})
    b = next((e for e in reversed(baseline) if e["event"] == "execution_finished"), {})

    def delta(k):
        return (
            a[k] - b[k]
            if isinstance(a.get(k), int) and isinstance(b.get(k), int)
            else None
        )

    usages = [
        (e.get("usage") or {}).get("total_tokens")
        for e in active
        if e["event"] == "review_response"
    ]
    calls = sum(e["event"] == "review_request" for e in active)
    extra = (
        sum(n for n in usages if isinstance(n, int))
        if len(usages) == calls and all(isinstance(n, int) for n in usages)
        else None
    )
    primary = delta("total_tokens")
    return {
        "issue_detection": rate(sum(x["detected"] for x in issues), len(issues)),
        "critical_omission_detection": rate(
            sum(x["detected"] for x in omissions), len(omissions)
        ),
        "false_rejection": rate(
            sum(x["verdict"] in ("REVISE", "ESCALATE") for x in clean), len(clean)
        ),
        "false_approval": rate(
            sum(x["verdict"] == "APPROVE" for x in issues), len(issues)
        ),
        "revision_acceptance": rate(
            sum(x["revision_adopted"] for x in revisions), len(revisions)
        ),
        "primary_token_change": primary,
        "reviewer_tokens": extra,
        "total_token_change": primary + extra
        if primary is not None and extra is not None
        else None,
        "dispatch_change": delta("total_tool_dispatches"),
        "latency_change_ms": delta("total_latency_ms"),
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("labels", "active", "baseline"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()

    def events(path):
        return [
            json.loads(line) for line in path.read_text(encoding="utf8").splitlines()
        ]

    print(
        json.dumps(
            reviewer_metrics(
                json.loads(args.labels.read_text(encoding="utf8")),
                events(args.active),
                events(args.baseline),
            ),
            indent=2,
        )
    )
