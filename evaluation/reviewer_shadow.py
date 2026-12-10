"""Replay one validated proposal using only events available at that sequence."""

import argparse
import asyncio
import json
from pathlib import Path

from agent.review_context import build as review_context
from agent.reviewer import Reviewer
from agent.trace import _configured_secrets, _redact


def replay(events, sequence):
    context = {}
    index = []
    history = []
    requests = tokens = dispatches = 0
    prior_logs = {}
    usage_complete = True
    proposal = {}
    for event in events:
        kind = event["event"]
        if kind == "context_availability":
            context = event["model_context_projection"].copy()
            context["node_id"] = events[0].get("action_node_id")
            index = event["context_index_candidates"]
            progress = dict(context["investigation_progress"])
            for coverage in progress.get("log_coverage", []):
                key = coverage.get("artifact_ref")
                if key and ("rows" in coverage or key not in prior_logs):
                    prior_logs[key] = coverage
            progress["log_coverage"] = list(prior_logs.values())
            context["investigation_progress"] = progress
        elif kind == "model_request":
            requests += 1
        elif kind == "model_response":
            count = (event.get("usage") or {}).get("total_tokens")
            if isinstance(count, int):
                tokens += count
            else:
                usage_complete = False
        elif kind == "gateway_execution":
            dispatches += int(event["dispatch_status"] == "DISPATCHED")
        elif kind == "decision_validation" and event["accepted"]:
            proposal = event["decision"]
            if event["sequence"] == sequence:
                return review_context(
                    context,
                    index,
                    history,
                    proposal,
                    {
                        "model_requests": requests,
                        "tokens": tokens if usage_complete else None,
                        "tool_dispatches": dispatches,
                    },
                    events=events[: events.index(event) + 1],
                )
        elif kind == "decision_result":
            history.append(
                {
                    "proposal": proposal,
                    "status": event["status"],
                    "error": event.get("error"),
                }
            )
    raise ValueError("Select an accepted decision_validation sequence")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("sequence", type=int)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    events = [
        json.loads(line) for line in args.trace.read_text(encoding="utf8").splitlines()
    ]
    context = replay(events, args.sequence)
    with args.out.open("x", encoding="utf8") as stream:

        def emit(event, **data):
            stream.write(
                json.dumps(
                    _redact(
                        {"event": event, "source_sequence": args.sequence, **data},
                        _configured_secrets(),
                    ),
                    ensure_ascii=False,
                )
                + "\n"
            )
            stream.flush()

        await Reviewer().inspect(context, "shadow", emit)


if __name__ == "__main__":
    asyncio.run(main())
