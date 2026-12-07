"""Normalize actual Sandbox HTTP and coherent DB snapshots for Stage 0."""

from collections.abc import Sequence
from urllib.parse import parse_qs, urlsplit

from evaluation.observation_schema import ObservationEvidence, ResourceState


def export_observation(
    raw: dict, planned: Sequence[ResourceState]
) -> ObservationEvidence:
    before, after = raw["db_before"], raw["db"]
    start, end = before["sequence"], after["sequence"]
    rows = after["events"]
    by_sequence = {row["sequence"]: row for row in rows}
    event_reads = []
    pages = []
    coverage = None
    for index, row in enumerate(raw["http"]):
        route = urlsplit(row["path"])
        if route.path == "/v1/observation-coverage" and row.get("status") == 200:
            coverage = row["body"]["resources"]
        if route.path != "/v1/events":
            continue
        event_reads.append(row)
        if row.get("status") != 200:
            continue
        params = parse_qs(route.query)
        body = row["body"]
        pages.append(
            {
                "ref": f"raw.json#/http/{index}",
                "after": params.get("after", ["0"])[0],
                "limit": int(params.get("limit", ["50"])[0]),
                "sequences": [e["sequence"] for e in body["events"]],
                "next_cursor": body["next_cursor"],
                "high_watermark": body["high_watermark"],
                "has_more": body["has_more"],
                "payloads_match": all(
                    e == by_sequence.get(e["sequence"]) for e in body["events"]
                ),
            }
        )
    checkpoints = [
        ("db_before", before),
        *(
            (f"observation_checkpoints/{i}", snapshot)
            for i, snapshot in enumerate(raw.get("observation_checkpoints", []))
        ),
        ("db", after),
    ]
    return ObservationEvidence.model_validate(
        {
            "ref": "raw.json",
            "events": [row for row in rows if start < row["sequence"] <= end],
            "coverage": coverage,
            "checkpoints": [
                {
                    "ref": f"raw.json#/{path}",
                    "sequence": snapshot["sequence"],
                    "resources": snapshot["resources"],
                    "committed_operations": [
                        r["operation_id"]
                        for r in snapshot["operations"]
                        if r["state"] == "COMMITTED"
                    ],
                }
                for path, snapshot in checkpoints
            ],
            "pages": pages,
            "planned": [r.model_dump(mode="json") for r in planned],
            "event_read_requests": len(event_reads),
            "event_bytes": sum(
                row["response_bytes"] for row in event_reads if "response_bytes" in row
            )
            if all("response_bytes" in row for row in event_reads)
            else None,
            "authority_read_requests": sum(
                row["method"] == "GET"
                and urlsplit(row["path"]).path.startswith(
                    ("/v1/operations/", "/v1/services/", "/v1/consumer-groups/")
                )
                for row in raw["http"]
            ),
            "reconciliation_reads": len(checkpoints),
        }
    )
